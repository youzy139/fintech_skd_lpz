from __future__ import annotations

import json
from datetime import date
from pathlib import Path
from types import SimpleNamespace

import pytest

from app.services.catalog import CatalogStore
from benchmarks.source_quality_acceptance import (
    ACTIVE_FILES_QUERY,
    ACTIVE_RECORDS_QUERY,
    PUBLICATIONS_QUERY,
    source_quality_acceptance,
)
from market_core.domain.sources import SourceFile, SourceRecord


class FakeClickHouse:
    def __init__(self, files, publications, records):
        self.files = list(files)
        self.publications = list(publications)
        self.records = list(records)
        self.on_stream = None

    def query(self, statement, parameters=None):
        if statement == ACTIVE_FILES_QUERY:
            return SimpleNamespace(result_rows=list(self.files))
        if statement == PUBLICATIONS_QUERY:
            return SimpleNamespace(result_rows=list(self.publications))
        raise AssertionError(statement)

    def query_rows_stream(self, statement, settings=None):
        assert statement == ACTIVE_RECORDS_QUERY
        assert settings == {"max_block_size": 10000}
        rows = list(self.records)
        callback = self.on_stream

        class Stream:
            def __enter__(self):
                return iter(rows)

            def __exit__(self, exc_type, exc_value, traceback):
                if callback:
                    callback()

        return Stream()


def make_environment(tmp_path: Path, monkeypatch):
    database = tmp_path / "catalog.db"
    store = CatalogStore(database)
    asset_path = tmp_path / "asset.csv"
    social_path = tmp_path / "social.csv"
    asset_path.write_text("date,close\n", encoding="utf-8")
    social_path.write_text("created_at_twitter,text\n", encoding="utf-8")
    asset = SourceFile.create(tmp_path, asset_path, "asset")
    social = SourceFile.create(tmp_path, social_path, "social")
    asset_rows = [
        SourceRecord(asset.id, 0, "2024-01-01", "same", {"close": "100"}),
        SourceRecord(asset.id, 1, "2024-01-01", "same", {"close": "100"}),
    ]
    social_rows = [
        SourceRecord(social.id, 0, None, "private body", {"text": "private body"}),
        SourceRecord(social.id, 1, "20240102", "private body", {"text": "private body"}),
    ]
    for source, rows in ((asset, asset_rows), (social, social_rows)):
        monkeypatch.setattr("app.services.catalog.iter_records", lambda _, rows=rows: iter(rows))
        store.import_file(source)
    files = store.connection.execute(
        "SELECT id, kind, path, status, record_count FROM source_files ORDER BY id"
    ).fetchall()
    publications = [(row[0], 1, row[4]) for row in files]
    records = []
    for row in store.connection.execute(
        "SELECT source_id, record_index, event_date, title, payload_json FROM source_records ORDER BY source_id, record_index"
    ):
        values = list(row)
        if values[2] and values[2] == "2024-01-01":
            values[2] = date.fromisoformat(values[2])
        records.append(tuple(values))
    return store, FakeClickHouse(files, publications, records), (asset, social)


def test_full_acceptance_matches_sqlite_and_clickhouse_streams(tmp_path: Path, monkeypatch):
    store, client, _ = make_environment(tmp_path, monkeypatch)

    report = source_quality_acceptance(tmp_path / "catalog.db", client)

    assert report["passed"] is True
    assert report["issues"] == []
    assert report["sqlite_snapshot_stable"] is True
    assert report["clickhouse_active_stable"] is True
    assert report["summary"]["sqlite_files"] == 2
    assert report["summary"]["clickhouse_active_files"] == 2
    assert report["summary"]["sqlite_records"] == 4
    assert report["summary"]["clickhouse_streamed_records"] == 4
    assert report["summary"]["exact_duplicate_excess_count"] == 1
    assert report["summary"]["invalid_event_date_count"] == 1
    assert all(item["matches"] for item in report["clickhouse_comparisons"].values())
    assert "private body" not in json.dumps(report)
    store.close()


def test_full_acceptance_fails_when_active_source_is_missing(tmp_path: Path, monkeypatch):
    store, client, (_, social) = make_environment(tmp_path, monkeypatch)
    client.files = [row for row in client.files if row[0] != social.id]
    client.publications = [row for row in client.publications if row[0] != social.id]
    client.records = [row for row in client.records if row[0] != social.id]

    report = source_quality_acceptance(tmp_path / "catalog.db", client)

    codes = {item["code"] for item in report["issues"]}
    assert report["passed"] is False
    assert "clickhouse_source_missing" in codes
    assert "clickhouse_publication_missing" in codes
    assert "clickhouse_content_missing" in codes
    store.close()


def test_full_acceptance_detects_clickhouse_digest_mismatch(tmp_path: Path, monkeypatch):
    store, client, _ = make_environment(tmp_path, monkeypatch)
    first = list(client.records[0])
    first[3] = "changed title"
    client.records[0] = tuple(first)

    report = source_quality_acceptance(tmp_path / "catalog.db", client)

    assert report["passed"] is False
    assert "clickhouse_content_digest_mismatch" in {item["code"] for item in report["issues"]}
    store.close()


def test_full_acceptance_detects_sqlite_content_change_during_stream(tmp_path: Path, monkeypatch):
    store, client, (asset, _) = make_environment(tmp_path, monkeypatch)

    def change_content():
        store.connection.execute(
            "UPDATE source_content_versions SET content_sha256 = ? WHERE source_id = ?",
            ("0" * 64, asset.id),
        )
        store.connection.commit()

    client.on_stream = change_content
    report = source_quality_acceptance(tmp_path / "catalog.db", client)

    codes = {item["code"] for item in report["issues"]}
    assert report["passed"] is False
    assert report["sqlite_snapshot_stable"] is False
    assert "sqlite_content_changed" in codes
    assert "sqlite_source_content_changed" in codes
    store.close()


def test_full_acceptance_rejects_inconsistent_catalog_versions(tmp_path: Path, monkeypatch):
    store, client, (asset, _) = make_environment(tmp_path, monkeypatch)
    from benchmarks import source_quality_acceptance as module

    original = module.audit_source

    def changed_version(database, source_id):
        report = original(database, source_id)
        if source_id == asset.id:
            report["catalog_data_version"] = "different"
        return report

    monkeypatch.setattr(module, "audit_source", changed_version)
    report = module.source_quality_acceptance(tmp_path / "catalog.db", client)

    assert report["passed"] is False
    assert "catalog_version_mismatch" in {item["code"] for item in report["issues"]}
    store.close()


def test_full_acceptance_rejects_changed_active_generation(tmp_path: Path, monkeypatch):
    store, client, _ = make_environment(tmp_path, monkeypatch)
    original_query = client.query
    calls = 0

    def changing_query(statement, parameters=None):
        nonlocal calls
        if statement == PUBLICATIONS_QUERY:
            calls += 1
            if calls == 2:
                return SimpleNamespace(result_rows=[(row[0], row[1] + 1, row[2]) for row in client.publications])
        return original_query(statement, parameters)

    client.query = changing_query
    report = source_quality_acceptance(tmp_path / "catalog.db", client)

    assert report["passed"] is False
    assert report["clickhouse_active_stable"] is False
    assert "clickhouse_active_generation_changed" in {item["code"] for item in report["issues"]}
    store.close()


def test_acceptance_report_is_new_and_cannot_replace_input(tmp_path: Path, monkeypatch):
    import app.core.config as config
    from benchmarks import source_quality_acceptance as module

    monkeypatch.setattr(config, "SERVER_ROOT", tmp_path)
    database = tmp_path / "data" / "quality-audits" / "catalog.db"
    database.parent.mkdir(parents=True)
    database.write_bytes(b"original")
    output = module._output_path(str(tmp_path / "data" / "quality-audits" / "report.json"))
    module._write_new_report(output, {"passed": True}, database)
    assert json.loads(output.read_text(encoding="utf-8")) == {"passed": True}
    original = output.read_bytes()
    with pytest.raises(FileExistsError):
        module._write_new_report(output, {"passed": False}, database)
    assert output.read_bytes() == original
    with pytest.raises(module.SourceAcceptanceError, match="cannot replace"):
        module._write_new_report(database, {"passed": False}, database)
    assert database.read_bytes() == b"original"
