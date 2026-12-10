from __future__ import annotations

import argparse
import hashlib
import json
import os
import sqlite3
import tempfile
import time
from collections import Counter
from contextlib import closing
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

from app.services.source_content_version import SourceContentDigest
from app.services.source_quality_audit import SourceAuditError, audit_source

ACTIVE_FILES_QUERY = (
    "SELECT id, kind, path, status, record_count FROM active_source_files ORDER BY id"
)
PUBLICATIONS_QUERY = (
    "SELECT source_id, generation, record_count FROM catalog_publications AS p FINAL ORDER BY source_id"
)
ACTIVE_RECORDS_QUERY = (
    "SELECT source_id, record_index, event_date, title, payload_json "
    "FROM active_source_records ORDER BY source_id, record_index"
)


class SourceAcceptanceError(ValueError):
    pass


def _sqlite_state(database_path: Path) -> dict[str, Any]:
    database_path = database_path.resolve()
    if not database_path.is_file():
        raise SourceAcceptanceError("catalog database does not exist")
    with closing(sqlite3.connect(f"{database_path.as_uri()}?mode=ro", uri=True, timeout=30)) as connection:
        connection.execute("PRAGMA query_only = ON")
        connection.execute("BEGIN")
        files = connection.execute(
            "SELECT id, size, mtime_ns, status, record_count, error_count, updated_at "
            "FROM source_files ORDER BY id"
        ).fetchall()
        versions = connection.execute(
            "SELECT source_id, content_sha256, algorithm FROM source_content_versions ORDER BY source_id"
        ).fetchall()
    return {"files": files, "content_versions": versions}


def _clickhouse_state(client: Any) -> dict[str, Any]:
    return {
        "files": client.query(ACTIVE_FILES_QUERY).result_rows,
        "publications": client.query(PUBLICATIONS_QUERY).result_rows,
    }


def _event_date(value: Any) -> str | None:
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        return value.date().isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, str):
        return value
    raise SourceAcceptanceError("ClickHouse event_date has an unsupported type")


def _stream_clickhouse_content(client: Any) -> tuple[dict[str, dict[str, Any]], int]:
    content: dict[str, dict[str, Any]] = {}
    current_source: str | None = None
    digest: SourceContentDigest | None = None
    count = 0
    previous_index: int | None = None
    streamed = 0

    def finish() -> None:
        if current_source is not None and digest is not None:
            content[current_source] = {
                "content_sha256": digest.hexdigest(),
                "record_count": count,
            }

    with client.query_rows_stream(ACTIVE_RECORDS_QUERY, settings={"max_block_size": 10000}) as stream:
        for row in stream:
            source_id, record_index, raw_event_date, title, payload_json = row
            if source_id != current_source:
                finish()
                current_source = source_id
                digest = SourceContentDigest()
                count = 0
                previous_index = None
            if previous_index is not None and record_index <= previous_index:
                raise SourceAcceptanceError("ClickHouse active records are not strictly ordered")
            try:
                payload = json.loads(payload_json)
            except (TypeError, json.JSONDecodeError) as error:
                raise SourceAcceptanceError("ClickHouse record payload is not valid JSON") from error
            if not isinstance(payload, dict) or not isinstance(title, str):
                raise SourceAcceptanceError("ClickHouse record has an invalid title or payload")
            event_date = _event_date(raw_event_date)
            try:
                digest.update(record_index, event_date, title, payload)
            except (ValueError, TypeError) as error:
                raise SourceAcceptanceError("ClickHouse record cannot be represented as finite JSON") from error
            previous_index = record_index
            count += 1
            streamed += 1
    finish()
    return content, streamed


def _issue(issues: list[dict[str, Any]], code: str, source_id: str | None = None, **details: Any) -> None:
    item: dict[str, Any] = {"code": code}
    if source_id is not None:
        item["source_id"] = source_id
    if details:
        item["details"] = details
    issues.append(item)


def _catalog_version(rows: list[tuple]) -> str:
    return hashlib.sha256(repr(rows).encode("utf-8")).hexdigest()


def _aggregate(reports: list[dict[str, Any]], clickhouse_records: int) -> dict[str, Any]:
    totals = Counter()
    value_anomalies: Counter[str] = Counter()
    kinds: dict[str, dict[str, Any]] = {}
    fields: dict[str, dict[str, Any]] = {}
    start_date: str | None = None
    end_date: str | None = None
    for report in reports:
        file = report["file"]
        kind = file["kind"]
        dates = report["dates"]
        semantics = report["semantics"]
        asset = semantics["asset"]
        totals["files"] += 1
        totals["records"] += file["scanned_record_count"]
        totals["exact_duplicate_excess_count"] += report["duplicate_excess_count"]
        totals["exact_duplicate_group_count"] += report["duplicate_group_count"]
        totals["dated_records"] += dates["dated_records"]
        totals["undated_records"] += dates["undated_records"]
        totals["invalid_event_date_count"] += dates["invalid_event_date_count"]
        totals["field_inventory_mismatch_count"] += report["preaggregated_field_comparison"]["mismatch_count"]
        if asset is not None:
            totals["duplicate_asset_event_date_excess_count"] += asset["duplicate_event_date_excess_count"]
            totals["duplicate_asset_event_date_group_count"] += asset["duplicate_event_date_group_count"]
            value_anomalies.update({name: item["count"] for name, item in asset["value_anomalies"].items()})
        if dates["start_date"]:
            start_date = min(start_date, dates["start_date"]) if start_date else dates["start_date"]
            end_date = max(end_date, dates["end_date"]) if end_date else dates["end_date"]
        group = kinds.setdefault(kind, {
            "files": 0, "records": 0, "dated_records": 0, "undated_records": 0,
            "invalid_event_date_count": 0, "exact_duplicate_excess_count": 0,
            "start_date": None, "end_date": None,
        })
        group["files"] += 1
        group["records"] += file["scanned_record_count"]
        group["dated_records"] += dates["dated_records"]
        group["undated_records"] += dates["undated_records"]
        group["invalid_event_date_count"] += dates["invalid_event_date_count"]
        group["exact_duplicate_excess_count"] += report["duplicate_excess_count"]
        if dates["start_date"]:
            group["start_date"] = min(group["start_date"], dates["start_date"]) if group["start_date"] else dates["start_date"]
            group["end_date"] = max(group["end_date"], dates["end_date"]) if group["end_date"] else dates["end_date"]
        for field in report["fields"]:
            aggregate = fields.setdefault(field["name"], {
                "source_count": 0, "present_count": 0, "null_count": 0,
                "empty_string_count": 0, "absent_count": 0, "non_null_count": 0,
            })
            aggregate["source_count"] += 1
            for name in ("present_count", "null_count", "empty_string_count", "absent_count", "non_null_count"):
                aggregate[name] += field[name]
    return {
        "sqlite_files": len(reports),
        "sqlite_records": totals["records"],
        "clickhouse_streamed_records": clickhouse_records,
        "coverage": {"start_date": start_date, "end_date": end_date},
        "dated_records": totals["dated_records"],
        "undated_records": totals["undated_records"],
        "invalid_event_date_count": totals["invalid_event_date_count"],
        "exact_duplicate_excess_count": totals["exact_duplicate_excess_count"],
        "exact_duplicate_group_count": totals["exact_duplicate_group_count"],
        "duplicate_asset_event_date_excess_count": totals["duplicate_asset_event_date_excess_count"],
        "duplicate_asset_event_date_group_count": totals["duplicate_asset_event_date_group_count"],
        "field_inventory_mismatch_count": totals["field_inventory_mismatch_count"],
        "asset_value_anomalies": dict(sorted(value_anomalies.items())),
        "by_kind": {name: kinds[name] for name in sorted(kinds)},
        "fields": [dict(name=name, **fields[name]) for name in sorted(fields)],
    }


def source_quality_acceptance(database_path: Path, clickhouse_client: Any) -> dict[str, Any]:
    started = time.perf_counter()
    started_at = datetime.now(timezone.utc).isoformat()
    issues: list[dict[str, Any]] = []
    before = _sqlite_state(database_path)
    expected_catalog_version = _catalog_version(before["files"])
    stored_versions = {row[0]: (row[1], row[2]) for row in before["content_versions"]}
    reports: list[dict[str, Any]] = []
    for source_row in before["files"]:
        source_id = source_row[0]
        try:
            report = audit_source(database_path, source_id)
        except SourceAuditError as error:
            _issue(issues, "sqlite_audit_failed", source_id, error_type=type(error).__name__)
            continue
        reports.append(report)
        if report["catalog_data_version"] != expected_catalog_version:
            _issue(issues, "catalog_version_mismatch", source_id)
        if report["audit_status"] != "complete":
            _issue(issues, "sqlite_file_incomplete", source_id)
        if report["preaggregated_field_comparison"]["status"] != "match":
            _issue(issues, "preaggregated_fields_mismatch", source_id)
        stored = stored_versions.get(source_id)
        if stored is None:
            _issue(issues, "sqlite_content_version_missing", source_id)
        else:
            content_hash, algorithm = stored
            if algorithm != "canonical-record-v1":
                _issue(issues, "sqlite_content_algorithm_mismatch", source_id, algorithm=algorithm)
            if content_hash != report["source_content_sha256"]:
                _issue(issues, "sqlite_content_digest_mismatch", source_id)

    clickhouse_before = _clickhouse_state(clickhouse_client)
    clickhouse_content, streamed_records = _stream_clickhouse_content(clickhouse_client)
    clickhouse_after = _clickhouse_state(clickhouse_client)
    if clickhouse_after != clickhouse_before:
        _issue(issues, "clickhouse_active_generation_changed")
    after = _sqlite_state(database_path)
    if after != before:
        _issue(issues, "sqlite_content_changed")
        after_versions = {row[0]: (row[1], row[2]) for row in after["content_versions"]}
        for source_id in sorted(set(stored_versions) | set(after_versions)):
            if stored_versions.get(source_id) != after_versions.get(source_id):
                _issue(issues, "sqlite_source_content_changed", source_id)

    active_files = {row[0]: row for row in clickhouse_before["files"]}
    publications = {row[0]: row for row in clickhouse_before["publications"]}
    sqlite_ids = {row[0] for row in before["files"]}
    for source_id in sorted(sqlite_ids - set(active_files)):
        _issue(issues, "clickhouse_source_missing", source_id)
    for source_id in sorted(set(active_files) - sqlite_ids):
        _issue(issues, "clickhouse_source_unexpected", source_id)
    for source_id in sorted(sqlite_ids - set(publications)):
        _issue(issues, "clickhouse_publication_missing", source_id)

    comparisons: dict[str, dict[str, Any]] = {}
    for report in reports:
        source_id = report["file"]["id"]
        active = active_files.get(source_id)
        publication = publications.get(source_id)
        streamed = clickhouse_content.get(source_id)
        comparison: dict[str, Any] = {
            "active_generation": int(publication[1]) if publication else None,
            "active_declared_records": int(active[4]) if active else None,
            "streamed_records": streamed["record_count"] if streamed else None,
            "streamed_content_sha256": streamed["content_sha256"] if streamed else None,
            "matches": True,
        }

        def mismatch(code: str) -> None:
            comparison["matches"] = False
            _issue(issues, code, source_id)

        if active is None:
            mismatch("clickhouse_file_comparison_unavailable")
        else:
            expected_file = report["file"]
            if (active[1], active[2], active[3], int(active[4])) != (
                expected_file["kind"], expected_file["path"], expected_file["status"], expected_file["declared_record_count"]
            ):
                mismatch("clickhouse_file_metadata_mismatch")
        if publication is not None and int(publication[2]) != report["file"]["declared_record_count"]:
            mismatch("clickhouse_publication_count_mismatch")
        if streamed is None:
            mismatch("clickhouse_content_missing")
        else:
            if streamed["record_count"] != report["file"]["scanned_record_count"]:
                mismatch("clickhouse_record_count_mismatch")
            if streamed["content_sha256"] != report["source_content_sha256"]:
                mismatch("clickhouse_content_digest_mismatch")
        comparisons[source_id] = comparison
    for source_id in sorted(set(clickhouse_content) - sqlite_ids):
        _issue(issues, "clickhouse_content_unexpected", source_id)

    summary = _aggregate(reports, streamed_records)
    summary["clickhouse_active_files"] = len(active_files)
    return {
        "schema": "source-quality-acceptance-v1",
        "audit_version": "canonical-record-v1",
        "scope": {
            "sqlite_role": "read-only import staging and content-version baseline",
            "clickhouse_role": "read-only currently active published generations",
            "original_source_bytes_re-read": False,
            "cross_file_duplicates_evaluated": False,
            "non_asset_semantics": "structural and canonical event-date checks only",
            "passed_meaning": "every staged file was audited and matched its stored version and ClickHouse active content; quality findings are reported rather than suppressed",
        },
        "started_at": started_at,
        "finished_at": datetime.now(timezone.utc).isoformat(),
        "duration_seconds": round(time.perf_counter() - started, 3),
        "passed": not issues and len(reports) == len(before["files"]),
        "catalog_data_version": expected_catalog_version,
        "sqlite_snapshot_stable": after == before,
        "clickhouse_active_stable": clickhouse_after == clickhouse_before,
        "summary": summary,
        "issues": issues,
        "clickhouse_comparisons": comparisons,
        "sources": reports,
    }


def _output_path(value: str) -> Path:
    from app.core.config import SERVER_ROOT

    output_root = (SERVER_ROOT / "data" / "quality-audits").resolve()
    output = Path(value).resolve()
    if not output.is_relative_to(output_root):
        raise SourceAcceptanceError("output must be inside server/data/quality-audits")
    if output.exists():
        raise SourceAcceptanceError("output already exists; choose a new path")
    return output


def _write_new_report(output: Path, report: dict[str, Any], database: Path) -> None:
    if output in {database, Path(str(database) + "-wal"), Path(str(database) + "-shm")}:
        raise SourceAcceptanceError("output cannot replace the input database or its sidecars")
    output.parent.mkdir(parents=True, exist_ok=True)
    temporary: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=output.parent, delete=False) as handle:
            temporary = Path(handle.name)
            json.dump(report, handle, ensure_ascii=False, indent=2, allow_nan=False)
            handle.write("\n")
        os.link(temporary, output)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def main() -> int:
    from app.core.config import load_config
    from app.version import __version__

    parser = argparse.ArgumentParser(description="Read-only full SQLite and ClickHouse source-quality acceptance")
    parser.add_argument("--database", type=Path, help="SQLite catalog path; defaults to the active service configuration")
    parser.add_argument("--output", required=True, help="New JSON path under server/data/quality-audits")
    arguments = parser.parse_args()
    config = load_config()
    database = (arguments.database or config.database_path).resolve()
    try:
        output = _output_path(arguments.output)
    except SourceAcceptanceError as error:
        parser.error(str(error))
    report: dict[str, Any]
    client = None
    try:
        from app.services.clickhouse_store import ClickHouseCatalogStore

        store = ClickHouseCatalogStore(config.clickhouse)
        client = store.client
        report = source_quality_acceptance(database, client)
        report["software_version"] = __version__
    except Exception as error:
        report = {
            "schema": "source-quality-acceptance-v1",
            "started_at": datetime.now(timezone.utc).isoformat(),
            "finished_at": datetime.now(timezone.utc).isoformat(),
            "software_version": __version__,
            "passed": False,
            "failure": {"type": type(error).__name__},
            "issues": [{"code": "acceptance_execution_failed"}],
        }
    finally:
        if client is not None:
            client.close()
    _write_new_report(output, report, database)
    print(json.dumps({
        "passed": report["passed"],
        "output": str(output),
        "issues": len(report.get("issues", [])),
        "files": report.get("summary", {}).get("sqlite_files"),
        "records": report.get("summary", {}).get("sqlite_records"),
    }, ensure_ascii=False), flush=True)
    return 0 if report["passed"] else 2


if __name__ == "__main__":
    raise SystemExit(main())
