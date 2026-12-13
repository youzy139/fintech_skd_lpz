from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pytest

from benchmarks.lifecycle_acceptance import (
    LifecycleAcceptanceError,
    _output_path,
    _write_new_report,
    run_lifecycle_drill,
)


class FakeArchive:
    def __init__(self):
        self.bucket = "isolated-lifecycle-test"
        self.values: dict[str, bytes] = {}

    def archive(self, source):
        payload = source.absolute_path.read_bytes()
        digest = hashlib.sha256(payload).hexdigest()
        key = f"raw/{source.id}/{digest}"
        self.values[key] = payload
        return {
            "source_id": source.id,
            "bucket": self.bucket,
            "key": key,
            "sha256": digest,
            "size": len(payload),
        }

    def verify(self, source, metadata):
        payload = self.values[metadata["key"]]
        assert metadata["bucket"] == self.bucket
        assert len(payload) == source.size == metadata["size"]
        assert hashlib.sha256(payload).hexdigest() == metadata["sha256"]
        return {"verified": True}

    def put_bytes(self, key, payload, content_type="application/x-ndjson"):
        self.values[key] = payload

    def get_bytes(self, key):
        return self.values[key]


def test_lifecycle_drill_recomputes_archives_recovers_and_preserves_raw(tmp_path: Path, monkeypatch):
    monkeypatch.setenv("AUTH_INITIAL_ADMIN_PASSWORD", "isolated-placeholder-password")
    work_dir = tmp_path / "isolated-drill"
    archive = FakeArchive()

    report = run_lifecycle_drill(work_dir, archive)

    assert report["passed"] is True
    assert len(report["checks"]) == 9
    assert all(report["checks"].values())
    assert report["recompute"] == {"sources": 1, "records": 3}
    assert report["audit"]["before"] == 250
    assert report["audit"]["archived"] == 150
    assert report["audit"]["online_after"] == 100
    assert report["audit"]["recovered"] == 250
    assert report["derived_rows_remaining"] == 0
    assert report["scope"] == {
        "isolated_stores": True,
        "synthetic_source": True,
        "production_delete_executed": False,
        "competition_files_read_or_modified": False,
        "production_automatic_delete_enabled": False,
    }
    raw_path = work_dir / "sources" / "social.csv"
    assert raw_path.is_file()
    assert hashlib.sha256(raw_path.read_bytes()).hexdigest() == report["source"]["sha256"]
    assert len(archive.values) == 2


def test_lifecycle_drill_refuses_to_reuse_work_directory(tmp_path: Path):
    work_dir = tmp_path / "existing-drill"
    work_dir.mkdir()
    archive = FakeArchive()

    with pytest.raises(FileExistsError):
        run_lifecycle_drill(work_dir, archive)

    assert archive.values == {}


def test_lifecycle_output_is_confined_and_never_overwritten(tmp_path: Path, monkeypatch):
    import app.core.config as config

    monkeypatch.setattr(config, "SERVER_ROOT", tmp_path)
    root = tmp_path / "data" / "lifecycle-audits"
    output = root / "report.json"

    with pytest.raises(LifecycleAcceptanceError, match="inside"):
        _output_path(str(tmp_path / "outside.json"))

    assert _output_path(str(output)) == output
    _write_new_report(output, {"passed": True})
    assert json.loads(output.read_text(encoding="utf-8")) == {"passed": True}
    original = output.read_bytes()

    with pytest.raises(LifecycleAcceptanceError, match="already exists"):
        _output_path(str(output))
    with pytest.raises(FileExistsError):
        _write_new_report(output, {"passed": False})
    assert output.read_bytes() == original
