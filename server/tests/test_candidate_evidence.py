from __future__ import annotations

import hashlib
import json
import os
import sys
from pathlib import Path

import pytest

from scripts.candidate_evidence import (
    INDEX_DIGEST_FILE,
    INDEX_FILE,
    build_index,
    evidence_directory,
    file_digest,
    read_runs,
    run_command,
)


@pytest.fixture(autouse=True)
def isolate_subprocess_coverage(monkeypatch):
    """只关闭测试子进程采集；父 pytest 的分支覆盖率继续正常记录。"""
    for name in tuple(os.environ):
        if name.startswith("COV_CORE_") or name == "COVERAGE_PROCESS_START":
            monkeypatch.delenv(name, raising=False)


def metadata(evidence: Path, labels: list[str]) -> None:
    (evidence / "baseline.json").write_text(json.dumps({
        "candidate": {"version": "v0.6.19-test"},
        "expected_checks": labels,
    }), encoding="utf-8")


def test_run_records_real_output_timing_exit_code_and_digests(tmp_path):
    evidence = tmp_path / "server" / "data" / "evidence"
    evidence.mkdir(parents=True)
    record = run_command(
        tmp_path, evidence, "sample",
        [sys.executable, "-c", "print('evidence-ok')"], revision="test-sha",
    )
    assert record["exit_code"] == 0
    assert record["conclusion"] == "success"
    assert record["source_revision"] == "test-sha"
    assert record["duration_ms"] >= 0
    assert record["started_at"] <= record["ended_at"]
    log = tmp_path / record["log"]
    assert "evidence-ok" in log.read_text(encoding="utf-8")
    assert record["log_sha256"] == file_digest(log)
    assert len(record["script_sha256"]) == 64
    assert read_runs(evidence / "runs.jsonl") == [record]


def test_index_preserves_failed_attempt_but_uses_latest_result_per_label(tmp_path):
    evidence = tmp_path / "server" / "data" / "evidence"
    evidence.mkdir(parents=True)
    metadata(evidence, ["sample"])
    failed = run_command(tmp_path, evidence, "sample", [sys.executable, "-c", "print('bad'); raise SystemExit(3)"], "sha")
    succeeded = run_command(tmp_path, evidence, "sample", [sys.executable, "-c", "print('good')"], "sha")
    assert failed["conclusion"] == "failure"
    report = build_index(tmp_path, evidence, revision="sha", tracked_clean=True)
    assert report["complete"] is True
    assert report["failed_checks"] == []
    assert report["latest_runs"]["sample"] == succeeded
    assert len(read_runs(evidence / "runs.jsonl")) == 2
    paths = {item["path"] for item in report["files"]}
    assert paths == {"baseline.json", "runs.jsonl", Path(failed["log"]).name, Path(succeeded["log"]).name}
    payload = (evidence / INDEX_FILE).read_bytes()
    assert json.loads(payload)["source_revision"] == "sha"
    assert (evidence / INDEX_DIGEST_FILE).read_text(encoding="utf-8").startswith(hashlib.sha256(payload).hexdigest())


def test_index_reports_missing_failed_and_dirty_without_erasing_evidence(tmp_path):
    evidence = tmp_path / "server" / "data" / "evidence"
    evidence.mkdir(parents=True)
    metadata(evidence, ["missing", "failed"])
    run_command(tmp_path, evidence, "failed", [sys.executable, "-c", "raise SystemExit(2)"], "sha")
    report = build_index(tmp_path, evidence, revision="sha", tracked_clean=False)
    assert report["complete"] is False
    assert report["missing_checks"] == ["missing"]
    assert report["failed_checks"] == ["failed"]
    assert report["tracked_tree_clean"] is False


def test_index_validates_metadata_and_symlinks(tmp_path):
    evidence = tmp_path / "server" / "data" / "evidence"
    evidence.mkdir(parents=True)
    (evidence / "baseline.json").write_text(json.dumps({"expected_checks": []}), encoding="utf-8")
    with pytest.raises(ValueError, match="expected_checks"):
        build_index(tmp_path, evidence, revision="sha", tracked_clean=True)
    metadata(evidence, ["one", "one"])
    with pytest.raises(ValueError, match="不能重复"):
        build_index(tmp_path, evidence, revision="sha", tracked_clean=True)
    metadata(evidence, ["one"])
    if hasattr(sys, "getwindowsversion"):
        pytest.skip("Windows 符号链接需要额外权限，路径防护由目录边界测试覆盖")
    (evidence / "linked").symlink_to(evidence / "baseline.json")
    with pytest.raises(ValueError, match="符号链接"):
        build_index(tmp_path, evidence, revision="sha", tracked_clean=True)


def test_evidence_directory_cannot_escape_private_workspace_data(tmp_path):
    with pytest.raises(ValueError, match="server/data"):
        evidence_directory(tmp_path, "original-data")
    with pytest.raises(ValueError, match="server/data"):
        evidence_directory(tmp_path, tmp_path / "outside")
    accepted = evidence_directory(tmp_path, "server/data/candidate/evidence")
    assert accepted.is_dir()
    assert accepted.is_relative_to(tmp_path / "server" / "data")


def test_run_rejects_unsafe_label_and_empty_command(tmp_path):
    evidence = tmp_path / "server" / "data" / "evidence"
    evidence.mkdir(parents=True)
    with pytest.raises(ValueError, match="检查标签"):
        run_command(tmp_path, evidence, "../escape", [sys.executable, "-c", "pass"], "sha")
    with pytest.raises(ValueError, match="命令"):
        run_command(tmp_path, evidence, "safe", [], "sha")
