from __future__ import annotations

from hashlib import sha256
import json

import pytest

from benchmarks.p4_cpu_audit import _STAGES, analyze


def _write(path, rows):
    raw = "".join(json.dumps(row) + "\n" for row in rows).encode()
    path.write_bytes(raw)
    return sha256(raw).hexdigest()


@pytest.fixture
def report(tmp_path):
    lanes = []
    for i, checked in enumerate((15., 21.)):
        run = str(i) * 32
        contract = "c" * 64
        pid = 41 + i
        sample = f"{run}.samples.jsonl"
        digest = _write(tmp_path / sample, [
            dict(seq=seq, sent=10. + i if seq <= 100 else 26., visible=11. + i if seq <= 100 else 26.1)
            for seq in range(1, 102)])
        prefix = f"{run}.1.audit"
        receipts = [
            dict(run=run, contract=contract, epoch=1, pid=pid, rows=stop, visible=stop,
                 digest=proof * 64, checked_at=when)
            for stop, when, proof in ((100, checked, "a"), (101, 27., "b"))]
        _write(tmp_path / f"{prefix}.jsonl", receipts)
        for role, stages in _STAGES.items():
            worker = role == "worker"
            _write(tmp_path / f"{prefix}-{role}.jsonl", [
                dict(run=run, epoch=1, rows=r["rows"], count=n, pid=pid if worker else 21 + i,
                     tid=pid if worker else 31 + i, at=r["checked_at"] + .01,
                     cpu_s=.5, thread_s=.4, cpu_ms=dict.fromkeys(stages, 1.), wall_ms=dict.fromkeys(stages, 2.))
                for r, n in zip(receipts, (100, 1))])
        phase = dict(
            epoch=1, audit_digest="b" * 64,
            cpu_reader=dict(pid=21 + i, tid=31 + i, start=9., end=30.),
            incremental=dict(rows=101, pages=2, peak_pending=100, replayed=0, progress_file=f"{prefix}.jsonl",
                             started_at=8., finished_at=29., digest="b" * 64, drain_ms=10. + i, checked_at_seal=100),
            audit_worker=dict(pid=pid, rows=101, pages=2, exitcode=0, cpu_s=1., digest="b" * 64))
        lanes.append(dict(run=run, contract=contract, lane_worker=dict(pid=21 + i), phases=[phase],
                          planned=101, verified=101, sample_archive=dict(file=sample, sha256=digest,
                                                                       rows=101, visible=101, sent=101)))
    path = tmp_path / "report.json"
    _write(path, [dict(complete=True, verified=202, lanes=lanes,
                       config=dict(restore=False, runs=2, incremental_audit=True, seconds=61))])
    return path


def test_oldest_pending_age_and_receipt_costs_use_the_original_clock(report):
    result = analyze(report)
    windows = result["windows_5s"]
    assert [row["end_s"] for row in windows] == [5, 10, 15]
    # A receipt exactly five seconds after first input goes in the second window.
    assert [row["checked_delta"] for row in windows] == [0, 100, 100]
    assert [row["pending_audit"] for row in windows] == [200, 100, 0]
    assert [row["audit_growth"] for row in windows] == [200, -100, -100]
    assert [row["oldest_pending_ms"] for row in windows] == [4000, 8000, None]
    assert [row["worker_stage_cpu_ms_per_1k"] for row in windows] == [None, 30, 30]
    assert result["lanes"]["1" * 32]["windows_5s"][0]["oldest_pending_ms"] == 3000
    assert result["drain_ms"] == 11. and result["pending_at_seal"] == 2
    assert result["worker_cpu_ms_per_1k"] == pytest.approx(2e6 / 202)
    assert result["stages"]["digest"]["cpu_ms"]["per_1k"] == pytest.approx(4000 / 202)
    assert result["stages"]["page_check"]["wall_ms"]["pages"] == 4


@pytest.mark.parametrize("fault", ["truncated", "pid", "epoch", "count", "stages", "time", "receipt"])
def test_mismatched_or_truncated_metrics_cannot_report_success(report, fault):
    file = next(report.parent.glob("*.audit-reader.jsonl"))
    rows = [json.loads(line) for line in file.read_bytes().splitlines()]
    if fault == "truncated":
        rows.pop()
    elif fault == "stages":
        del rows[0]["wall_ms"]["sqlite_read"]
    elif fault == "time":
        rows[1]["at"] = rows[0]["at"] - 1
    elif fault == "receipt":
        file = next(report.parent.glob("*.audit.jsonl"))
        rows = [json.loads(line) for line in file.read_bytes().splitlines()]
        rows[0]["checked_at"] = 10.5
    else:
        rows[0][fault] += 1
    _write(file, rows)
    with pytest.raises(ValueError):
        analyze(report)


def test_incomplete_and_recovery_do_not_publish_rates(tmp_path):
    path = tmp_path / "report.json"
    _write(path, [dict(complete=False)])
    assert analyze(path) == {"status": "incomplete"}
    _write(path, [dict(complete=True, config=dict(restore=True), lanes=[])])
    assert analyze(path) == {"status": "excluded_recovery"}
