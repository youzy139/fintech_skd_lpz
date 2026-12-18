from __future__ import annotations

import json
from hashlib import sha256

import pytest

from benchmarks.p4_ladder import step, summarize
from benchmarks.p4_capacity import analyze
from benchmarks.p4_stream_ladder import recovery_decisions
from test_p4_ladder_isolation import lane_report
from test_p4_stream_ladder import archive


def business(tmp_path, *, delay=51, vector=False):
    report = lane_report()
    report["config"].update(business_commit=True, vector=vector)
    for i, lane in enumerate(report["lanes"]):
        stage, = lane["phases"]
        stage["model_worker"]["vector"] = vector
        lane.update(seal_to_final_ms=6000)
        stage.update(seal_start=50064, epoch=1, decision_worker=dict(
            pid=i + 334, exitcode=0, cpu_s=5, startup_ms=1200, epoch=1, groups=242,
            restored_rows=0, rows=484, positions=[484, 0, 0, 0, 0, 0, 0]))
        for part in range(2, 7):
            stage["input_target"][str(part)] = stage["input_committed"][str(part)] = 2
            stage["partition_quotes"][str(part)] = 0
            stage["tails"][f"marketlens.rt.{lane['run']}.inc-partitioned-in:{part}"] = 2
        lane["seal"]["partition_count"] = 7
        for row in lane["samples"]:
            elapsed = delay if i else 49
            row.update(committed_at=row["sent"] + elapsed / 1000, committed_ms=elapsed,
                       decision_write_ms=0, planned_to_committed_ms=elapsed)
    return report, archive(tmp_path, report)


def test_business_metrics_are_separate_and_pair_only_one_dimension(tmp_path):
    original = archive(tmp_path / "base", lane_report())
    _, old = business(tmp_path / "commit")
    _, fast = business(tmp_path / "vector", vector=True)
    results = summarize([original, old, fast])
    assert results["business_commit_compared_groups"] == results["vector_compared_groups"] == 2
    assert not results["conflicts"]
    for row in results["steps"][1:]:
        assert row["status"] == "following"
        assert row["business_committed"]["latency_ok"]
        assert row["business_committed"]["p95_ms"] == 51 and row["p95_ms"] == 90
    report, path = business(tmp_path / "slow", delay=101)
    row = step(report, path)
    assert row["latency_ok"] and not row["business_committed"]["latency_ok"]
    assert row["business_committed"]["slow"] == 484


def test_capacity_windows_track_actual_decision_receipts_independently(tmp_path):
    _, path = business(tmp_path / "late", delay=1000)
    result = analyze(path)
    first = result["windows_10s"][0]
    assert first["sent"] == first["visible"] == 160
    assert first["flink_received"] == first["pending_flink"] == 80
    assert first["business_received"] == 152
    assert first["pending_business"] == 8
    assert first["business_per_s"] == 15.2
    assert result["windows_10s"][1]["business_per_s"] == 16
    prior = analyze(archive(tmp_path / "base", lane_report()))["windows_10s"][0]
    assert prior["pending_business"] is prior["business_received"] is prior["business_per_s"] is None


@pytest.mark.parametrize("change", [
    dict(exitcode=1), dict(pid=201), dict(pid=300), dict(pid=101), dict(pid=1), dict(epoch=2),
    dict(groups=3), dict(rows=483), dict(restored_rows=10), dict(positions=[484]),
    dict(positions=[483, 1, 0, 0, 0, 0, 0]), dict(cpu_s=-1), dict(startup_ms=0),
])
def test_bad_decision_proof_invalidates_all_performance_claims(tmp_path, change):
    report, path = business(tmp_path / "archive")
    report["lanes"][0]["phases"][0]["decision_worker"].update(change)
    result = step(report, path)
    assert result["status"] == "incomplete"
    assert "business_committed" not in result and result["final_window"] is None


def test_corrupt_committed_time_and_unannounced_vector_mode(tmp_path):
    report, path = business(tmp_path / "archive")
    report["config"]["vector"] = True
    assert step(report, path)["status"] == "incomplete"
    report["config"]["vector"] = False
    proof = report["lanes"][0]["sample_archive"]
    samples = path.parent / proof["file"]
    raw = samples.read_bytes().replace(b'"committed_ms": 49,', b'"committed_ms": 0,', 1)
    samples.write_bytes(raw)
    proof["sha256"] = sha256(raw).hexdigest()
    assert step(report, path)["status"] == "incomplete"


def test_recovery_includes_physical_duplicate_even_on_an_idle_partition(tmp_path):
    run = "a" * 32
    rows = []
    for i, (part, offset) in enumerate([(6, 1), (0, 1), (0, 2), (0, 3)], 1):
        rows.append(dict(seq=i, sent=i, visible=i+.05, durable=i+.01, batch=1, committed_at=i+.04,
                         committed_ms=40, planned_to_committed_ms=40, decision_write_ms=1,
                         input_to_visible_ms=50, schedule_lag_ms=0, journal_ms=1, partition=part, offset=offset))
    raw = b"".join(json.dumps(row).encode() + b"\n" for row in rows)
    name = run + ".samples.jsonl"
    (tmp_path / name).write_bytes(raw)
    lanes = [dict(planned=4, run=run, phases=[dict(decision_worker=dict(positions=p))
                 for p in ([1, 0, 0, 0, 0, 0, 1], [3, 0, 0, 0, 0, 0, 2])],
                 sample_archive=dict(rows=4, sent=4, visible=4, file=name, sha256=sha256(raw).hexdigest()))]
    path = tmp_path / "report.json"
    assert recovery_decisions(path, lanes)
    for phase in lanes[0]["phases"]:
        phase.update(source_groups=2, source_peak=1)
    assert recovery_decisions(path, lanes, 8)
    lanes[0]["phases"][1]["source_groups"] = 1
    assert not recovery_decisions(path, lanes, 8)
    for phase in lanes[0]["phases"]:
        del phase["source_groups"], phase["source_peak"]
    lanes[0]["phases"][1]["decision_worker"]["positions"][-1] = 1
    assert not recovery_decisions(path, lanes)
