from __future__ import annotations

import json

import pytest

from benchmarks import p4_capacity
from benchmarks.p4_capacity import analyze, main, summarize
from test_p4_ladder import make_report
from test_p4_ladder_audit import _archived, _isolated
from test_p4_stream_ladder import archive


def _example(tmp_path):
    report = _isolated()
    report["monotonic_start"] = 49990
    for index, lane in enumerate(report["lanes"]):
        phase, = lane["phases"]
        phase["model_worker"].update(active_cpu_s=1 + index, cpu_s=2 + index)
        for row in lane["samples"]:
            delay = (90, 110)[index]
            row.update(visible=row["sent"] + delay / 1000, input_to_visible_ms=delay)
            # Differences are per pair, including occasional negative differences.
            if row["seq"] <= 242:
                row.update(preview_ms=4, transaction_ms=2)
            else:
                row.update(preview_ms=1, transaction_ms=5)
    path = _archived(tmp_path / "run", report)
    for lane in report["lanes"]:
        trace = path.parent / lane["phases"][0]["incremental"]["progress_file"]
        rows = [json.loads(line) for line in trace.read_bytes().splitlines()]
        for row, offset in zip(rows, [25, 40, 50, 61, 62], strict=True):
            row["checked_at"] = 50000 + offset
        trace.write_bytes(b"".join(json.dumps(row).encode() + b"\n" for row in rows))
    return path, report


def test_preview_transaction_task_and_cpu_use_distinct_boundaries(tmp_path):
    path, _ = _example(tmp_path)
    summary = summarize([path])
    assert summary["p4_closed"] is False
    step, = summary["steps"]
    assert step["status"] == "following" and not step["p4_closed"]
    assert step["arrival_per_s"] == step["target_per_s"] == 16
    assert step["visible_per_s"] == pytest.approx(968 / 60.36)
    assert step["first_60s_visible_per_s"] == 16
    assert step["final_window"]["verified_inputs_per_s"] == pytest.approx(968 / 70)
    assert step["with_startup"]["startup_s"] == 10
    assert step["with_startup"]["verified_inputs_per_s"] == pytest.approx(968 / 80)
    assert step["preview"]["worst_lane_p95_ms"] == 110
    assert [lane["p95_ms"] for lane in step["preview"]["runs"]] == [90, 110]
    assert step["flink"]["preview_received_ms"]["p95"] == 4
    assert step["flink"]["read_committed_received_ms"]["p95"] == 5
    assert step["flink"]["committed_minus_preview_ms"] == dict(p50=1, p95=4, p99=4, max=4)
    cpu = step["cpu"]
    assert cpu["model_active_ms_per_input"] == pytest.approx(3000 / 968)
    assert cpu["model_process_ms_per_input"] == pytest.approx(5000 / 968)
    assert cpu["audit_process_ms_per_input"] == pytest.approx(10 / 968)
    assert cpu["lane_process_ms_per_input"] == pytest.approx(1000 / 968)
    assert cpu["model_batches"] == 484 and cpu["inputs_per_batch"] == 2
    assert cpu["decision_process_ms_per_input"] is None and step["business_committed"] is None


def test_passes_only_ladder_checked_business_metrics_and_separate_worker_cpu(tmp_path, monkeypatch):
    path, _ = _example(tmp_path)
    original = p4_capacity.step
    business = dict(p95_ms=42, verified=968)

    def checked(report, source):
        result = original(report, source)
        result["business_committed"] = business
        for lane in report["lanes"]:
            lane["phases"][0]["decision_worker"] = dict(cpu_s=.5)
        return result

    monkeypatch.setattr(p4_capacity, "step", checked)
    result = analyze(path)
    assert result["business_committed"] == business
    assert result["cpu"]["decision_process_ms_per_input"] == pytest.approx(1000 / 968)


def test_receipts_and_websocket_are_counted_at_actual_time_not_final_total(tmp_path):
    path, _ = _example(tmp_path)
    windows = analyze(path)["windows_10s"]
    assert [w["checked"] for w in windows] == [0, 0, 200, 200, 400, 600]
    assert [w["visible"] for w in windows] == [160, 320, 480, 640, 800, 960]
    assert windows[2]["checked_per_s"] == 20 and windows[3]["checked_per_s"] == 0
    assert windows[2]["audit_growth"] == -40 and windows[3]["audit_growth"] == 160
    assert windows[-1]["pending_audit"] == 360
    assert all(w["visible_per_s"] == w["sent_per_s"] == 16 for w in windows)


def test_overload_retains_schedule_debt_and_never_fabricates_cpu_or_audits(tmp_path):
    path = archive(tmp_path / "slow", make_report(seconds=71, lag=lambda i: i // 2 * 50))
    result = analyze(path)
    assert result["status"] == "overloaded" and result["arrival_per_s"] < result["target_per_s"]
    assert result["final_window"] is None and result["with_startup"] is None
    assert all(cost is None for cost in result["cpu"].values())
    windows = result["windows_10s"]
    assert len(windows) == 7 and windows[-1]["unsent"] > windows[0]["unsent"] > 0
    assert windows[-1]["pending_audit"] is None and windows[-1]["checked"] is None


@pytest.mark.parametrize("fault", ["future_start", "cpu_clock", "batch_count", "driver", "unknown",
                                   "broken_sample", "truncated_receipt", "early_receipt", "failed_checkpoint"])
def test_partial_or_inconsistent_evidence_never_publishes_rates(tmp_path, fault):
    path, report = _example(tmp_path)
    lane = report["lanes"][0]
    stage = lane["phases"][0]
    trace = path.parent / stage["incremental"]["progress_file"]
    if fault == "future_start":
        report["monotonic_start"] = 50001
    elif fault == "cpu_clock":
        stage["model_worker"]["active_cpu_s"] = 5
    elif fault == "batch_count":
        stage["model_worker"]["batches"] += 1
    elif fault == "driver":
        report["complete"] = False
    elif fault == "unknown":
        lane["unknown_counts"] = True
    elif fault == "broken_sample":
        (path.parent / lane["sample_archive"]["file"]).write_bytes(b"")
    elif fault == "truncated_receipt":
        trace.write_bytes(trace.read_bytes()[:-1])
    elif fault == "early_receipt":
        trace.write_bytes(trace.read_bytes().replace(b"50025", b"50023"))
    elif fault == "failed_checkpoint":
        stage["checkpoints"]["failed"] += 1
    path.write_text(json.dumps(report))
    step = analyze(path)
    assert step["status"] == "incomplete"
    assert "cpu" not in step and "arrival_per_s" not in step and "final_window" not in step


def test_cli_marks_invalid_paths_and_preserves_valid_peers(tmp_path, capsys):
    stream, _ = _example(tmp_path)
    legacy = tmp_path / "legacy.json"
    legacy.write_text(json.dumps(make_report()))
    with pytest.raises(SystemExit) as error:
        main([str(stream), str(legacy), str(tmp_path / "missing.json")])
    assert error.value.code == 2
    results = json.loads(capsys.readouterr().out)["steps"]
    assert [step["status"] for step in results] == ["following", "unsupported_storage", "incomplete"]
