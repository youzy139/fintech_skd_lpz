from __future__ import annotations

import json
from pathlib import Path

import pytest

from benchmarks import p4_capacity, p4_cpu_cold as cold
from test_p4_cold_capacity import _delay, _trial
from test_p4_commit_metrics import business


def _ready(path: Path) -> tuple[dict, dict]:
    report = json.loads(path.read_bytes())
    report["monotonic_start"] = 49990.
    for lane in report["lanes"]:
        phase, = lane["phases"]
        phase.update(ready_ms=100, readiness_at=dict(
            client_open=49992., writer=49994., audit=49996., model=49999.4,
            seed_ack=49999.5, websockets=49999.95))
    return report, report["lanes"][0]["phases"][0]


def test_late_rows_stay_in_plan_and_bucket_edges_are_exclusive(tmp_path):
    def modify(index, row):
        if index == 0 and row["seq"] in (3, 4, 23, 24):
            _delay(row, 250.)
        if index == 1 and row["seq"] <= 4:
            row.update(committed_at=row["sent"] + .1, committed_ms=100.,
                       planned_to_committed_ms=100., ordered_commit_ms=100.)

    path = _trial(tmp_path / "late", modify=modify)
    result = cold.analyze(path.parent)
    assert result["status"] == "following" and not result["p4_closed"]
    assert [row["rows"] for row in result["planned"]] == [8, 8, 16, 16]
    assert [row["rows"] for row in result["actual"]] == [6, 10, 16, 14]
    first = result["planned"][0]
    assert first["slow"] == 4 and first["worst_lane_p95_ms"] == 100
    assert first["longest_for_slow"] == {"committed_delivery": 4}
    assert first["ack_ge100"] == 0
    assert first["p95_ms"]["committed"] == 100
    assert first["p95_ms"]["planned_to_committed"] == 299
    assert first["p95_ms"]["queue"] == .25
    assert first["p95_ms"]["model"] == 2.
    assert first["p95_ms"]["verified_wait"] == .5
    assert first["p95_ms"]["writer_queue"] == .25
    assert first["p95_ms"]["write"] == .75
    assert first["p95_ms"]["preview_ws"] == 85.
    assert first["p95_ms"]["ordered_commit"] == 100.
    assert first["p95_ms"]["await_last_flink_preview"] is None
    assert result["runs"][0]["readiness_from_epoch_ms"]["model"] is None
    assert result["launch_to_epoch_ms"] is None


def test_join_uses_last_preview_in_model_batch_and_never_counts_overlap_twice():
    a = dict(batch=2, sent=1., source_ms=10., queue_ms=5., model_ms=5., response_ms=3.,
             checked=1.051, join_ms=35., verified_wait_ms=4., preview_ms=18.)
    b = dict(a, preview_ms=50.)
    for row, wait, residual in cold._joined([a, b]):
        assert wait == pytest.approx(27.)
        assert residual == pytest.approx(1.)
    for row, wait, residual in cold._joined([a, a]):
        assert wait == 0.
        assert residual == pytest.approx(28.)
    for broken in ([a], [a, dict(b, checked=1.052)], [a, dict(b, preview_ms=52.)],
                   [a, dict(b, response_ms=4.)], [a, dict(b, batch=1)]):
        with pytest.raises(ValueError):
            list(cold._joined(broken))


def test_readiness_uses_original_clock_and_first_real_transaction(tmp_path, monkeypatch):
    path = _trial(tmp_path / "ready")
    report, _ = _ready(path)
    path.write_text(json.dumps(report), encoding="utf-8")
    capacity = p4_capacity.analyze(path)
    monkeypatch.setattr(p4_capacity, "analyze", lambda _: pytest.fail("duplicate validation"))
    result = cold.analyze(path, capacity=capacity)
    assert result["launch_to_epoch_ms"] == 10000
    lane = result["runs"][0]
    ready = lane["readiness_from_epoch_ms"]
    assert ready["writer"] == -6000
    assert ready["flink_ready"] == pytest.approx(-900)
    assert ready["seed_ack"] == -500 and ready["seed_commit"] is None
    assert ready["websockets"] == pytest.approx(-50)
    assert lane["first_burst"]["rows"] == 2
    first = lane["first_from_epoch"]
    assert first["model_start_ms"] == 1 and first["model_end_ms"] == 3
    assert first["full_rows"] == 2 and first["full_start_ms"] == pytest.approx(4.25)
    assert first["full_end_ms"] == pytest.approx(5)
    assert first["committed_ws_ms"] == pytest.approx(49)
    assert first["preview_ws_ms"] == pytest.approx(90)


@pytest.mark.parametrize("fault", ["backwards", "missing_epoch", "report_changed", "trailing_row", "nan"])
def test_bad_evidence_never_exposes_partial_buckets(tmp_path, fault):
    path = _trial(tmp_path / fault)
    report, phase = _ready(path)
    if fault == "backwards":
        phase["readiness_at"]["model"] = 49994.
    elif fault == "missing_epoch":
        phase.pop("send_epoch")
    elif fault == "nan":
        phase["readiness_at"]["audit"] = float("nan")
    path.write_text(json.dumps(report), encoding="utf-8")
    capacity = p4_capacity.analyze(path)
    if fault == "report_changed":
        path.write_bytes(path.read_bytes() + b" ")
    elif fault == "trailing_row":
        with next(path.parent.glob("*.samples.jsonl")).open("ab") as out:
            out.write(b"{}\n")
    result = cold.analyze(path, capacity=capacity)
    assert result["status"] == "incomplete"
    assert "planned" not in result and "runs" not in result


def test_cli_writes_only_new_evidence_and_surfaces_unsupported_inputs(tmp_path, monkeypatch, capsys):
    data = tmp_path / "data"
    monkeypatch.setattr(cold, "DATA", data)
    path = _trial(tmp_path / "ready")
    dest = data / "cold.json"
    cold.main([str(path), "--output", str(dest)])
    original = dest.read_bytes()
    assert json.loads(original)["planned"][0]["rows"] == 8
    for invalid in (dest, tmp_path / "outside.json", data / "bad.txt"):
        with pytest.raises(SystemExit) as e:
            cold.main([str(path), "--output", str(invalid)])
        assert e.value.code == 2
    assert dest.read_bytes() == original
    _, path = business(tmp_path / "legacy")
    with pytest.raises(SystemExit) as e:
        cold.main([str(path)])
    assert e.value.code == 2
    assert json.loads(capsys.readouterr().out)["status"] == "unsupported_pipeline"
