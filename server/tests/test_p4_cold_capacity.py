"""Cold dispatch and sustained queue checks must not hide a slow lane."""
from __future__ import annotations

from hashlib import sha256
import json

import pytest

from benchmarks import p4_capacity, p4_cold_capacity as cold
from benchmarks.p4_samples import read_samples
from test_p4_commit_metrics import business
from test_p4_ladder_audit import _isolated, _trace
from test_p4_ladder_isolation import lane_report
from test_p4_stream_ladder import archive


def _trial(root, *, backlog=False, modify=None):
    report, path = business(root)
    report["config"].update(incremental_audit=True, source_pipeline=True, source_batch=8, fetch="drain",
                            split_delivery=True, direct_delivery=True)
    for i, lane in enumerate(report["lanes"]):
        phase, = lane["phases"]
        other = _isolated()["lanes"][i]["phases"][0]
        phase.update(phase_start=49999, send_epoch=50000, restored_rows=0, http_audit_ms=180,
                     segmented_audit_ms=68000, incremental=other["incremental"], source_groups=484,
                     source_peak=1, source_pipeline=True, split_fetch=True)
        phase["decision_worker"].update(split_delivery=True, direct_delivery=True, provisional=False,
                                        delivery_rows=dict(PREVIEW=484, COMMITTED=484, sqlite=0))
        phase["audit_worker"]["pages"] = 5
        phase["incremental"]["peak_pending"] = 100
        _trace(root, lane, phase, 1)
        if not backlog:
            trace = root / phase["incremental"]["progress_file"]
            receipts = [json.loads(line) for line in trace.read_bytes().splitlines()]
            for receipt, when in zip(receipts, [13, 26, 38, 51, 62], strict=True):
                receipt["checked_at"] = 50000 + when
            trace.write_bytes(b"".join(json.dumps(r).encode() + b"\n" for r in receipts))
        metadata = lane["sample_archive"]
        source = root / metadata["file"]
        data = bytearray()
        for row in read_samples(source):
            row.update(ack_ms=.25, source_take_ms=.3, source_verify_ms=.35, source_fetch_ms=.05,
                       source_put_ms=.05, source_ms=.75, queue_ms=.25, model_ms=2., join_ms=1.,
                       verified_wait_ms=.5, journal_queue_ms=.25, journal_ms=.75, decision_write_ms=.75,
                       ordered_commit_ms=95., depth=3)
            if modify:
                modify(i, row)
            data.extend(json.dumps(row).encode() + b"\n")
        source.write_bytes(data)
        metadata["sha256"] = sha256(data).hexdigest()
    path.write_text(json.dumps(report), encoding="utf-8")
    return path


def _delay(row, ms):
    for field in ("sent", "durable", "visible", "committed_at"):
        row[field] += ms / 1000
    row["schedule_lag_ms"] = ms
    row["planned_to_visible_ms"] += ms
    row["planned_to_committed_ms"] += ms


def test_shared_clock_does_not_drop_late_rows_or_average_out_slow_lane(tmp_path):
    def modify(index, row):
        if not index and row["seq"] in (79, 80, 81, 82):
            _delay(row, 250 if row["seq"] <= 80 else 50)
        if index and row["seq"] <= 6:
            row.update(committed_ms=100, committed_at=row["sent"] + .1, planned_to_committed_ms=100,
                       ordered_commit_ms=100)

    result = cold.analyze(_trial(tmp_path / "slow", modify=modify))
    assert result["status"] == "following" and not result["can_increase"]
    cohorts = result["cohorts"]
    first = cohorts["first_10s"]
    assert first["rows"] == 158 and first["slow"] == 6
    assert first["p95_ms"] == 51 and first["worst_lane_p95_ms"] == first["p99_ms"] == 100
    assert first["ordered_p95_ms"] == 95
    assert cohorts["planned_first_10s"]["rows"] == 160
    assert cohorts["after_10s"]["rows"] == 810 and cohorts["all"]["rows"] == 968
    assert result["lanes"][0]["windows_10s"][0]["unsent"] == 2
    assert "first_10s:committed_p95_or_missing_lane" in result["stop_reasons"]


def test_busy_time_counts_each_batch_once_and_clips_to_input_period(tmp_path, monkeypatch):
    path = _trial(tmp_path / "ok")
    checked = p4_capacity.analyze(path)
    monkeypatch.setattr(p4_capacity, "analyze", lambda _: pytest.fail("validated twice"))
    result = cold.analyze(path, capacity=checked)
    assert result["can_increase"] and not result["p4_closed"] and result["common_send_epoch"]
    first = result["cohorts"]["first_10s"]
    assert first["max_sampled_inbox"] == 3 and first["queue_p95_ms"] == .25
    assert len(first["stages_p95_ms"]) == 13
    assert first["stages_p95_ms"]["write"] == .75
    assert first["stages_p95_ms"]["committed_delivery"] == 46
    for lane in result["lanes"]:
        assert lane["batches"] == {2: 242}
        assert lane["model_busy_s"] == pytest.approx(.480)
        assert lane["model_busy_fraction"] == pytest.approx(.008)
        assert lane["first_10s_busy_fraction"] == pytest.approx(.008)


def test_audit_growth_forbids_ramp_even_when_receipts_fast(tmp_path):
    result = cold.analyze(_trial(tmp_path / "growing", backlog=True))
    assert result["windows_10s"][-1]["pending_audit"] == 960
    assert result["stop_reasons"] == ["growing_pending_audit"] and not result["can_increase"]
    assert result["cohorts"]["all"]["latency_ok"]
    assert "kafka_lag" not in result["windows_10s"][0]


def test_tail_lag_not_hidden_by_low_overall_p95(tmp_path):
    def modify(index, row):
        if index and row["seq"] > 482:
            _delay(row, 251)

    result = cold.analyze(_trial(tmp_path / "tail", modify=modify))
    assert result["status"] == "overloaded" and "ladder_overloaded" in result["stop_reasons"]
    assert result["lanes"][1]["last_second_max_lag_ms"] == 251
    assert result["cohorts"]["all"]["late_sends"] == 2
    assert result["stop_reasons"][-1].endswith(":late_tail")


@pytest.mark.parametrize(("slow_batches", "stop"), [(2, False), (3, True)])
def test_sustained_midrun_lag_detected_even_after_catching_up(tmp_path, slow_batches, stop):
    def modify(index, row):
        batch = (row["seq"] - 1) // 2
        if index and 40 <= batch < 160:
            if batch % 40 < slow_batches:
                _delay(row, 251)
            elif batch % 40 == slow_batches:
                _delay(row, 50)

    result = cold.analyze(_trial(tmp_path / "midrun", modify=modify))
    assert result["status"] == "following" and result["lanes"][1]["last_second_max_lag_ms"] == 0
    assert [w["late_sends"] for w in result["lanes"][1]["windows_10s"]] == [0] + [slow_batches * 2] * 3 + [0, 0]
    assert any(s.endswith(":sustained_lag") for s in result["stop_reasons"]) is stop
    assert result["can_increase"] is not stop


@pytest.mark.parametrize("bad", ["manifest", "archive", "wrong_batch_clock"])
def test_corrupt_or_inconsistent_evidence_cannot_publish_partial_metrics(tmp_path, bad):
    def modify(index, row):
        if bad == "wrong_batch_clock" and index and row["seq"] == 484:
            row.update(model_ms=1, join_ms=2)

    path = _trial(tmp_path / "bad", modify=modify)
    checked = p4_capacity.analyze(path)
    assert checked["status"] == "following"
    if bad == "manifest":
        path.write_bytes(path.read_bytes() + b" ")
    elif bad == "archive":
        with next(path.parent.glob("*.samples.jsonl")).open("ab") as stream:
            stream.write(b"{}\n")
    result = cold.analyze(path, capacity=checked)
    assert result["status"] == "incomplete" and not result["can_increase"]
    assert "cohorts" not in result


def test_cli_legacy_reports_keep_measurements_but_cannot_promote(tmp_path, capsys):
    _, path = business(tmp_path / "legacy")
    other = archive(tmp_path / "preview", lane_report())
    with pytest.raises(SystemExit) as error:
        cold.main([str(path), str(other), str(tmp_path / "missing.json")])
    assert error.value.code == 2
    legacy, preview, missing = json.loads(capsys.readouterr().out)["steps"]
    assert not legacy["can_increase"] and not legacy["common_send_epoch"]
    assert legacy["cohorts"]["first_10s"]["p95_ms"] == 51
    assert legacy["cohorts"]["all"]["ordered_p95_ms"] is None
    assert legacy["stop_reasons"] == ["unverified_common_epoch", "missing_online_audit"]
    assert preview["status"] == "unsupported_commit" and missing["status"] == "incomplete"
