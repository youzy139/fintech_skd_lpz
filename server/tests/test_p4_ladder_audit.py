from __future__ import annotations

import json

import pytest

from benchmarks.p4_ladder import step, summarize
from test_p4_ladder import make_report
from test_p4_stream_ladder import archive


def process_report():
    report = make_report(model="pipe")
    report["config"]["audit"] = "process"
    for i, lane in enumerate(report["lanes"]):
        worker = dict(pid=101 + i, exitcode=0, rows=lane["planned"], digest=lane["final_sha256"],
                      cpu_s=.005, elapsed_ms=10)
        lane["phases"][0].update(audit_worker=worker, audit_digest=worker["digest"])
    return report


def primed_report():
    report = process_report()
    report["config"]["prime"] = True
    for lane in report["lanes"]:
        lane["phases"][0].update(phase_start=49999, seed_prime_at=49999.5, seed_prime_ms=80,
                                 seed_prime_offsets={"0": 1, "1": 1})
    return report


@pytest.mark.parametrize("change", [
    dict(audit="bogus"), dict(audit="process"), dict(prime=1), dict(prime=True, restore=True),
])
def test_invalid_audit_or_prime(change):
    report = make_report()
    report["config"].update(change)
    with pytest.raises(ValueError, match="audit or startup"):
        step(report)


@pytest.mark.parametrize("change", [
    dict(pid=0), dict(pid=True), dict(pid=101), dict(pid=1), dict(exitcode=1), dict(exitcode=False),
    dict(rows=483), dict(rows=484.0), dict(digest="d" * 64), dict(cpu_s=-1), dict(cpu_s=float("nan")),
    dict(elapsed_ms=float("inf")), dict(elapsed_ms=0), dict(elapsed_ms=None), dict(elapsed_ms=12),
    dict(startup_ms=11), dict(startup_ms=-1),
])
def test_worker_proofs_required_for_each_lane(tmp_path, change):
    report = process_report()
    path = archive(tmp_path / "trial", report)
    report["lanes"][1]["phases"][0]["audit_worker"].update(change)
    result = step(report, path)
    assert result["status"] == "incomplete" and not result["latency_ok"] and not result["follows"]


def test_missing_or_mislabeled_auditor_and_disagreeing_digest(tmp_path):
    report = process_report()
    path = archive(tmp_path / "trial", report)
    report["config"]["audit"] = "thread"
    assert step(report, path)["status"] == "incomplete"
    report["config"]["audit"] = "process"
    stage = report["lanes"][0]["phases"][0]
    stage["audit_digest"] = "c" * 64
    assert step(report, path)["status"] == "incomplete"
    del stage["audit_digest"]
    assert step(report, path)["status"] == "following"
    del stage["audit_worker"]
    assert step(report, path)["status"] == "incomplete"


def test_independent_audit_and_startup_comparisons(tmp_path):
    legacy = archive(tmp_path / "legacy", make_report(model="pipe"))
    control = archive(tmp_path / "process", process_report())
    primed = primed_report()
    primed["lanes"][0]["result_sha256"] = "a" * 64
    trial = archive(tmp_path / "primed", primed, prime=True)
    combined = summarize([legacy, control, trial])
    assert combined["audit_compared_groups"] == combined["prime_compared_groups"] == 2
    conflict, = combined["conflicts"]
    assert conflict["dimension"] == "prime"
    first, second, last = [s["runs"][0] for s in combined["steps"]]
    assert first["audit_comparison"] == second["audit_comparison"] == "matched"
    assert second["prime_comparison"] == last["prime_comparison"] == "conflict"
    assert first["prime_comparison"] == last["audit_comparison"] == "unpaired"
    assert not summarize([legacy, trial])["conflicts"]


@pytest.mark.parametrize("change", [
    dict(seed_prime_at=50001), dict(seed_prime_at=49998), dict(seed_prime_ms=-1),
    dict(seed_prime_offsets={"0": 1}), dict(seed_prime_offsets={"0": 2, "1": 1}),
    dict(seed_prime_offsets={"0": True, "1": 1}), dict(phase_start=None),
])
def test_prime_needs_every_seed_read_before_the_first_quote(tmp_path, change):
    report = primed_report()
    path = archive(tmp_path / "trial", report)
    report["lanes"][1]["phases"][0].update(change)
    result = step(report, path)
    assert result["status"] == "incomplete" and result["runs"][1]["invalid"] == ["prime"]


def test_process_recovery_checks_both_digests_and_the_entire_prefix():
    report = process_report()
    report["config"].update(storage="stream", restore=True)
    report["lanes"].pop()
    lane, = report["lanes"]
    lane.update(verified=31, planned=31)
    last = lane["phases"][0]
    last["audit_worker"]["rows"] = 31
    worker = dict(last["audit_worker"], digest="a" * 64, rows=15, pid=111)
    last["segmented_audit_ms"] = 12
    lane["phases"].insert(0, dict(audit_digest=worker["digest"], audit_worker=worker, segmented_audit_ms=11))
    result = step(report)
    assert result["status"] == "excluded_recovery" and result["complete"]
    last["audit_worker"]["rows"] = 16
    assert not step(report)["complete"]
    last["audit_worker"]["rows"] = 31
    worker["digest"] = "b" * 64
    assert not step(report)["complete"]


@pytest.mark.parametrize("store", ["memory", "stream"])
def test_windows_count_by_send_and_receipt_and_retain_tail(tmp_path, store):
    report = make_report(lag=lambda i: 5)
    rows = report["lanes"][0]["samples"]
    for i, latency in ((1, 100), (78, 251), (79, 251), (80, 100), (81, 100), (483, 400)):
        rows[i].update(visible=rows[i]["sent"] + latency / 1000, input_to_visible_ms=latency)
    path = archive(tmp_path / "trial", report) if store == "stream" else None
    s = step(report, path)
    assert s["status"] == "following"
    assert s["slow_count"] == 6 and s["slow_fraction"] == 6 / 968
    assert s["first_10s_sent"] == 160 and s["first_10s_slow"] == 3 and s["first_10s_slow_fraction"] == 3 / 160
    assert s["max_ms"] == 400 and s["planned_to_visible_max_ms"] == 405
    assert len(s["windows_10s"]) == 6 and s["first_60s_visible_per_s"] == 16
    assert s["windows_10s"][0] == dict(start_s=0, sent=160, visible=158, slow=3, outstanding=2)
    assert s["windows_10s"][1] == dict(start_s=10, sent=160, visible=162, slow=2, outstanding=0)


def test_short_run_cannot_claim_a_full_minute():
    result = step(make_report(seconds=30))
    assert result["status"] == "incomplete" and result["first_60s_visible_per_s"] is None


def _isolated(*, incremental=True):
    report = process_report()
    report["config"].update(isolation="process", journal="worker", storage="stream")
    report["coordinator_pid"] = 300
    if incremental:
        report["config"]["incremental_audit"] = True
    for i, lane in enumerate(report["lanes"]):
        lane["lane_worker"] = dict(pid=201 + i, exitcode=0, port=8100 + i, cpu_s=.5, peak_rss_kib=1000)
        if incremental:
            phase, = lane["phases"]
            lane["seal_to_final_ms"] = 6000
            phase["audit_worker"]["pages"] = 5
            phase.update(phase_start=49999, send_epoch=50000, seal_start=50064, restored_rows=0, http_audit_ms=180,
                         scalar_audit_ms=68000, incremental=dict(
                             rows=484, pages=5, replayed=0, digest=lane["final_sha256"], checked_at_seal=484,
                             peak_pending=200, started_at=49998, finished_at=50062, drain_ms=0,
                             recheck_ms=300, online_http_ms=500))
    return report


def _trace(root, lane, phase, epoch):
    lane["contract"] = "d" * 64
    phase["epoch"] = epoch
    info = phase["incremental"]
    info["progress_file"] = f"{lane['run']}.{epoch}.audit.jsonl"
    rows = info["rows"]
    with (root / info["progress_file"]).open("x") as file:
        for after in range(0, rows, 100):
            count = min(rows, after + 100)
            row = dict(run=lane["run"], contract=lane["contract"], epoch=epoch,
                       rows=count, visible=min(rows, after + info["peak_pending"]),
                       pid=phase["audit_worker"]["pid"], checked_at=info["finished_at"],
                       digest=info["digest"] if count == rows else f"{after:064x}")
            file.write(json.dumps(row) + "\n")


def _archived(root, report):
    path = archive(root, report)
    for lane in report["lanes"]:
        _trace(root, lane, lane["phases"][0], 1)
    path.write_text(json.dumps(report))
    return path


def test_pacing_requires_incremental_mode_and_consistent_phase_metadata(tmp_path):
    report = _isolated()
    report["config"]["audit_stride"] = 3
    with pytest.raises(ValueError, match="pacing"):
        step(report)
    for lane in report["lanes"]:
        lane["phases"][0]["incremental"]["stride"] = 3
    trial = _archived(tmp_path / "paced", report)
    old = _archived(tmp_path / "unpaced", _isolated())
    result = summarize([old, trial])
    assert result["incremental_audit_compared_groups"] == 2 and not result["conflicts"]
    report = _isolated(incremental=False)
    report["config"]["audit_stride"] = 3
    with pytest.raises(ValueError, match="pacing"):
        step(report)


def test_final_rate_uses_first_input_and_last_final_across_lanes(tmp_path):
    report = _isolated()
    slow = report["lanes"][1]
    slow.update(seal_to_final_ms=11000, final_from_first_ms=75000)
    path = _archived(tmp_path / "trial", report)
    window = step(report, path)["final_window"]
    assert window == dict(first_send_to_last_final_s=75, verified_inputs_per_s=968 / 75,
                          max_seal_to_final_ms=11000)
    slow["seal_to_final_ms"] = 10999
    broken = step(report, path)
    assert broken["status"] == "incomplete" and broken["final_window"] is None
    assert "final_clock" in broken["runs"][1]["invalid"]
    # Even matching clocks cannot certify a FINAL before the full recheck.
    slow.update(seal_to_final_ms=1000, final_from_first_ms=65000)
    assert step(report, path)["status"] == "incomplete"


def test_incremental_comparison_requires_matching_mode_and_proof(tmp_path):
    legacy = archive(tmp_path / "legacy", _isolated(incremental=False))
    trial = _isolated()
    trial["lanes"][0]["result_sha256"] = "e" * 64
    path = _archived(tmp_path / "trial", trial)
    result = summarize([legacy, path])
    assert result["incremental_audit_compared_groups"] == 2
    assert result["audit_compared_groups"] == 0
    conflict, = result["conflicts"]
    assert conflict["dimension"] == "incremental_audit"
    for row in result["steps"]:
        assert row["status"] == "following"
        assert row["runs"][1]["incremental_audit_comparison"] == "matched"
    trace = path.parent / trial["lanes"][0]["phases"][0]["incremental"]["progress_file"]
    trace.write_bytes(trace.read_bytes()[:-1])
    assert step(trial, path)["status"] == "incomplete"
    trace.unlink()
    assert step(trial, path)["status"] == "incomplete"
    _trace(path.parent, trial["lanes"][0], trial["lanes"][0]["phases"][0], 1)
    trial["config"].pop("incremental_audit")
    assert step(trial, path)["status"] == "incomplete"
    trial["config"]["incremental_audit"] = True
    del trial["lanes"][0]["phases"][0]["incremental"]
    assert step(trial, path)["status"] == "incomplete"


@pytest.mark.parametrize("settings", [
    dict(incremental_audit=1), dict(incremental_audit=None), dict(isolation="shared"),
    dict(audit="thread"), dict(storage="memory"),
])
def test_incremental_only_for_isolated_process_auditors(settings):
    report = _isolated()
    report["config"].update(settings)
    with pytest.raises(ValueError):
        step(report)


@pytest.mark.parametrize("change", [
    dict(rows=483), dict(pages=4), dict(pages=5.0), dict(replayed=False), dict(replayed=1),
    dict(digest="0" * 64), dict(checked_at_seal=483), dict(checked_at_seal=500), dict(peak_pending=-1),
    dict(checked_at_seal=200), dict(peak_pending=99), dict(recheck_ms=100),
    dict(peak_pending=485), dict(started_at=49999.5), dict(started_at=float("nan")),
    dict(finished_at=49999), dict(finished_at=50066), dict(drain_ms=-1), dict(drain_ms=68000),
    dict(recheck_ms=0), dict(recheck_ms=5000), dict(online_http_ms=float("inf")), dict(online_http_ms=65000),
])
def test_incremental_checks_full_page_proofs_and_clocks(tmp_path, change):
    report = _isolated()
    path = _archived(tmp_path / "trial", report)
    report["lanes"][0]["phases"][0]["incremental"].update(change)
    result = step(report, path)
    assert result["status"] == "incomplete" and not result["latency_ok"] and not result["follows"]


def test_incremental_recovery_replays_prior_rows_in_fresh_worker(tmp_path):
    report = _isolated()
    report["config"].update(runs=1, restore=True)
    report["lanes"].pop()
    lane, = report["lanes"]
    lane.update(verified=31, planned=31)
    final, = lane["phases"]
    final.update(segmented_audit_ms=69000, restored_rows=15)
    final["audit_worker"].update(rows=31, pages=1)
    final["incremental"].update(rows=31, pages=1, replayed=15, checked_at_seal=0, peak_pending=31,
                                finished_at=50065, drain_ms=500)
    first = dict(phase_start=49980, send_epoch=49981, restored_rows=0, segmented_audit_ms=5000, http_audit_ms=180,
                 model_worker=dict(final["model_worker"], pid=55), audit_digest="e" * 64,
                 audit_worker=dict(final["audit_worker"], pid=66, rows=15, digest="e" * 64),
                 incremental=dict(final["incremental"], rows=15, digest="e" * 64, peak_pending=15,
                                  started_at=49979, finished_at=49982, replayed=0, checked_at_seal=15))
    lane["phases"].insert(0, first)
    _trace(tmp_path, lane, first, 1)
    _trace(tmp_path, lane, final, 2)
    path = tmp_path / "report.json"
    assert not step(report)["complete"]
    assert step(report, path)["complete"]
    final["incremental"]["replayed"] = 0
    assert not step(report, path)["complete"]
    final["incremental"]["replayed"] = 15
    first["audit_worker"]["pages"] = 2
    assert not step(report, path)["complete"]
    first["audit_worker"]["pages"] = 1
    first["seal_start"] = 49982
    assert not step(report, path)["complete"]
