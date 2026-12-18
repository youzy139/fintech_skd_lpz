from __future__ import annotations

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
