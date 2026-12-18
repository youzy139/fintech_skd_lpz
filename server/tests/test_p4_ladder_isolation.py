from __future__ import annotations

import pytest

from benchmarks.p4_ladder import step, summarize
from test_p4_ladder_audit import process_report
from test_p4_stream_ladder import archive


def lane_report(*, model="pipe", shared=False):
    report = process_report()
    report["config"].update(journal="worker", model=model)
    for i, lane in enumerate(report["lanes"]):
        lane["phases"][0]["model_worker"]["mode"] = model
        if not shared:
            lane["lane_worker"] = dict(pid=201 + i, exitcode=0, port=8100 + i, cpu_s=.5, peak_rss_kib=1000)
    if not shared:
        report["config"]["isolation"] = "process"
        report["coordinator_pid"] = 300
    return report


def test_pipeline_pairs_require_consistent_peak_and_common_send_clock(tmp_path):
    def make(name, depth, peak, epoch=50000):
        report = lane_report()
        for i, lane in enumerate(report["lanes"]):
            lane["phases"][0].update(send_epoch=epoch if i else 50000, peak_inflight_groups=peak)
        return archive(tmp_path / name, report, stagger=True, kafka_batch=2, kafka_inflight=depth)

    result = summarize([make("control", 1, 1), make("test", 2, 2),
                        make("over", 2, 3), make("early", 2, 1, 49999)])
    assert [row["status"] for row in result["steps"]] == ["following"] * 2 + ["incomplete"] * 2
    assert result["kafka_inflight_compared_groups"] == 2 and not result["conflicts"]
    with pytest.raises(ValueError, match="pipeline"):
        summarize([make("malformed", True, 1)])


@pytest.mark.parametrize("model", ["pipe", "shm"])
def test_isolation_pairing_keeps_old_shared_reports_and_flags_mismatch(tmp_path, model):
    shared = archive(tmp_path / "legacy", lane_report(model=model, shared=True))
    isolated = lane_report(model=model)
    isolated["lanes"][0]["lane_worker"]["cpu_s"] = 0
    isolated["lanes"][1]["result_sha256"] = "b" * 64
    trial = archive(tmp_path / "trial", isolated)
    result = summarize([shared, trial])
    control, candidate = result["steps"]
    assert (control["isolation"], candidate["isolation"]) == ("shared", "process")
    assert control["status"] == candidate["status"] == "following"
    assert result["isolation_compared_groups"] == 2
    assert control["runs"][0]["isolation_comparison"] == candidate["runs"][0]["isolation_comparison"] == "matched"
    assert control["runs"][1]["isolation_comparison"] == candidate["runs"][1]["isolation_comparison"] == "conflict"
    conflict, = result["conflicts"]
    assert conflict["dimension"] == "isolation"
    assert {member["mode"] for member in conflict["members"]} == {"shared", "process"}


def test_unequal_load_or_failed_exit_never_credit_a_pair(tmp_path):
    shared = archive(tmp_path / "control", lane_report(shared=True), isolation="shared")
    failed = lane_report()
    failed["lanes"][1]["lane_worker"]["exitcode"] = 2
    trial = archive(tmp_path / "trial", failed)
    other = archive(tmp_path / "other", lane_report(), stagger=True)
    result = summarize([shared, trial, other])
    assert [s["status"] for s in result["steps"]] == ["following", "incomplete", "following"]
    assert result["isolation_compared_groups"] == 0 and not result["conflicts"]


@pytest.mark.parametrize("change", [
    dict(isolation="unknown"), dict(isolation=True), dict(journal="inline"), dict(model="thread"),
    dict(audit="thread"), dict(storage="memory"),
])
def test_process_requires_all_policies_even_in_recovery(change):
    report = lane_report()
    report["config"]["storage"] = "stream"
    report["config"].update(change)
    for restore in (False, True):
        report["config"]["restore"] = restore
        with pytest.raises(ValueError, match="isolation"):
            step(report)


@pytest.mark.parametrize("change", [
    dict(pid=True), dict(pid=0), dict(pid=201), dict(pid=300), dict(pid=1), dict(pid=101),
    dict(port=8100), dict(port=8101.0), dict(exitcode=False), dict(exitcode=1), dict(exitcode=None),
    dict(cpu_s=-1), dict(cpu_s=None), dict(cpu_s=True), dict(cpu_s=float("inf")), dict(cpu_s=float("nan")),
    dict(peak_rss_kib=False), dict(peak_rss_kib=0), dict(peak_rss_kib=1.0),
])
def test_each_lane_requires_its_own_pid_port_resources_and_exit(tmp_path, change):
    report = lane_report()
    path = archive(tmp_path / "trial", report)
    report["lanes"][1]["lane_worker"].update(change)
    result = step(report, path)
    assert result["status"] == "incomplete" and not result["follows"] and not result["latency_ok"]
    assert result["first_60s_visible_per_s"] is None


def test_role_collision_missing_or_mislabeled_proof(tmp_path):
    report = lane_report()
    path = archive(tmp_path / "trial", report)
    for pid in (0, False, 2, 101, 202, 300.0):
        report["coordinator_pid"] = pid
        assert step(report, path)["status"] == "incomplete"
    del report["coordinator_pid"]
    assert step(report, path)["status"] == "incomplete"
    report["config"]["isolation"] = "shared"
    assert step(report, path)["status"] == "incomplete"
    report["config"]["isolation"] = "process"
    report["coordinator_pid"] = 300
    del report["lanes"][0]["lane_worker"]
    assert step(report, path)["status"] == "incomplete"


def test_one_recovery_process_two_fresh_pairs_of_workers():
    report = lane_report()
    report["config"].update(storage="stream", runs=1, restore=True)
    report["lanes"].pop()
    lane, = report["lanes"]
    lane.update(planned=31, verified=31)
    last, = lane["phases"]
    last["segmented_audit_ms"] = 12
    last["audit_worker"]["rows"] = 31
    last["model_worker"]["batches"] = 2
    first = dict(audit_digest="d" * 64, segmented_audit_ms=12,
                 model_worker=dict(last["model_worker"], pid=55),
                 audit_worker=dict(last["audit_worker"], pid=66, rows=15, digest="d" * 64))
    lane["phases"].insert(0, first)
    result = step(report)
    assert result["status"] == "excluded_recovery" and result["complete"]
    for pid in (300, 55, 66, 101, 1):
        lane["lane_worker"]["pid"] = pid
        assert not step(report)["complete"]
    lane["lane_worker"]["pid"] = 201
    first["model_worker"]["pid"] = last["model_worker"]["pid"]
    assert not step(report)["complete"]
    first["model_worker"]["pid"] = 55
    lane["lane_worker"]["exitcode"] = -9
    assert not step(report)["complete"]
