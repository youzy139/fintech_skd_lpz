from hashlib import sha256
import json

import pytest

from benchmarks.p4_receipt_review import review, summarize


def workload(mode="pipeline", *, restore=False, ready=True, run=1):
    # The second FULL starts before notification in pipeline mode. It cannot
    # cross the commit gate until all preceding receipts have been verified.
    config = dict(runs=1, restore=restore, merge_rows=16, limit=16, merge_ms=0,
                  direct_delivery=True, kafka_inflight=1, burst=8, interval_ms=16, stream_proof="wal")
    lane = dict(run=f"{run:032x}", planned=4, phases=[])
    rows = []
    for i in range(2):
        epoch = i + 1 if restore else 1
        origin = 100. + (epoch - 1) * 20
        if not i or restore:
            groups = 1 if restore else 2
            worker = dict(receipt_mode=mode, exitcode=0, restored_rows=i * 2, epoch=epoch,
                          rows=2 if restore and not i else 4, groups=groups, receipt_groups=groups)
            lane["phases"].append(dict(epoch=epoch, send_epoch=origin, offset_ms=0.,
                                       decision_worker=worker, commits=groups))
        first = 1 + 2 * i
        lag = 12000. if i and not ready else 0.
        sent = origin + lag / 1000
        start = sent + ((.031 if mode == "pipeline" else .034) if i and not restore and ready else .025)
        durable = start + .005
        profile = dict(mode=mode, first=first, rows=2, epoch=epoch, txid=f"{run * 10 + i:064x}",
                       taken=start, started=start + .0001, begin_requested=start + .0002,
                       begin_returned=start + .0003, gate_start=start + .003,
                       gate_end=start + .0031, commit_requested=start + .0032, commit_returned=durable,
                       fixed=durable + .0001, reply=durable + .0002, enqueued=durable + .0003,
                       read_start=durable + .002, read_end=durable + .0022, validated=durable + .0025,
                       cached=durable + .0026, notified=durable + .003,
                       resumed=durable + (.0005 if mode == "pipeline" else .0035))
        for seq in (first, first + 1):
            row = dict(seq=seq, sent=sent, schedule_lag_ms=lag, source_take_ms=6., source_verify_ms=2.,
                       source_fetch_ms=1., source_put_ms=1., source_ms=9., ingress_ms=2., ack_ms=5.,
                       queue_ms=2., model_ms=4., response_ms=.5, preview_ms=16., checked=sent + .02,
                       join_ms=(start - sent) * 1000 - 15., verified_wait_ms=(start - sent) * 1000 - 20.,
                       journal_queue_ms=.1, journal_ms=4.9, commit_rows=2, durable=durable,
                       durable_ms=(durable - sent) * 1000, visible=durable + .004, committed_at=durable + .005,
                       committed_ms=(durable - sent) * 1000 + 5., journal_resume_ms=(profile["resumed"] - durable) * 1000)
            if seq == first:
                row["receipt_transaction"] = profile
            rows.append(row)
    return config, lane, rows


@pytest.mark.parametrize("mode", ["serial", "pipeline"])
def test_single_credit_overlap_and_gaps(mode):
    config, lane, rows = workload(mode)
    config["runs"] = 2
    result = summarize([(lane, rows), workload(mode, run=2)[1:]], config)
    json.dumps(result, allow_nan=False)
    assert result["mode"] == mode and result["rows"] == 8 and result["groups"] == 4
    assert result["mean_batch"] == 2 and result["groups_per_s"] == pytest.approx(4 / (.036 if mode == "pipeline" else .039))
    all_rows = result["windows"]["all"]
    assert all_rows["peak_pending_per_lane"] == 1 and all_rows["peak_pending_all_lanes"] == 2
    assert all_rows["overlap_fraction"] == all_rows["read_overlap_fraction"] == int(mode == "pipeline")
    assert all_rows["ready_pairs"] == all_rows["pairs"] == 2
    times = all_rows["transaction_ms"]
    assert times["ready_pairs_commit_to_begin"]["mean"] == pytest.approx(1.2 if mode == "pipeline" else 4.2)
    assert times["commit_to_notify"]["p95"] == pytest.approx(3.)
    assert all_rows["ms"]["delivery"]["mean"] == pytest.approx(5.)
    assert all_rows["ms"]["fast_copy_gap"]["p95"] == pytest.approx(.5)
    assert sum(all_rows["verified_wait_fraction"].values()) == pytest.approx(1.)
    assert all_rows["verified_wait_fraction"]["prior_resume"] == pytest.approx(
        .5 / 16 if mode == "pipeline" else 3.5 / 19)
    assert all_rows["ms"]["committed"]["p95"] == all_rows["worst_lane_p95_ms"]
    assert result["windows"]["after_10s"]["worst_lane_p95_ms"] is None


def test_distinguish_scheduled_cold_from_actual_send_and_idle_pairs():
    config, lane, rows = workload(ready=False)
    windows = summarize([(lane, rows)], config)["windows"]
    assert windows["all"]["ready_pairs"] == 0 and windows["all"]["late_sends"] == 2
    assert windows["all"]["transaction_ms"]["ready_pairs_commit_to_begin"] is None
    assert windows["planned_first_3s"]["ms"]["committed"]["rows"] == 4
    for key in ("first_3s", "first_10s", "after_10s"):
        assert windows[key]["ms"]["committed"]["rows"] == 2
    assert windows["after_10s"]["ms"]["planned"]["mean"] == pytest.approx(12035.)


def test_recovery_never_crosses_a_lease_or_reports_capacity():
    config, lane, rows = workload(restore=True)
    result = summarize([(lane, rows)], config)
    assert result["restore"] and result["groups_per_s"] is None
    assert result["windows"]["all"]["pairs"] == 0
    assert result["windows"]["all"]["transaction_ms"]["commit_to_begin"] is None
    lane["phases"][1]["decision_worker"]["receipt_groups"] = 0
    with pytest.raises(ValueError):
        summarize([(lane, rows)], config)


@pytest.mark.parametrize("k,v", [("first", 2), ("epoch", 2), ("rows", True), ("txid", "0" * 64),
                                  ("fixed", float("inf")), ("mode", "serial"), ("enqueued", -1.),
                                  ("validated", 0.), ("resumed", 100.05), ("notified", 100.035)])
def test_fail_closed_on_inconsistent_or_overlapping_receipts(k, v):
    config, lane, rows = workload()
    if k == "txid":
        v = rows[2]["receipt_transaction"]["txid"]
    rows[0]["receipt_transaction"][k] = v
    with pytest.raises(ValueError):
        summarize([(lane, rows)], config)


@pytest.mark.parametrize("k,v", [("commit_rows", 1), ("seq", 3), ("journal_resume_ms", 0),
                                  ("journal_ms", 5.), ("committed_at", 100.031), ("visible", 100.031),
                                  ("verified_wait_ms", -1.), ("receipt_transaction", {})])
def test_check_all_group_members(k, v):
    config, lane, rows = workload()
    rows[1][k] = v
    with pytest.raises(ValueError):
        summarize([(lane, rows)], config)


@pytest.mark.parametrize("restore", [True, False])
def test_sibling_hash_and_near_p95(tmp_path, restore):
    config, lane, rows = workload(restore=restore)
    source = tmp_path / (lane["run"] + ".samples.jsonl")
    source.write_text("".join(json.dumps(row) + "\n" for row in rows))
    lane["sample_archive"] = dict(file=source.name, sent=4, visible=4, rows=4,
                                  sha256=sha256(source.read_bytes()).hexdigest())
    path = tmp_path / "report.json"
    path.write_text(json.dumps(dict(config=config, lanes=[lane], complete=True)))
    capacity = dict(status="excluded_recovery" if restore else "following", recovery_complete=True,
                    business_committed=dict(p95_ms=41.), report_sha256=sha256(path.read_bytes()).hexdigest())
    result = review(path, capacity=capacity)
    if restore:
        assert result["near_p95"] is None
    else:
        near = result["near_p95"]
        assert near["sample"]["seq"] == 3
        assert sum(near["spans_ms"].values()) == pytest.approx(41.)
    with source.open("ab") as stream:
        stream.write(b"\n")
    with pytest.raises(ValueError, match="digest"):
        review(path, capacity=capacity)
