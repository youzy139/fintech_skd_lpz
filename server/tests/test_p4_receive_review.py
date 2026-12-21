from hashlib import sha256
import json

import pytest

from benchmarks.p4_receive_review import checked_batches, review


def group(batch=0, sent=100., lag=0.):
    return [dict(seq=batch * 8 + i + 1, sent=sent, partition=i % 2, frame_bytes=258,
                 ingress_ms=1., batch_ready_ms=1.1, batch_taken_ms=1.3,
                 produce_ms=1.5 + i / 100, produce_queued_ms=1.505 + i / 100,
                 receipt_ms=5. if i == 1 else 4., last_receipt_ms=5.,
                 ack_ms=5.5, ack_dispatched_ms=6., prior_ack_overlap_ms=0.,
                 source_take_ms=6.5, source_verify_ms=1., source_fetch_ms=.5,
                 source_ms=8., source_put_ms=.5, queue_ms=2., model_ms=3., response_ms=.25, preview_ms=13.75,
                 join_ms=1.5, verified_wait_ms=.5, journal_queue_ms=.5, journal_ms=1.,
                 durable=sent + .016, durable_ms=16., published_at=sent + .017,
                 ws_begin_at=sent + .018, committed_at=sent + .020, committed_ms=20.,
                 planned_to_committed_ms=20. + lag, ordered_commit_ms=21.,
                 schedule_lag_ms=lag, admission_ms=0.) for i in range(8)]


def test_only_b_may_receive_before_prior_ack_neither_may_produce():
    rows = group() + group(1, 100.005)
    for row in rows[8:]:
        row.update(ingress_ms=.1, prior_ack_overlap_ms=.1, batch_ready_ms=.2)
    assert all(x is y for x, y in zip(checked_batches(iter(rows), True), rows, strict=True))
    with pytest.raises(ValueError):
        list(checked_batches(rows, False))
    for row in rows[8:]:
        row["batch_taken_ms"] = .9
    with pytest.raises(ValueError):
        list(checked_batches(rows, True))


@pytest.mark.parametrize("key,value", [("receipt_ms", 4.), ("produce_ms", 1.4), ("published_at", 100.019),
                                        ("ws_begin_at", 100.08), ("ack_dispatched_ms", 5.8),
                                        ("frame_bytes", True), ("last_receipt_ms", float("nan")),
                                        ("prior_ack_overlap_ms", .1), ("seq", 1), ("model_ready_ms", 2.)])
def test_reject_bad_group_clocks_and_incomplete_batches(key, value):
    rows = group()
    with pytest.raises(ValueError, match="partial"):
        list(checked_batches(rows[:-1], True))
    rows[1][key] = value
    with pytest.raises(ValueError):
        list(checked_batches(rows, False))


def test_sibling_files_windows_partition_prevalence_and_nearest_record(tmp_path):
    config = dict(receive_buffer=False, runs=8, interval_ms=16, burst=8,
                  kafka_batch=8, kafka_inflight=1, stagger=True, business_commit=True)
    lanes = []
    n = 189 * 8
    for i in range(8):
        run = f"{i:032x}"
        file = tmp_path / f"{run}.samples.jsonl"
        with file.open("wb") as out:
            for batch in range(189):
                lag = 7200. if batch == 188 else 0.
                for row in group(batch, 100. + (batch * 16 + i * 2 + lag) / 1000, lag):
                    out.write((json.dumps(row) + "\n").encode())
        archive = dict(file=file.name, sent=n, visible=n, rows=n, sha256=sha256(file.read_bytes()).hexdigest())
        phase = dict(receive_buffer=False, offset_ms=i * 2, send_epoch=100.)
        lanes.append(dict(run=run, planned=n, phases=[phase], sample_archive=archive))
    path = tmp_path / "report.json"
    path.write_text(json.dumps(dict(config=config, lanes=lanes, verified=n * 8)))
    capacity = dict(status="following", report_sha256=sha256(path.read_bytes()).hexdigest(),
                    business_committed=dict(p95_ms=20.))
    result = review(path, capacity=capacity)
    json.dumps(result, allow_nan=False)
    all_rows = result["windows"]["all"]
    assert all_rows["batch_ms"]["ack_to_take_unready"]["rows"] == 8 * 188
    assert all_rows["batch_ms"]["last_partition_extra"]["mean"] == pytest.approx(1.)
    assert all_rows["ms"]["fast_copy_gap"]["mean"] == pytest.approx(.5)
    assert all_rows["ms"]["after_both"]["mean"] == pytest.approx(.25)
    assert all_rows["partition_batches"][1]["last_given_present"] == 1.
    assert all_rows["partition_batches"][1]["unique_tail_ms"]["p95"] == pytest.approx(1.)
    assert all_rows["partition_batches"][1]["call_to_receipt_ms"]["p95"] == pytest.approx(3.49)
    assert all_rows["partition_batches"][0]["last_given_present"] == 0.
    assert all_rows["partition_batches"][2]["last_given_present"] is None
    assert result["windows"]["planned_first_3s"]["ms"]["committed"]["rows"] == 12000
    assert result["windows"]["after_10s"]["ms"]["committed"]["rows"] == 64
    assert result["near_p95"]["last_partitions"] == [1]
    assert sum(result["near_p95"]["spans_ms"].values()) == pytest.approx(20.)
    with (tmp_path / lanes[0]["sample_archive"]["file"]).open("ab") as out:
        out.write(b"\n")
    with pytest.raises(ValueError, match="digest"):
        review(path, capacity=capacity)
