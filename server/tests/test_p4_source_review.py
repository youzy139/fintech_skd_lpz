from hashlib import sha256
import json

import pytest

from benchmarks import p4_source_review as review


RUN = "a" * 32
EPOCH = 1_800_000_000_000_000_000


def _ns(ms):
    return EPOCH + ms * 1_000_000


def _csv(path, kind, events):
    lines = [review.HEADERS[kind]]
    lines.extend(RUN + "," + ",".join(map(str, event)) for event in events)
    path.write_text("\n".join(lines) + "\n", encoding="ascii")


def _fixture(root, *, bad=None):
    traces = root / "traces"
    tm1, tm2 = traces / "tm1", traces / "tm2"
    tm1.mkdir(parents=True)
    tm2.mkdir()
    (tm1 / f"source-{'b' * 32}-ignored.csv").write_text("unrelated run", encoding="ascii")
    report = root / "report.json"
    samples = root / f"{RUN}.samples.jsonl"
    positions = [[(0, 0, 0, _ns(-30), _ns(-29), _ns(-28), _ns(-27)),
                  (0, 2, 0, _ns(-30), _ns(-29), _ns(-26), _ns(-25))],
                 [(1, 1, 0, _ns(-30), _ns(-29), _ns(-28), _ns(-27))]]
    quotes, rows = [], []
    for seq in range(1, 8):
        part, offset = (seq - 1) % 2, (seq + 1) // 2
        sent = (seq - 1) * 500
        # ACK callback runs after poll. For seq 2, collect reaches the operator
        # before emitRecord returns and the earlier seq 1 is still in flight.
        positions[part].append((part, part, offset, _ns(sent + 8), _ns(sent + 9),
                                _ns(sent + 9), _ns(sent + 12)))
        entered = 520 if seq == 1 else sent + 10
        ordered = 524 if seq == 2 else entered + 2
        quotes.append((seq, part, offset, _ns(entered), 1 if seq == 2 else seq, _ns(ordered), _ns(ordered + 1)))
        latency = {1: 620, 2: 100}.get(seq, 80)
        row = dict(seq=seq, partition=part, offset=offset, sent=77.1 + sent / 1000,
                   sent_wall_ns=_ns(sent), ingress_wall_ns=_ns(sent + 2), producer_wall_ns=_ns(sent + 4),
                   enqueued_wall_ns=_ns(sent + 5), ack_wall_ns=_ns(sent + 18), ack_ms=20,
                   source_take_ms=22, source_verify_ms=4, source_fetch_ms=1, source_put_ms=1,
                   source_ms=28, queue_ms=4, model_ms=6, response_ms=1, join_ms=latency - 50, verified_wait_ms=2,
                   journal_queue_ms=2, journal_ms=3, durable_ms=latency - 7, committed_ms=latency,
                   planned_to_committed_ms=latency, schedule_lag_ms=0, preview_ms=ordered + 4 - sent)
        if seq == 2 and bad:
            bad(row)
        if seq == 7:
            for key in review.WALL:
                del row[key]  # exactly 3 s belongs to the next window
        rows.append(json.dumps(row))
    samples.write_text("\n".join(rows) + "\n", encoding="utf-8")
    positions[0].append((0, 2, 1, _ns(3200), _ns(3201), _ns(3202), _ns(3203)))
    for i, tm in enumerate((tm1, tm2)):
        positions[i].append((i, i, 5 - i, _ns(3200), _ns(3201), _ns(3204), _ns(3205)))
        _csv(tm / f"source-{RUN}-{i}.csv", "source", positions[i])
    _csv(tm1 / f"operator-{RUN}-0.csv", "operator", quotes)
    archive = dict(file=samples.name, rows=7, sent=7, visible=7, sha256=sha256(samples.read_bytes()).hexdigest())
    phase = dict(send_epoch=77.1, offset_ms=0, input_target={0: 6, 1: 5, 2: 2})
    lane = dict(run=RUN, phases=[phase], planned=7, sample_archive=archive)
    report.write_text(json.dumps(dict(complete=True, config=dict(burst=1, interval_ms=500, source_commit="wake"),
                                      lanes=[lane])), encoding="utf-8")
    check = dict(status="overloaded", report_sha256=sha256(report.read_bytes()).hexdigest(),
                 business_committed=dict(slow=2))
    return report, traces, check


def test_cold_review_preserves_signs_boundaries_and_missing_predecessor(tmp_path, capsys, monkeypatch):
    report, traces, check = _fixture(tmp_path)
    monkeypatch.setattr(review.p4_capacity, "analyze", lambda path: check if path == report else None)
    review.main([str(report), str(traces)])
    result = json.loads(capsys.readouterr().out)
    assert result["status"] == "overloaded" and result["p4_closed"] is False
    assert result["all"]["rows"] == 6 and result["slow"]["rows"] == 2
    assert result["all"]["negative"]["ack_poll_signed"] == 6
    assert result["all"]["p95_ms"]["ack_poll_signed"] == -10
    assert result["all"]["negative"]["reader_end_operator_signed"] == 5
    assert [r["rows"] for r in result["buckets"]] == [1] * 6
    second = result["buckets"][1]
    assert second["p95_ms"]["gap_wait"] == 10 and second["p95_ms"]["order_drain"] == 4
    assert second["gap_blocking_partitions"] == {"0": 1}
    assert sum(second["p95_ms"][k] for k in review.BRANCH) == second["p95_ms"]["sent_t1"]
    assert result["worst"]["lane_partitions"]["gap_wait"]["partition"] == 1
    assert result["lane_partitions"][2]["rows"] == 0
    assert result["lanes"][0]["seed_reader_end_from_epoch_ms"]["2"] == -25
    assert sum(result["slow"]["longest_flow"].values()) == 2
    assert result["slow"]["longest_source"] == {"reader_operator": 1, "gap_wait": 1}
    assert result["lanes"][0]["wall_map_spread_ms"] == 0
    wait = result["slow"]["waiting_for_t1"]
    assert wait["rows"] == 1 and wait["total_ms"] == 484
    assert sum(wait["stages_ms"].values()) == wait["total_ms"]
    assert wait["stages_ms"]["reader_operator"] == 481


@pytest.mark.parametrize("bad", [
    lambda row: row.pop("sent_wall_ns"),
    lambda row: row.update(ack_wall_ns=_ns(501)),
    lambda row: row.update(ack_wall_ns=_ns(550)),
    lambda row: row.update(schedule_lag_ms=3),
    lambda row: row.update(preview_ms=2),
    lambda row: row.update(offset=7),
])
def test_rejects_missing_or_contradictory_driver_evidence(tmp_path, bad):
    report, traces, check = _fixture(tmp_path, bad=bad)
    with pytest.raises(ValueError):
        review.analyze(report, traces, capacity=check)


@pytest.mark.parametrize("fault", ["truncated", "duplicate", "reader", "stale", "epoch", "sample"])
def test_rejects_mismatched_files_and_bad_operator_order(tmp_path, fault):
    report, traces, check = _fixture(tmp_path)
    path = traces / "tm1" / f"operator-{RUN}-0.csv"
    lines = path.read_text(encoding="ascii").splitlines()
    if fault == "truncated":
        path.write_text("\n".join(lines[:-1]), encoding="ascii")
    elif fault == "duplicate":
        (traces / "tm2" / path.name).write_bytes(path.read_bytes())
    elif fault == "reader":
        _csv(traces / "tm1" / f"source-{RUN}-0.csv", "source", [(0, 0, 1, 1, 2, 3, 4)])
    elif fault == "stale":
        check["report_sha256"] = "0" * 64
    elif fault == "epoch":
        lines[2] = lines[2].replace(",1," + str(_ns(524)), ",2," + str(_ns(524)))
        path.write_text("\n".join(lines), encoding="ascii")
    else:
        with (tmp_path / f"{RUN}.samples.jsonl").open("ab") as stream:
            stream.write(b"\n")
    with pytest.raises(ValueError):
        review.analyze(report, traces, capacity=check)


def test_clock_reversal_outside_planned_window_is_reported(tmp_path):
    report, traces, check = _fixture(tmp_path)
    source = traces / "tm1" / f"source-{RUN}-0.csv"
    lines = source.read_text("ascii").splitlines()
    # A UTC step on a control record after the cohort must remain visible.
    lines[-1] = lines[-1].replace(str(_ns(3204)), str(_ns(3206)))
    source.write_text("\n".join(lines) + "\n", encoding="ascii")
    result = review.analyze(report, traces, capacity=check)
    assert result["lanes"][0]["outside_window_clock_errors"] == [(0, 5)]
    lines[3] = lines[3].replace(str(_ns(8)), str(_ns(10)))
    source.write_text("\n".join(lines) + "\n", encoding="ascii")
    with pytest.raises(ValueError, match="timestamp"):
        review.analyze(report, traces, capacity=check)


def test_overlap_is_bounded_by_receive_time(tmp_path):
    report, traces, _ = _fixture(tmp_path)
    samples = report.parent / f"{RUN}.samples.jsonl"
    row = json.loads(samples.read_text().splitlines()[0])
    pos, features, _, _ = review._load(traces, RUN, json.loads(report.read_text())["lanes"][0]["phases"][0], 7)
    clocks = pos[0, 1], features[1]
    assert review._durations(row, *clocks, row["sent"] + 2).blocked_ms == 2
    assert review._durations(row, *clocks, row["sent"] + .001).blocked_ms == pytest.approx(1.)
    assert review._durations(row, *clocks, row["sent"] - 1).blocked_ms == 0
