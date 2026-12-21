"""Audit the 8 x 500/s single-flight receive experiment from sibling JSONL evidence.

Run python -m benchmarks.p4_receive_review /path/to/report.json.
All clocks are in milliseconds from actual send except absolute *_at seconds.
"""
from __future__ import annotations

import argparse
from hashlib import sha256
from itertools import islice, pairwise
import json
from math import isfinite
from pathlib import Path
from tempfile import TemporaryFile

import numpy as np


_CLOCKS = ("ingress_ms", "batch_ready_ms", "batch_taken_ms", "produce_ms", "produce_queued_ms",
           "receipt_ms", "last_receipt_ms", "ack_ms", "ack_dispatched_ms")
_COMMON = ("batch_ready_ms", "batch_taken_ms", "last_receipt_ms", "ack_ms", "ack_dispatched_ms")
_EPS = 1e-5  # ms, for reconstructing absolute stamps from elapsed time


def _at(row, key):
    return row["sent"] + row[key] / 1000


def _groups(rows, buffered):
    if type(buffered) is not bool:
        raise ValueError("invalid receive mode")
    rows = iter(rows)
    seq = 0
    prior_ack = dispatch = min_ingress = ingress = enqueued = 0.
    while group := tuple(islice(rows, 8)):
        if len(group) != 8:
            raise ValueError("partial receive batch")
        for row in group:
            seq += 1
            for key in (*_CLOCKS, "sent", "prior_ack_overlap_ms", "durable", "published_at",
                        "ws_begin_at", "committed_at", "source_ms"):
                value = row.get(key)
                if type(value) not in (float, int) or not isfinite(value) or value < 0:
                    raise ValueError(f"invalid {key} at {seq}")
            times = [row[key] for key in _CLOCKS]
            sent = row["sent"]
            expected = min(row["ingress_ms"], max(0., (prior_ack - sent) * 1000))
            if (type(row.get("seq")) is not int or row["seq"] != seq
                    or type(row.get("frame_bytes")) is not int or row["frame_bytes"] <= 0
                    or times != sorted(times) or abs(row["prior_ack_overlap_ms"] - expected) > _EPS
                    or not (_at(row, "ingress_ms") >= max(min_ingress, ingress) - _EPS / 1000
                            and _at(row, "batch_taken_ms") >= dispatch - _EPS / 1000
                            and _at(row, "produce_ms") >= enqueued - _EPS / 1000)
                    or row["ack_ms"] > row["source_ms"] or _at(row, "source_ms") > row["durable"] + _EPS / 1000
                    or not row["durable"] <= row["published_at"] <= row["ws_begin_at"] <= row["committed_at"]
                    or "model_ready_ms" in row):
                raise ValueError(f"invalid single-flight receive or delivery clocks at {seq}")
            ingress, enqueued = _at(row, "ingress_ms"), _at(row, "produce_queued_ms")
            if any(abs(_at(group[0], key) - _at(row, key)) > _EPS / 1000 for key in _COMMON):
                raise ValueError(f"inconsistent receive group clocks at {seq}")
        if abs(_at(group[0], "last_receipt_ms") - max(_at(r, "receipt_ms") for r in group)) > _EPS / 1000:
            raise ValueError("last ACK differs from recorded callbacks")
        prior_ack, dispatch = _at(group[0], "ack_ms"), _at(group[0], "ack_dispatched_ms")
        min_ingress = _at(group[0], "batch_taken_ms") if buffered else dispatch
        yield group


def checked_batches(rows, buffered):
    """One sustained lane only. Hold at most one group and yield original rows."""
    for group in _groups(rows, buffered):
        yield from group


def _spans(row, flow):
    # Exclusive stages add to this record's COMMITTED latency. A callback
    # measures event-loop observation, not a timestamp inside the broker.
    ticks = (0., *(row[k] for k in _CLOCKS[:-1]))
    result = dict(zip(("ingress", "prepare", "buffer_wait", "producer_turn", "producer_enqueue",
                       "own_ack", "wait_other_acks", "publish_ack"),
                      (b - a for a, b in pairwise(ticks)), strict=True))
    result.update(flow)
    del result["ack"], result["committed_delivery"]
    # Separate waiting for this quote's fast copy from other batch members,
    # verifier work and event-loop scheduling. The latter cannot be split here.
    returned = row["source_ms"] + row["queue_ms"] + row["model_ms"] + row["response_ms"]
    gap = max(0., row["preview_ms"] - returned)
    after_both = result.pop("check") - row["response_ms"] - gap
    if after_both < -_EPS:
        raise ValueError("verification before both inputs")
    result.update(model_response=row["response_ms"], fast_copy_gap=gap, after_both=max(0., after_both))
    result.update(durable_to_ready=(row["published_at"] - row["durable"]) * 1000,
                  ready_to_ws=(row["ws_begin_at"] - row["published_at"]) * 1000,
                  ws_to_client=(row["committed_at"] - row["ws_begin_at"]) * 1000)
    if abs(sum(result.values()) - row["committed_ms"]) > _EPS:
        raise ValueError("receipt spans do not sum to COMMITTED")
    return result


def _batch(group, previous):
    head = group[0]
    by_part = {}
    for row in group:
        p = row["partition"]
        if type(p) is not int or not 0 <= p < 7:
            raise ValueError("invalid input partition")
        by_part[p] = max(by_part.get(p, 0.), _at(row, "receipt_ms"))
    top = sorted(by_part.values(), reverse=True)
    final = [p for p, t in by_part.items() if t == top[0]]
    # Record ties explicitly. A single-partition group cannot demonstrate
    # cross-partition delay. Partition prevalence affects raw win counts.
    costs = dict(first_produce_to_last_ack=head["last_receipt_ms"] - head["produce_ms"],
                 last_ack_to_publish=head["ack_ms"] - head["last_receipt_ms"],
                 publish_to_dispatch=head["ack_dispatched_ms"] - head["ack_ms"])
    if len(top) > 1:
        costs["last_partition_extra"] = (top[0] - top[1]) * 1000
    if previous:
        ack, dispatched = previous
        ready, taken = _at(head, "batch_ready_ms"), _at(head, "batch_taken_ms")
        idle = (taken - ack) * 1000
        costs["ack_to_take"] = idle
        costs["ack_to_take_ready" if ready <= ack else "ack_to_take_unready"] = idle
        costs["prior_dispatch"] = (dispatched - ack) * 1000
        costs["await_input"] = max(0., (ready - dispatched) * 1000)
        costs["ready_and_free_to_take"] = (taken - max(ready, dispatched)) * 1000
    return by_part, final, costs


def _summary(values):
    if not values.size:
        return None
    p50, p95, p99 = np.percentile(values, [50, 95, 99])
    return dict(rows=len(values), mean=float(values.mean()), p50=float(p50), p95=float(p95), p99=float(p99))


class _Window:
    def __init__(self):
        self.batches = 0
        self.seen = [0] * 7
        self.last = [0] * 7
        self.extra = [[] for _ in range(7)]
        self.gaps = {}

    def batch(self, parts, final, costs):
        self.batches += 1
        for p in parts:
            self.seen[p] += 1
        for p in final:
            self.last[p] += 1
        if len(final) == 1 and len(parts) > 1:
            self.extra[final[0]].append(costs["last_partition_extra"])
        for key, value in costs.items():
            self.gaps.setdefault(key, []).append(value)

    def summarize(self, table, mask, stages):
        fields = {key: _summary(table[key][mask]) for key in table.dtype.names
                  if key not in ("lane", "longest", "partition")}
        per_lane = {i: _summary(table["committed"][mask & (table["lane"] == i)]) for i in range(1, 9)}
        slow = table["longest"][mask & (table["committed"] >= 100)]
        return dict(ms=fields, lane_committed_ms=per_lane, batches=self.batches,
                    worst_lane_p95_ms=max(x["p95"] for x in per_lane.values()) if all(per_lane.values()) else None,
                    slow=len(slow), longest_for_slow={key: int((slow == i).sum()) for i, key in enumerate(stages)},
                    batch_ms={k: _summary(np.asarray(v)) for k, v in self.gaps.items()},
                    partition_batches={p: dict(present=n, last=self.last[p],
                                                last_given_present=self.last[p] / n if n else None,
                                                unique_tail_ms=_summary(np.asarray(self.extra[p])),
                                                call_to_receipt_ms=_summary(table["call_to_receipt"][
                                                    mask & (table["partition"] == p)]))
                                       for p, n in enumerate(self.seen)})


def _analyze(path, report, target, scratch):
    from .p4_ack_review import SendCredits
    from .p4_capacity import _FLOW, _flow
    from .p4_stream_ladder import _records

    count, config = report["verified"], report["config"]
    buffered = config.get("receive_buffer")
    if (type(buffered) is not bool or config["runs"] != 8 or len(report["lanes"]) != 8
            or config["interval_ms"] != 16 or config["burst"] != 8 or config["kafka_batch"] != 8
            or config["kafka_inflight"] != 1 or not config["stagger"] or config.get("restore")
            or config.get("ack_overlap") or not config["business_commit"]
            or type(count) is not int or not 0 < count <= 1_200_064):
        raise ValueError("expected a complete 4,000/s receive experiment of at most 300 s")
    epoch = report["lanes"][0]["phases"][0]["send_epoch"]
    windows = {"all": _Window(), "planned_first_3s": _Window(), "after_10s": _Window()}
    cold, steady = np.empty(count, bool), np.empty(count, bool)
    index, distance = 0, float("inf")
    for lane_no, lane in enumerate(report["lanes"], 1):
        phase, = lane["phases"]
        if phase.get("receive_buffer") is not buffered or phase["send_epoch"] != epoch:
            raise ValueError("inconsistent receive mode or send epoch")
        previous, credits = None, SendCredits()
        for group in _groups(_records(path, lane, lane["planned"]), buffered):
            head = group[0]
            planned = phase["offset_ms"] + (head["seq"] - 1) // 8 * 16
            parts, final, costs = _batch(group, previous)
            previous = _at(head, "ack_ms"), _at(head, "ack_dispatched_ms")
            windows["all"].batch(parts, final, costs)
            if planned < 3000:
                windows["planned_first_3s"].batch(parts, final, costs)
            if head["sent"] >= epoch + 10:
                windows["after_10s"].batch(parts, final, costs)
            for row in group:
                spans = _spans(row, dict(zip(_FLOW, _flow(row), strict=True)))
                metrics = dict(**spans, **credits.measure(row), committed=row["committed_ms"],
                               planned=row["planned_to_committed_ms"], lag=row["schedule_lag_ms"],
                               admission=row["admission_ms"], prior_ack_overlap=row["prior_ack_overlap_ms"],
                               send_to_take=row["batch_taken_ms"], send_to_ack=row["ack_ms"],
                               call_to_receipt=row["receipt_ms"] - row["produce_ms"],
                               call_to_last_ack=row["last_receipt_ms"] - row["produce_ms"],
                               model_queue=row["queue_ms"], delivery=row["committed_ms"] - row["durable_ms"],
                               credit_release=row["ordered_commit_ms"] - row["committed_ms"])
                if index == 0:
                    stages = tuple(spans)
                    dtype = [("lane", "u1"), ("longest", "u1"), ("partition", "u1")] + [(k, "f8") for k in metrics]
                    table = np.memmap(scratch, mode="w+", shape=count, dtype=dtype)
                if index >= count:
                    raise ValueError("too many receive samples")
                cold[index], steady[index] = planned < 3000, row["sent"] >= epoch + 10
                table[index] = (lane_no, max(range(len(stages)), key=lambda i: spans[stages[i]]),
                                row["partition"], *metrics.values())
                index += 1
                if abs(row["committed_ms"] - target) < distance:
                    distance = abs(row["committed_ms"] - target)
                    near = dict(lane=lane_no, run=lane["run"], sample=row, spans_ms=spans, batch_ms=costs,
                                last_partitions=final, metrics_ms=metrics)
    if index != count or cold.sum() != 12_000:
        raise ValueError("incomplete lane or first three seconds")
    masks = dict(all=np.ones(count, bool), planned_first_3s=cold, after_10s=steady)
    result = {key: window.summarize(table, masks[key], stages) for key, window in windows.items()}
    if abs(result["all"]["ms"]["committed"]["p95"] - target) > _EPS:
        raise ValueError("inconsistent COMMITTED p95")
    return dict(receive_buffer=buffered, windows=result, near_p95=near)


def review(path, *, capacity=None):
    from .p4_capacity import analyze
    from .p4_samples import _unique

    path = Path(path)
    if capacity is None:
        capacity = analyze(path)
    with path.open("rb") as stream:
        raw = stream.read(8 * 1024 * 1024 + 1)
    if (len(raw) > 8 * 1024 * 1024 or capacity.get("status") not in ("following", "overloaded")
            or sha256(raw).hexdigest() != capacity["report_sha256"]):
        raise ValueError("incomplete or different capacity report")
    report = json.loads(raw, object_pairs_hook=_unique)
    with TemporaryFile() as scratch:
        result = _analyze(path, report, capacity["business_committed"]["p95_ms"], scratch)
    return dict(report_sha256=capacity["report_sha256"], p4_closed=False, **result)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report", type=Path)
    print(json.dumps(review(parser.parse_args().report), indent=2, allow_nan=False))
