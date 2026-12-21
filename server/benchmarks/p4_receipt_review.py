"""Offline FULL/receipt diagnostics for the single-writer, single-flight experiment.

Use python -m benchmarks.p4_receipt_review <report.json>. Durations are ms.
Transaction windows use the first record in the group. Gaps are adjacent
within one lease only. Ready means the next prefix's first row was checked
by the previous commit, including any subsequent backpressure at the queue.
"""
from __future__ import annotations

import argparse
from collections import deque
from hashlib import sha256
from itertools import islice, pairwise
import json
from math import isclose, isfinite
from pathlib import Path
import re
from tempfile import TemporaryFile

import numpy as np

from .p4_capacity import _FLOW, _flow, analyze
from .p4_receive_review import _summary
from .p4_samples import _unique
from .p4_stream_ladder import _records


_CLOCKS = ("taken", "started", "begin_requested", "begin_returned", "gate_start", "gate_end",
           "commit_requested", "commit_returned", "fixed", "reply", "enqueued", "read_start",
           "read_end", "validated", "cached", "notified")
_EPS = 1e-5  # ms, when checking relative clocks against absolute seconds
_WAITS = ("prior_dispatch", "prior_full", "prior_resume", "other_wait")
_ADJACENT = ("commit_to_take", "commit_to_start", "commit_to_begin", "ready_to_begin",
             "receipt_overlap", "read_overlap")
_ROW_KEYS = [("lane", "u1"), ("longest", "u1"), ("at", "f8"), ("planned_cold", "?"), ("durable_at", "f8")]
_GROUP_KEYS = [("index", "i4"), ("size", "u1"), ("paired", "?"), ("ready", "?")]


def _valid(t):
    return type(t) in (int, float) and isfinite(t) and t >= 0


def _transaction(p, previous, checked):
    if (any(not _valid(p.get(k)) for k in (*_CLOCKS, "resumed"))
            or any(p[b] < p[a] for a, b in pairwise(_CLOCKS))
            or p["resumed"] < p["enqueued"]
            or p["mode"] == "serial" and p["resumed"] < p["notified"]):
        raise ValueError("invalid transaction clocks")
    if previous and (p["taken"] < previous["resumed"] or p["gate_end"] < previous["notified"]):
        raise ValueError("overlapping writer calls or multiple unacknowledged transactions")
    spans = {a + "_to_" + b: (p[b] - p[a]) * 1000 for a, b in pairwise(_CLOCKS)}
    spans.update(commit_to_resume=(p["resumed"] - p["commit_returned"]) * 1000,
                 commit_to_notify=(p["notified"] - p["commit_returned"]) * 1000,
                 full=(p["commit_returned"] - p["started"]) * 1000)
    if previous:
        prior = previous["commit_returned"]
        # Overlap uses actual time inside the SQL transaction, excluding gate
        # wait. An early dequeue alone does not establish concurrent work.
        spans.update(commit_to_take=(p["taken"] - prior) * 1000,
                     commit_to_start=(p["started"] - prior) * 1000,
                     commit_to_begin=(p["begin_requested"] - prior) * 1000,
                     ready_to_begin=(p["begin_requested"] - max(prior, checked)) * 1000,
                     receipt_overlap=max(0., min(p["gate_start"], previous["notified"])
                                         - p["begin_returned"]) * 1000,
                     read_overlap=max(0., min(p["gate_start"], previous["read_end"])
                                      - max(p["begin_returned"], previous["read_start"])) * 1000)
    return spans


def _groups(lane, rows, seen, restore):
    source, offset, term = iter(rows), 0, 0
    if len(lane["phases"]) != 1 + restore:
        raise ValueError("invalid phase count")
    for phase in lane["phases"]:
        worker = phase["decision_worker"]
        mode = worker.get("receipt_mode")
        if (mode not in ("serial", "pipeline") or worker["exitcode"] != 0
                or worker["restored_rows"] != offset or worker["epoch"] <= term
                or worker["receipt_groups"] != worker["groups"] or "receipt_failure" in worker
                or worker["epoch"] != phase["epoch"] or worker["groups"] != phase["commits"]
                or worker["groups"] < 1 or not _valid(phase["send_epoch"])):
            raise ValueError("invalid receipt worker phase")
        term, previous = worker["epoch"], None
        for _ in range(worker["groups"]):
            head = next(source, {})
            p = head.get("receipt_transaction")
            if (not isinstance(p, dict) or p.get("mode") != mode
                    or any(type(p.get(k)) is not int for k in ("epoch", "first", "rows"))
                    or p["epoch"] != term or p["first"] != offset + 1 or not 1 <= p["rows"] <= 16
                    or not isinstance(p.get("txid"), str) or not re.fullmatch("[a-f0-9]{64}", p["txid"])
                    or p["txid"] in seen):
                raise ValueError("missing, repeated or inconsistent transaction")
            seen.add(p["txid"])
            batch = [head, *islice(source, p["rows"] - 1)]
            if len(batch) != p["rows"]:
                raise ValueError("truncated receipt group")
            yield phase, p, previous, batch
            previous = p
            offset += len(batch)
        if offset != worker["rows"]:
            raise ValueError("receipt worker total mismatch")
    if offset != lane["planned"] or next(source, None) is not None:
        raise ValueError("receipt archive length mismatch")


def _record(row, p, index):
    if (type(row["seq"]) is not int or row["seq"] != p["first"] + index
            or (index == 0) != ("receipt_transaction" in row)
            or type(row["commit_rows"]) is not int or row["commit_rows"] != p["rows"]
            or row["durable"] != p["commit_returned"]
            or not row["sent"] <= row["checked"] <= p["taken"]
            or not p["cached"] <= min(row["visible"], row["committed_at"])
            or not _valid(row["schedule_lag_ms"])):
        raise ValueError("invalid receipt record or publication before cache update")
    for k, a, b in (("verified_wait_ms", row["checked"], p["taken"]),
                    ("journal_queue_ms", p["taken"], p["started"]),
                    ("journal_ms", p["started"], row["durable"]),
                    ("journal_resume_ms", row["durable"], p["resumed"]),
                    ("committed_ms", row["sent"], row["committed_at"])):
        if not _valid(row[k]) or not isclose(row[k], (b - a) * 1000, abs_tol=_EPS):
            raise ValueError(f"inconsistent {k}")
    # Disjoint spans end at raw COMMITTED receipt, independent of the
    # writer coroutine's return. A subscriber may run before notify returns.
    flow = dict(zip(_FLOW, _flow(row), strict=True))
    ingress = row["ingress_ms"]
    returned = row["source_ms"] + row["queue_ms"] + row["model_ms"] + row["response_ms"]
    gap = max(0., row["preview_ms"] - returned)
    spans = dict(ingress=ingress, ingress_to_ack=flow.pop("ack") - ingress)
    check = flow.pop("check")
    del flow["committed_delivery"], flow["verified_wait"], flow["writer_queue"], flow["write"]
    spans.update(flow, model_return=row["response_ms"], fast_copy_gap=gap,
                 after_both=check - row["response_ms"] - gap, verified_wait=row["verified_wait_ms"])
    spans.update({a + "_to_" + b: (p[b] - p[a]) * 1000 for a, b in pairwise(_CLOCKS[:-1])})
    spans["cached_to_received"] = (row["committed_at"] - p["cached"]) * 1000
    if (not all(isfinite(v) and v >= -_EPS for v in spans.values())
            or abs(sum(spans.values()) - row["committed_ms"]) > _EPS):
        raise ValueError("noncausal receipt stages")
    return {k: max(0., v) for k, v in spans.items()}


def _wait(row, previous):
    """Partition checked-to-taken wait using all earlier RPCs in this lease.

    At this point every earlier RPC has resumed. Only the left edge of
    each interval can fall outside the observed wait.
    """
    checked = row["checked"]
    dispatch = full = resume = 0.
    for p in reversed(previous):
        if checked >= p["resumed"]:
            break
        dispatch += max(0., p["started"] - max(p["taken"], checked)) * 1000
        full += max(0., p["commit_returned"] - max(p["started"], checked)) * 1000
        resume += (p["resumed"] - max(p["commit_returned"], checked)) * 1000
    remainder = row["verified_wait_ms"] - dispatch - full - resume
    if remainder < -_EPS:
        raise ValueError("double-counted writer wait")
    return dict(zip(_WAITS, (dispatch, full, resume, max(0., remainder)), strict=True))


def _window(rows, groups, mask, runs, interval, names):
    chosen = groups[mask[groups["index"]]]
    pairs = chosen[chosen["paired"]]
    ready = pairs[pairs["ready"]]
    ms = {k: _summary(rows[k][mask]) for k in rows.dtype.names[len(_ROW_KEYS):]}
    by_lane = {i: _summary(rows["committed"][mask & (rows["lane"] == i)]) for i in range(1, runs + 1)}
    worst = max(item["p95"] for item in by_lane.values()) if all(by_lane.values()) else None
    per_tx = {k: _summary(chosen[k]) for k in chosen.dtype.names[len(_GROUP_KEYS):] if k not in _ADJACENT}
    per_tx.update({k: _summary(pairs[k]) for k in _ADJACENT})
    per_tx.update({"ready_pairs_" + k: _summary(ready[k]) for k in _ADJACENT})
    slow = rows["longest"][mask & (rows["committed"] >= 100)]
    # At most one outstanding transaction per lane, verified at each fence.
    # Across lanes, count intervals [commit returned, notification complete).
    starts = rows["durable_at"][chosen["index"]]
    ends = starts + chosen["commit_to_notify"] / 1000
    depth = np.searchsorted(np.sort(starts), starts, "right") - np.searchsorted(np.sort(ends), starts, "right")
    wait = ms["verified_wait"]
    fractions = {k: ms[k]["mean"] / wait["mean"] for k in _WAITS} if wait and wait["mean"] else None
    return dict(ms=ms, lane_committed_ms=by_lane, worst_lane_p95_ms=worst, slow=len(slow),
                verified_wait_fraction=fractions,
                longest_for_slow={k: int((slow == i).sum()) for i, k in enumerate(names)
                                  if (slow == i).any()},
                late_sends=int((rows["lag"][mask] > interval).sum()),
                peak_pending_all_lanes=int(depth.max(initial=0)), peak_pending_per_lane=int((ends > starts).any()),
                groups=len(chosen), mean_batch=float(chosen["size"].mean()) if len(chosen) else None,
                pairs=len(pairs), ready_pairs=len(ready), transaction_ms=per_tx,
                overlap_fraction=float((pairs["receipt_overlap"] > 0).mean()) if len(pairs) else None,
                read_overlap_fraction=float((pairs["read_overlap"] > 0).mean()) if len(pairs) else None,
                ready_overlap_fraction=float((ready["receipt_overlap"] > 0).mean()) if len(ready) else None)


def summarize(lanes, config, *, target=None):
    """Check group and lease boundaries; optional target is the ladder's COMMITTED p95."""
    lanes = list(lanes)
    count = sum(lane["planned"] for lane, _ in lanes)
    size = sum(phase["commits"] for lane, _ in lanes for phase in lane["phases"])
    restore = config["restore"]
    if (len(lanes) != config["runs"] or not 0 < size <= count <= 1_200_064
            or config["merge_rows"] != 16 or config["merge_ms"] or config["limit"] != 16
            or not config["direct_delivery"] or config["kafka_inflight"] != 1
            or "receive_buffer" in config or config["stream_proof"] != "wal"
            or any(config.get(k) for k in ("ack_overlap", "seal_pipeline", "provisional"))):
        raise ValueError("expected isolated single-flight receipt experiment")
    epoch = lanes[0][0]["phases"][0]["send_epoch"]
    i = j = 0
    modes, seen = set(), set()
    distance, near, last = float("inf"), None, 0.
    with TemporaryFile() as row_file, TemporaryFile() as group_file:
        for number, (lane, source) in enumerate(lanes, 1):
            history = deque()
            last_checked = 0.
            for phase, p, previous, batch in _groups(lane, source, seen, restore):
                modes.add(p["mode"])
                if not restore and phase["send_epoch"] != epoch:
                    raise ValueError("no common dispatch barrier")
                last = max(last, p["commit_returned"])
                checked = batch[0]["checked"]
                tx = _transaction(p, previous, checked)
                if previous is None:
                    history.clear()
                if not j:
                    keys = (*tx, *_ADJACENT)
                    groups = np.memmap(group_file, mode="w+", shape=size,
                                       dtype=_GROUP_KEYS + [(k, "f8") for k in keys])
                ready = previous is not None and checked <= previous["commit_returned"]
                groups[j] = (i, len(batch), previous is not None, ready, *(tx.get(k, 0.) for k in keys))
                j += 1
                for index, row in enumerate(batch):
                    spans = _record(row, p, index)
                    if row["checked"] < last_checked:
                        raise ValueError("out-of-order verification")
                    last_checked = row["checked"]
                    while history and history[0]["resumed"] <= last_checked:
                        history.popleft()
                    lag = row["schedule_lag_ms"]
                    planned = phase["offset_ms"] + (row["seq"] - 1) // config["burst"] * config["interval_ms"]
                    if not restore and abs((row["sent"] - epoch) * 1000 - planned - lag) > 1e-4:
                        raise ValueError("invalid send plan")
                    metrics = dict(**spans, **_wait(row, history),
                                   lag=lag, committed=row["committed_ms"], planned=row["committed_ms"] + lag,
                                   delivery=(row["committed_at"] - row["durable"]) * 1000,
                                   model_queue=row["queue_ms"], checked_to_writer=(p["started"] - row["checked"]) * 1000,
                                   write=row["journal_ms"])
                    if not i:
                        names = tuple(spans)
                        rows = np.memmap(row_file, mode="w+", shape=count,
                                         dtype=_ROW_KEYS + [(k, "f8") for k in metrics])
                    if i >= count:
                        raise ValueError("excess receipt rows")
                    rows[i] = (number, names.index(max(spans, key=spans.get)), row["sent"] - epoch,
                               planned < 3000, row["durable"], *metrics.values())
                    i += 1
                    if target is not None and abs(row["committed_ms"] - target) < distance:
                        distance = abs(row["committed_ms"] - target)
                        near = dict(lane=number, run=lane["run"], sample=row, transaction=p, spans_ms=spans)
                history.append(p)
        if len(modes) != 1 or i != count or j != size:
            raise ValueError("mixed or incomplete receipt evidence")
        masks = dict(all=np.ones(count, bool))
        if not restore:
            masks.update(planned_first_3s=rows["planned_cold"], first_3s=rows["at"] < 3,
                         first_10s=rows["at"] < 10, after_10s=rows["at"] >= 10)
        windows = {k: _window(rows, groups, mask, len(lanes), config["interval_ms"], names) for k, mask in masks.items()}
    if target is not None and not isclose(target, windows["all"]["ms"]["committed"]["p95"], abs_tol=_EPS):
        raise ValueError("inconsistent COMMITTED p95")
    return dict(mode=modes.pop(), rows=count, groups=size, restore=restore, mean_batch=count / size,
                groups_per_s=None if restore else size / (last - epoch), windows=windows, near_p95=near)


def review(path, *, capacity=None):
    """Optionally reuse a just-computed, trusted p4_capacity.analyze(path) result."""
    path = Path(path)
    if capacity is None:
        capacity = analyze(path)
    with path.open("rb") as f:
        raw = f.read(8 * 1024 * 1024 + 1)
    if len(raw) > 8 * 1024 * 1024 or sha256(raw).hexdigest() != capacity.get("report_sha256"):
        raise ValueError("different report")
    report = json.loads(raw, object_pairs_hook=_unique)
    restore = report["config"]["restore"]
    if (report.get("complete") is not True
            or restore and (capacity["status"] != "excluded_recovery" or not capacity.get("recovery_complete"))
            or not restore and capacity["status"] not in ("following", "overloaded")):
        raise ValueError("incomplete receipt run")
    lanes = ((lane, _records(path, lane, lane["planned"])) for lane in report["lanes"])
    result = summarize(lanes, report["config"], target=None if restore else capacity["business_committed"]["p95_ms"])
    return dict(report_sha256=capacity["report_sha256"], p4_closed=False, **result)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report", type=Path)
    print(json.dumps(review(parser.parse_args().report), indent=2, allow_nan=False))
