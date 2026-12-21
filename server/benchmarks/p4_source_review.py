"""Match the isolated Kafka input, two Flink readers and the ordered cursor on the original send clock."""
from __future__ import annotations

import argparse
from collections import Counter
import csv
from hashlib import sha256
import json
from math import isclose
from pathlib import Path
import re
from typing import NamedTuple

import numpy as np

from . import p4_capacity
from .p4_samples import _unique
from .p4_stream_ladder import _records


HEADERS = {
    "source": "run_id,reader,input_partition,input_offset,poll_wall_ns,fetch_wall_ns,"
              "reader_start_wall_ns,reader_end_wall_ns",
    "operator": "run_id,seq,input_partition,input_offset,operator_wall_ns,expected_seq,ordered_wall_ns,t1_wall_ns",
}
JAVA_LIMIT, DRIVER_LIMIT = 8192, 2048
WALL = ("sent_wall_ns", "ingress_wall_ns", "producer_wall_ns", "enqueued_wall_ns", "ack_wall_ns")
# Non-overlapping spans from the sender to the Flink feature. Kafka delivery callbacks
# do not gate the reader, and collect() may reach the operator before the emitter returns.
BRANCH = ("sent_ingress", "ingress_producer", "producer_poll", "poll_fetch", "fetch_reader",
          "reader_operator", "gap_wait", "order_drain", "ordered_t1")
COLUMNS = (*BRANCH, "producer_enqueued", "enqueued_ack", "sent_ack", "group_ack", "ack_group_signed",
           "ack_poll_signed", "reader", "reader_end_operator_signed", "operator_ordered",
           "sent_t1", "ack_t1_signed", "t1_preview_signed", "model_return_t1_signed", "schedule_lag", "model_queue",
           "verified_wait", "committed", "planned_committed")


class _Timing(NamedTuple):
    values: tuple[float, ...]
    source: str
    flow: str
    blocker: int | None
    waiting: tuple[float, ...]
    blocked_ms: float

    @property
    def slow(self):
        return self.values[COLUMNS.index("committed")] >= 100


class _Row(NamedTuple):
    bucket: int
    partition: int
    timing: _Timing


def _events(path, kind, run):
    if path.is_symlink() or not path.is_file() or path.stat().st_nlink != 1:
        raise ValueError("invalid source trace path")
    with path.open(encoding="ascii", newline="") as stream:
        if stream.readline(512).rstrip("\r\n") != HEADERS[kind]:
            raise ValueError("invalid trace header")
        for i, row in enumerate(csv.reader(stream, strict=True), 1):
            if (i > JAVA_LIMIT or len(row) != 8 or row[0] != run
                    or any(not v.isdecimal() or len(v) > 19 for v in row[1:])):
                raise ValueError("invalid trace row")
            yield tuple(map(int, row[1:]))


def _load(folder, run, phase, count):
    if not re.fullmatch("[0-9a-f]{32}", run):
        raise ValueError("invalid run")
    sources = list(folder.rglob(f"source-{run}-*.csv"))
    operators = list(folder.rglob(f"operator-{run}-*.csv"))
    if len(sources) != 2 or len(operators) != 1:
        raise ValueError("expected exactly two readers and one operator per run")
    targets = {int(k): v for k, v in phase["input_target"].items()}
    owners, positions, readers = {}, {}, set()
    # UTC can step backwards in a VM. Validate identities for the entire capture
    # but only use time spans in the requested window. Never clamp a broken clock.
    clock_errors = set()
    for path in sources:
        owner = None
        last, size = 0, 0
        offsets = Counter()
        for reader, part, offset, poll, fetched, start, end in _events(path, "source", run):
            if owner is None:
                owner = reader
            if (reader != owner or reader not in (0, 1) or reader in readers
                    or owners.setdefault(part, reader) != reader or part not in targets
                    or offset != offsets[part] or offset >= targets[part]):
                raise ValueError("invalid reader or physical offset")
            if not 0 < poll <= fetched <= start <= end or start < last:
                clock_errors.add((part, offset))
            positions[part, offset] = (poll, fetched, start, end)
            offsets[part] += 1
            last, size = end, size + 1
        if owner is None or size != min(JAVA_LIMIT, sum(targets[p] for p in offsets)):
            raise ValueError("truncated reader trace")
        readers.add(owner)
    if owners.keys() != targets.keys():
        raise ValueError("missing partition seed")

    # The cursor emits in sequence order. The latest arrival among all earlier
    # ordinals, not necessarily the initial gap, is when a contiguous prefix exists.
    quotes = {}
    latest = last_t1 = 0
    blocker = None
    for seq, part, offset, entered, expected, ordered, t1 in _events(operators[0], "operator", run):
        if (seq != len(quotes) + 1 or part not in targets or not 1 <= offset < targets[part] - 1
                or not 1 <= expected <= seq):
            raise ValueError("invalid operator sequence or position")
        if not 0 < entered <= ordered <= t1 or ordered < last_t1:
            clock_errors.add((part, offset))
        if (expected < seq and entered > quotes[expected][2]
                or expected > 1 and entered < quotes[expected - 1][5]):
            raise ValueError("inconsistent operator sequence or clock")
        if entered >= latest:
            latest, blocker = entered, part
        quotes[seq] = part, offset, entered, ordered, t1, latest, expected, blocker
        last_t1 = t1
    if len(quotes) != min(count, JAVA_LIMIT):
        raise ValueError("truncated operator trace")
    return positions, quotes, owners, clock_errors


def _durations(row, source, quote, prior_ack):
    sent, ingress, producer, enqueued, ack = (row[k] for k in WALL)
    poll, fetched, start, end = source
    _, _, entered, ordered, t1, latest, expected, blocker = quote
    if (any(type(row[k]) is not int for k in WALL) or not 0 < sent <= ingress <= producer <= enqueued <= ack
            or producer > poll or start > entered or t1 - sent > row["preview_ms"] * 1e6 + 1e6
            or ack - sent > row["ack_ms"] * 1e6 + 1e6):
        raise ValueError("invalid ingress or cross-process clocks")
    times = (sent, ingress, producer, poll, fetched, start, entered, latest, ordered, t1)
    branch = tuple((b - a) / 1e6 for a, b in zip(times, times[1:]))
    returned = sent + round(sum(row[k] for k in ("source_ms", "queue_ms", "model_ms", "response_ms")) * 1e6)
    waiting = tuple(max(0, b - max(a, returned)) / 1e6 for a, b in zip(times, times[1:]))
    values = (*branch, (enqueued - producer) / 1e6, (ack - enqueued) / 1e6,
              (ack - sent) / 1e6, row["ack_ms"], row["ack_ms"] - (ack - sent) / 1e6,
              (poll - ack) / 1e6, (end - start) / 1e6, (entered - end) / 1e6,
              (ordered - entered) / 1e6, (t1 - sent) / 1e6, (t1 - ack) / 1e6,
              row["preview_ms"] - (t1 - sent) / 1e6, (t1 - returned) / 1e6,
              row["schedule_lag_ms"], row["queue_ms"],
              row["verified_wait_ms"], row["committed_ms"], row["planned_to_committed_ms"])
    spans = p4_capacity._flow(row)
    # One in-flight batch. The next frame cannot be taken from the server WS
    # until the previous group's receipt is published. Don't count the overlap
    # twice or imply the broker was busy throughout this interval.
    blocked = min(branch[0], max(0., (prior_ack - row["sent"]) * 1000))
    return _Timing(values, BRANCH[branch.index(max(branch))], p4_capacity._FLOW[spans.index(max(spans))],
                   blocker if expected < row["seq"] else None, waiting, blocked)


def _summary(rows):
    if not rows:
        return dict(rows=0, slow=0, p95_ms={})
    samples = np.array([row.timing.values for row in rows])
    waiting = np.array([row.timing.waiting for row in rows])
    slow = [row.timing for row in rows if row.timing.slow]
    p95 = np.percentile(samples, 95, axis=0)
    return dict(rows=len(rows), slow=len(slow), p95_ms=dict(zip(COLUMNS, p95.tolist(), strict=True)),
                receive_ms=float(samples[:, 0].sum()),
                prior_ack_overlap_ms=sum(row.timing.blocked_ms for row in rows),
                negative={name: int((samples[:, i] < 0).sum()) for i, name in enumerate(COLUMNS)
                          if name.endswith("_signed")},
                waiting_for_t1=dict(rows=int((waiting.sum(axis=1) > 0).sum()), total_ms=float(waiting.sum()),
                                    stages_ms=dict(zip(BRANCH, waiting.sum(axis=0).tolist(), strict=True))),
                gap_blocking_partitions=Counter(r.timing.blocker for r in rows if r.timing.blocker is not None),
                longest_source=Counter(row.source for row in slow), longest_flow=Counter(row.flow for row in slow))


def _buckets(rows):
    return [dict(start_ms=i * 500, **_summary([r for r in rows if r.bucket == i])) for i in range(6)]


def _worst(groups):
    result = {}
    for name in COLUMNS:
        group = max((g for g in groups if g["rows"]), key=lambda g: g["p95_ms"][name], default=None)
        if group:
            result[name] = dict(lane=group["lane"], partition=group.get("partition"),
                                p95_ms=group["p95_ms"][name], rows=group["rows"])
    return result


def _lane(path, traces, cfg, lane, epoch):
    phase, = lane["phases"]
    if phase["send_epoch"] != epoch:
        raise ValueError("inconsistent send barrier")
    positions, quotes, owners, clock_errors = _load(traces, lane["run"], phase, lane["planned"])
    if any(offset == 0 for _, offset in clock_errors):
        raise ValueError("invalid seed clock")
    rows, clocks = [], []
    prior_ack = 0.
    group_size = cfg.get("kafka_batch", cfg["burst"])
    if cfg.get("kafka_inflight", 1) != 1 or group_size != cfg["burst"]:
        raise ValueError("expected one synchronous ACK per burst")
    for row in _records(path, lane, lane["planned"]):
        seq = row["seq"]
        if seq <= JAVA_LIMIT and quotes[seq][:2] != (row["partition"], row["offset"]):
            raise ValueError("driver and Flink input positions differ")
        planned = (row["sent"] - row["schedule_lag_ms"] / 1000 - epoch) * 1000
        # Resolve floating point cancellation at exact 500 ms edges using the verified plan.
        due = phase["offset_ms"] + (seq - 1) // cfg["burst"] * cfg["interval_ms"]
        if not isclose(planned, due, rel_tol=0, abs_tol=1e-4):
            raise ValueError("sample differs from dispatch plan")
        if due >= 3000:
            continue
        key = row["partition"], row["offset"]
        if key in clock_errors:
            raise ValueError("invalid timestamp in the first three seconds")
        if seq > DRIVER_LIMIT or key not in positions or not all(k in row for k in WALL):
            raise ValueError("missing cold driver or reader evidence")
        values = _durations(row, positions[key], quotes[seq], prior_ack)
        if seq % group_size == 0:
            prior_ack = row["sent"] + row["ack_ms"] / 1000
        clocks.append(row["sent_wall_ns"] - round((row["sent"] - epoch) * 1e9))
        rows.append(_Row(int(due // 500), key[0], values))
    if not rows:
        raise ValueError("missing cold samples")
    clocks.sort()
    wall_epoch = clocks[len(clocks) // 2]
    seeds = {p: (positions[p, 0][3] - wall_epoch) / 1e6 for p in owners}
    return rows, owners, seeds, (clocks[-1] - clocks[0]) / 1e6, sorted(clock_errors)


def analyze(path, traces, *, capacity=None):
    """Reuse a trusted p4_capacity.analyze result for this report or check the full run."""
    path, traces = Path(path), Path(traces)
    if path.is_dir():
        path /= "report.json"
    if path.is_symlink() or not path.is_file() or path.stat().st_nlink != 1:
        raise ValueError("invalid report path")
    with path.open("rb") as stream:
        raw = stream.read(8 * 1024 * 1024 + 1)
    check = p4_capacity.analyze(path) if capacity is None else capacity
    if (len(raw) > 8 * 1024 * 1024 or check.get("status") not in ("following", "overloaded")
            or check.get("report_sha256") != sha256(raw).hexdigest() or not check.get("business_committed")):
        raise ValueError("expected a complete checked business run")
    report = json.loads(raw.decode("utf-8-sig"), object_pairs_hook=_unique)
    cfg = report["config"]
    epoch = report["lanes"][0]["phases"][0]["send_epoch"]
    if (report["complete"] is not True or not p4_capacity._nonnegative(epoch)
            or cfg.get("restore") or cfg.get("source_commit") not in ("wake", "trace")):
        raise ValueError("expected a fresh isolated source probe")
    total, groups, partitions = [], [], []
    for index, lane in enumerate(report["lanes"], 1):
        rows, owners, seeds, spread, errors = _lane(path, traces, cfg, lane, epoch)
        total.extend(rows)
        groups.append(dict(lane=index, run=lane["run"], seed_reader_end_from_epoch_ms=seeds,
                           outside_window_clock_errors=errors,
                           wall_map_spread_ms=spread, buckets=_buckets(rows), **_summary(rows)))
        for part in sorted(owners):
            selected = [r for r in rows if r.partition == part]
            partitions.append(dict(lane=index, partition=part, reader=owners[part],
                                   buckets=_buckets(selected), **_summary(selected)))
    buckets = _buckets(total)
    for i, bucket in enumerate(buckets):
        bucket["worst_lane"] = _worst([dict(lane=g["lane"], **g["buckets"][i]) for g in groups])
        bucket["worst_lane_partition"] = _worst([
            dict(lane=g["lane"], partition=g["partition"], **g["buckets"][i]) for g in partitions])
    return dict(status=check["status"], report_sha256=check["report_sha256"], p4_closed=False,
                all=_summary(total), slow=_summary([r for r in total if r.timing.slow]),
                buckets=buckets, lanes=groups, lane_partitions=partitions,
                worst=dict(lanes=_worst(groups), lane_partitions=_worst(partitions)),
                notes=dict(window="[0,3000) ms planned from send_epoch. Lane 1-based, partition 0-based.",
                           ingress="Gateway WebSocket receive after Nginx, not the proxy arrival time.",
                           prior_ack_overlap_ms="Sum of send-to-ingress intervals overlapping prior group ACK wait.",
                           poll="Kafka onConsume before poll return. Fetch follows connector position checks.",
                           reader="Emitter through split offset advancement, including downstream collect.",
                           ack="Per-record callback. group_ack is the original batch ACK observation.",
                           gap_wait="Until the latest preceding sequence reaches the cursor. "
                                    "order_drain includes validation and release of earlier records.",
                           waiting_for_t1="Overlap of each stage with model return to this quote's t1, "
                                          "excluding peers. UTC estimated from each sender clock pair.",
                           wall_map_spread="Range of UTC minus monotonic at send. Median used for seeds.",
                           slow="COMMITTED >= 100 ms. Both longest counts describe those rows only. "
                                "The parallel source and model paths overlap. Percentiles do not add.",
                           source_spans=BRANCH, units="ms"))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report", type=Path)
    parser.add_argument("traces", type=Path)
    args = parser.parse_args(argv)
    print(json.dumps(analyze(args.report, args.traces), allow_nan=False, separators=(",", ":")))


if __name__ == "__main__":
    main()
