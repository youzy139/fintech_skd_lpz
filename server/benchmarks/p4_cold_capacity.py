"""Offline COMMITTED cold-start and single-step capacity diagnostics.

Run p4_capacity once, then read each authenticated sample archive once more.
This tool never starts a driver or promotes an isolated result to P4.
"""
from __future__ import annotations

import argparse
from bisect import bisect_right
from collections import Counter
from contextlib import ExitStack, closing
from hashlib import sha256
from itertools import chain
import json
from math import ceil, isclose
from pathlib import Path
import sqlite3

if __package__:
    from . import p4_capacity as capacity_check
    from .p4_samples import _scratch, _unique
    from .p4_stream_ladder import _quantiles, _records
else:
    import p4_capacity as capacity_check
    from p4_samples import _scratch, _unique
    from p4_stream_ladder import _quantiles, _records


_COHORTS = dict(all="1", first_10s="cold", after_10s="NOT cold", planned_first_10s="planned_cold")
_QUEUES = ("unsent", "awaiting_ack", "awaiting_source", "model_wait", "model_running",
           "awaiting_check", "journal_pending", "awaiting_delivery")
_BASIC = ("ack", "model", "write", "committed_delivery")


def _scan(rows, index, lane, config, origin, epoch, flow, info):
    """Reconstruct outstanding rows by stage at shared [start,end) boundaries."""
    interval, seconds = config["interval_ms"], config["seconds"]
    ends = [epoch + t for t in range(10, seconds + 1, 10)]
    deltas = [Counter() for _ in range(len(ends) + 1)]
    tail_start = lane["planned"] - ceil(1000 / interval) * config["burst"]
    batches = Counter()
    busy = cold_busy = tail_lag = batch_end = 0
    previous_end = epoch
    for row in rows:
        seq, sent, lag = row["seq"], row["sent"], row["schedule_lag_ms"]
        planned_ms = lane["phases"][0]["offset_ms"] + (seq - 1) // config["burst"] * interval
        due = origin + planned_ms / 1000
        due_ms = (origin - epoch) * 1000 + planned_ms
        if not isclose((sent - due) * 1000, lag, abs_tol=1e-4):
            raise ValueError("inconsistent planned dispatch")
        if seq > tail_start:
            tail_lag = max(tail_lag, lag)
        ready = sent + row.get("model_ready_ms", row["source_ms"]) / 1000
        begin = ready + row["queue_ms"] / 1000
        end = begin + row["model_ms"] / 1000
        # The same model invocation is repeated in every member's sample.
        if seq > batch_end:
            if begin < previous_end - 1e-7:
                raise ValueError("overlapping model batches")
            batch_begin, previous_end = begin, end
            batch_end += row["batch"]
            batches[row["batch"]] += 1
            busy += max(0., min(end, epoch + seconds) - max(begin, epoch))
            cold_busy += max(0., min(end, epoch + 10) - max(begin, epoch))
        elif abs(begin - batch_begin) > 1e-7 or abs(end - previous_end) > 1e-7:
            raise ValueError("inconsistent model batch clocks")

        # Reconstruct verified-to-durable backlog from the FULL write boundary.
        pending_ms = row["verified_wait_ms"] + row["journal_queue_ms"] + row["journal_ms"]
        checked = row["durable"] - pending_ms / 1000
        points = (due, sent, sent + row["ack_ms"] / 1000, ready, begin, end,
                  checked, row["durable"], row["committed_at"])
        bins = [bisect_right(ends, t) for t in points]
        # Use integer plan offsets at a boundary, before adding the potentially
        # large absolute monotonic timestamp. Never assign late sends by receipt.
        bins[0] = min(len(ends), int(due_ms // 10_000))
        deltas[bins[0]]["planned"] += 1
        deltas[bins[0]]["late_sends"] += lag > interval
        spans = list(zip(_QUEUES, bins[:-1], bins[1:], strict=True))
        if config.get("ack_overlap"):
            # Source verification and the model now overlap. These are
            # independently measured queue sizes, not additive stage counts.
            spans[2] = ("awaiting_source", bins[2], bisect_right(ends, sent + row["source_ms"] / 1000))
        for key, start, stop in spans:
            if start != stop:
                deltas[start][key] += 1
                deltas[stop][key] -= 1
        values = (capacity_check._flow(row) if flow else
                  (row["ack_ms"], row["model_ms"], row["journal_ms"], row["committed_ms"] - row["durable_ms"]))
        depth = row.get("depth")
        if depth is not None and (type(depth) is not int or depth < 0):
            raise ValueError("invalid model inbox size")
        ordered = row["ordered_commit_ms"] if "direct_delivery" in config else None
        yield (index, sent < epoch + 10, due_ms < 10_000,
               row["committed_ms"], row["planned_to_committed_ms"], ordered,
               lag, row["queue_ms"], depth, *values)

    counts = dict.fromkeys(_QUEUES, 0)
    windows = []
    for i, delta in enumerate(deltas[:-1], 1):
        for key in counts:
            counts[key] += delta[key]
        if min(counts.values()) < 0:
            raise ValueError("noncausal stage clocks")
        windows.append(dict(end_s=i * 10, planned=delta["planned"], late_sends=delta["late_sends"], **counts))
    info.append(dict(run=lane["run"], batches=dict(batches), last_second_max_lag_ms=tail_lag,
                     model_busy_s=busy, model_busy_fraction=busy / seconds,
                     first_10s_busy_fraction=cold_busy / 10, windows_10s=windows))


def _cohort(db, where, lanes, stages, interval):
    def metrics(index=None):
        clause, args = (where, ()) if index is None else (where + " AND lane=?", (index,))
        n, slow, late, peak, ordered, depth = db.execute(
            f"""SELECT count(*),sum(decision>=100),sum(lag>?),max(lag),count(ordered),max(depth)
                FROM samples WHERE {clause}""", (interval, *args)).fetchone()
        p50, p95, p99 = _quantiles(db, clause, args, "decision", n, (.50, .95, .99))
        return dict(rows=n, slow=slow or 0, p50_ms=p50, p95_ms=p95, p99_ms=p99,
                    planned_p95_ms=_quantiles(db, clause, args, "planned", n)[0],
                    ordered_p95_ms=_quantiles(db, clause, args, "ordered", n)[0] if ordered == n else None,
                    lag_p95_ms=_quantiles(db, clause, args, "lag", n)[0], lag_max_ms=peak,
                    late_sends=late or 0, queue_p95_ms=_quantiles(db, clause, args, "queue", n)[0],
                    max_sampled_inbox=depth)

    total = metrics()
    runs = [dict(run=lane["run"], **metrics(i)) for i, lane in enumerate(lanes)]
    worst = max((r["p95_ms"] for r in runs), default=None) if all(r["rows"] for r in runs) else None
    percentiles = {name: _quantiles(db, where, (), f"v{i}", total["rows"])[0]
                   for i, name in enumerate(stages)}
    return dict(**total, runs=runs, worst_lane_p95_ms=worst, stages_p95_ms=percentiles,
                latency_ok=worst is not None and max(worst, total["p95_ms"]) < 100)


def _growing(windows, key):
    # Exclude the initial fill from zero. A burst that was later drained does
    # not count. Look for three successive increases still outstanding at end.
    values = [w[key] for w in windows]
    return (len(values) >= 4 and values[-1] > values[0]
            and values[-4] < values[-3] < values[-2] < values[-1])


def _stops(capacity, cohorts, info, common, interval):
    reasons = []
    if capacity["status"] != "following":
        reasons.append("ladder_overloaded")
    if not common:
        reasons.append("unverified_common_epoch")
    if not capacity["final_window"]:
        reasons.append("missing_final_clock")
    for name, cohort in cohorts.items():
        if not cohort["latency_ok"]:
            reasons.append(f"{name}:committed_p95_or_missing_lane")
    for lane in info:
        if lane["last_second_max_lag_ms"] > interval:
            reasons.append(f"{lane['run']}:late_tail")
        consecutive = 0
        for window in lane["windows_10s"]:
            consecutive = consecutive + 1 if 20 * window["late_sends"] > window["planned"] else 0
            if consecutive == 3:
                reasons.append(f"{lane['run']}:sustained_lag")
                break
        for key in _QUEUES:
            if _growing(lane["windows_10s"], key):
                reasons.append(f"{lane['run']}:growing_{key}")
    windows = capacity["windows_10s"]
    if len(windows) < 6 or any(w["pending_audit"] is None for w in windows):
        reasons.append("missing_online_audit")
    for key in ("in_flight", "pending_business", "pending_flink", "pending_audit"):
        if windows and all(w[key] is not None for w in windows) and _growing(windows, key):
            reasons.append("growing_" + key)
    return reasons


def _measure(path, report, capacity):
    lanes, config = report["lanes"], report["config"]
    flow = "source_to_commit" in capacity
    stages = capacity_check._FLOW if flow else _BASIC
    if flow and config.get("ack_overlap"):
        stages = capacity_check._OVERLAP_FLOW
    info = []
    with ExitStack() as stack:
        db = stack.enter_context(closing(_scratch()))
        columns = ["lane", "cold", "planned_cold", "decision", "planned", "ordered", "lag", "queue", "depth"]
        columns.extend(f"v{i}" for i in range(len(stages)))
        db.execute("CREATE TABLE samples(" + ",".join(columns) + ")")
        insert = "INSERT INTO samples VALUES(" + ",".join("?" for _ in columns) + ")"
        # Legacy manifests did not persist the dispatch barrier. Reconstruct
        # their schedule for diagnostics only, and prohibit promotion.
        streams, origins = [], []
        reported = [lane["phases"][0].get("send_epoch") for lane in lanes]
        for lane, epoch in zip(lanes, reported, strict=True):
            rows = stack.enter_context(closing(_records(path, lane, lane["planned"])))
            first = next(rows)
            if epoch is None:
                epoch = first["sent"] - (first["schedule_lag_ms"] + lane["phases"][0]["offset_ms"]) / 1000
            if not capacity_check._nonnegative(epoch):
                raise ValueError("invalid send epoch")
            origins.append(epoch)
            streams.append(chain((first,), rows))
        epoch = min(origins)
        common = all(t == epoch for t in reported)
        for i, (lane, rows, origin) in enumerate(zip(lanes, streams, origins, strict=True)):
            db.executemany(insert, _scan(rows, i, lane, config, origin, epoch, flow, info))
        db.execute("CREATE INDEX by_lane ON samples(lane)")
        cohorts = {name: _cohort(db, where, lanes, stages, config["interval_ms"])
                   for name, where in _COHORTS.items()}
    for key in ("rows", "slow", "p50_ms", "p95_ms", "p99_ms", "worst_lane_p95_ms"):
        if cohorts["all"][key] != capacity["business_committed"][key]:
            raise ValueError("inconsistent receipt metrics")
    reasons = _stops(capacity, cohorts, info, common, config["interval_ms"])
    return dict(status=capacity["status"], send_epoch=epoch, common_send_epoch=common,
                cohorts=cohorts, lanes=info, stop_reasons=reasons, can_increase=not reasons,
                **{k: capacity[k] for k in ("target_per_s", "arrival_per_s", "windows_10s",
                                            "error_rate", "cpu", "with_startup", "final_window")})


def analyze(path, *, capacity=None):
    """Optionally reuse a trusted, just-computed p4_capacity.analyze(path) result."""
    path = Path(path)
    result = dict(path=str(path), status="incomplete", can_increase=False,
                  stop_reasons=["invalid_evidence"], p4_closed=False)
    try:
        if capacity is None:
            capacity = capacity_check.analyze(path)
        status = capacity["status"]
        if status not in ("following", "overloaded"):
            return dict(result, status=status, stop_reasons=[capacity.get("reason", status)])
        if path.is_symlink() or not path.is_file() or path.stat().st_nlink != 1:
            raise ValueError("invalid report path")
        with path.open("rb") as stream:
            raw = stream.read(8 * 1024 * 1024 + 1)
        if len(raw) > 8 * 1024 * 1024 or sha256(raw).hexdigest() != capacity["report_sha256"]:
            raise ValueError("mismatched report")
        result["report_sha256"] = capacity["report_sha256"]
        if not capacity["business_committed"]:
            return dict(result, status="unsupported_commit", stop_reasons=["no_committed_subscription"])
        report = json.loads(raw.decode("utf-8-sig"), object_pairs_hook=_unique)
        result.update(_measure(path, report, capacity))
    except (OSError, ValueError, TypeError, AttributeError, KeyError, IndexError, ArithmeticError,
            RecursionError, StopIteration, sqlite3.Error) as exc:
        result["reason"] = f"invalid_evidence:{type(exc).__name__}"
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("reports", nargs="+", type=Path)
    steps = [analyze(path) for path in parser.parse_args(argv).reports]
    print(json.dumps(dict(p4_closed=False, steps=steps, definitions=dict(
        status="original PREVIEW ladder scheduling only; can_increase checks one trial only",
        cohorts="raw COMMITTED by actual dispatch before/after epoch+10s; planned_first_10s by due time",
        ordered="release after all required receipts, separate from raw COMMITTED",
        late_sends="lag greater than burst interval; >5% of planned rows for three consecutive bins stops ramp",
        windows="aggregate from first actual send, lane queues from epoch; outstanding rows, not broker lag",
        growing="last three complete intervals increasing and above first boundary",
        busy="model batch wall time clipped to planned duration per lane; not CPU utilization")),
        indent=2, allow_nan=False))
    if any(s["status"] not in ("following", "overloaded") for s in steps):
        raise SystemExit(2)


if __name__ == "__main__":
    main()
