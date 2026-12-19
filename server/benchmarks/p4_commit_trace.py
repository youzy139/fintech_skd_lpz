"""Offline reconciliation of the private KafkaSource A/B logs with broker barriers."""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from datetime import datetime
import json
from pathlib import Path
import re

import numpy as np


def _offsets(vector):
    pairs = vector.split(",")
    if not all(re.fullmatch(r"[0-9]+:[0-9]+", item) for item in pairs):
        raise ValueError("invalid offset vector")
    result = {int(p): int(v) for p, v in (item.split(":") for item in pairs)}
    if len(result) != len(pairs) or not result.keys() <= set(range(7)):
        raise ValueError("duplicate or unexpected split")
    return result


def _events(lines):
    events = {}
    for line in lines:
        if "ML_COMMIT " not in line:
            continue
        kind, identity, vector, *fields = line.split("ML_COMMIT ", 1)[1].split()
        if not re.fullmatch(r"[a-f0-9]{32}/[01]/[0-9]+", identity):
            raise ValueError("invalid commit identity")
        run, reader, checkpoint = identity.split("/")
        event = events.setdefault(identity, dict(run=run, reader=int(reader), checkpoint=int(checkpoint),
                                                  offsets=_offsets(vector)))
        if event["offsets"] != _offsets(vector) or kind in event:
            raise ValueError("duplicate or conflicting commit event")
        if kind == "request":
            queued, returned, submitted, signal = fields
            start, exit_at, end = map(int, (queued, returned, submitted))
            if end < max(start, exit_at) or signal not in ("true", "false"):
                raise ValueError("invalid fetch trace")
            event.update(request=True, wake=signal == "true", queue_to_submit_ms=(end - start) / 1e6,
                         queue_to_fetch_exit_ms=(exit_at - start) / 1e6 if exit_at >= start else None,
                         exit_to_submit_ms=(end - exit_at) / 1e6 if exit_at >= start else None)
        elif kind == "callback":
            elapsed, stamp, status = fields
            if int(elapsed) < 0 or not stamp.endswith("Z"):
                raise ValueError("invalid callback clock")
            event.update(callback=True, status=status, submit_to_callback_ms=int(elapsed) / 1e6,
                         callback_at_ms=datetime.fromisoformat(stamp).timestamp() * 1000)
        else:
            raise ValueError("unknown commit record")
    if any("request" not in item for item in events.values()):
        raise ValueError("missing commit request")
    return list(events.values())


def _match(records, target, barrier_ns):
    """First successful checkpoint with the exact full vector, never a sum of unrelated checkpoints."""
    checkpoints = defaultdict(list)
    for event in records:
        if event.get("status") == "ok":
            checkpoints[event["checkpoint"]].append(event)
    for checkpoint, pair in sorted(checkpoints.items()):
        if len(pair) != 2 or {r["reader"] for r in pair} != {0, 1}:
            continue
        left, right = (r["offsets"] for r in pair)
        if left.keys() & right.keys() or left | right != target:
            continue
        # A later Savepoint can re-submit the same offsets. Its request cannot
        # explain a barrier that was already satisfied before submission.
        if any(r["callback_at_ms"] - r["submit_to_callback_ms"] > barrier_ns / 1e6 for r in pair):
            continue
        # Broker visibility can precede callback dispatch. Keep the signed delta.
        delta = barrier_ns / 1e6 - max(r["callback_at_ms"] for r in pair)
        return dict(checkpoint=checkpoint, readers=pair, last_callback_to_barrier_ms=delta)
    raise ValueError("no matching successful checkpoint for the broker vector")


def _stats(values):
    observed = [v for v in values if v is not None]
    if not observed:
        return dict(count=0)
    return dict(count=len(observed), **dict(zip(("min", "p50", "p95", "p99", "max"),
                                              np.percentile(observed, [0, 50, 95, 99, 100]).tolist())))


def reconcile(report, lines):
    mode = report["config"]["source_commit"]
    if (mode not in ("trace", "wake") or not report["complete"] or report["error_rate"]
            or report["checkpoint_ms"] != 5000 or len(report["lanes"]) != report["config"]["runs"]):
        raise ValueError("requires a complete instrumented experiment")
    events = _events(lines)
    if {row["run"] for row in events} != {lane["run"] for lane in report["lanes"]}:
        raise ValueError("task logs do not match this experiment")
    if mode == "trace" and any(row["wake"] for row in events):
        raise ValueError("unexpected wakeup on control path")
    barriers = defaultdict(list)
    for lane in report["lanes"]:
        records = [row for row in events if row["run"] == lane["run"]]
        if not lane["phases"] or mode == "wake" and not any(row["wake"] for row in records):
            raise ValueError("missing reader activity")
        for index, phase in enumerate(lane["phases"]):
            if phase["checkpoints"]["failed"] or not phase["savepoint"]:
                raise ValueError("missing final Flink proof")
            if (index == 0 and report["config"].get("warmup", False)) != ("seed_ready_offsets" in phase):
                raise ValueError("missing or unexpected warmup evidence")
            if "seed_ready_offsets" in phase:
                target = dict.fromkeys(range(7), 1)
                if phase["seed_ready_offsets"] != {str(k): 1 for k in target}:
                    raise ValueError("unexpected seed vector")
                barriers["seed"].append(_match(records, target, phase["seed_barrier_ns"]))
            for kind, stage in (("post_seal", phase.get("post_seal_barrier")), ("end", phase)):
                if not stage:
                    continue
                target = {int(k): v for k, v in stage["input_target"].items()}
                if (target.keys() != set(range(7)) or any(type(v) is not int or v <= 0 for v in target.values())
                        or stage["input_committed"] != stage["input_target"]
                        or stage["offset_polls"][-1]["remaining"] != [0] * 7):
                    raise ValueError("missing committed broker vector")
                matched = _match(records, target, stage["offset_barrier_ns"])
                if "seal_checkpoint" in stage:
                    requested = stage["seal_checkpoint"]["checkpoint_id"]
                    # Distinguish a periodic checkpoint that covered the same
                    # prefix before us. The requested ID itself must match too.
                    pair = _match([r for r in records if r["checkpoint"] == requested], target,
                                  stage["seal_checkpoint"]["barrier_checked_ns"])
                    pair.update(run=lane["run"], first=matched["checkpoint"],
                                attribution=stage["seal_checkpoint"]["attribution"])
                    if pair["attribution"] == "target_only" and pair["first"] != requested:
                        raise ValueError("conflicting seal checkpoint attribution")
                    barriers["requested"].append(pair)
                barriers[kind].append(matched)
    summary = {}
    for kind, group in barriers.items():
        readers = [r for pair in group for r in pair["readers"]]
        summary[kind] = {key: _stats(r[key] for r in readers) for key in (
            "queue_to_fetch_exit_ms", "exit_to_submit_ms", "queue_to_submit_ms", "submit_to_callback_ms")}
        summary[kind].update(wake_calls=sum(r["wake"] for r in readers),
                             last_callback_to_barrier_ms=_stats(r["last_callback_to_barrier_ms"] for r in group))
    return dict(mode=mode, total_requests=len(events), callback_status=Counter(
        row.get("status", "unobserved") for row in events), summary=summary, barriers=barriers, events=events)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report", type=Path)
    parser.add_argument("task_log", type=Path)
    args = parser.parse_args()
    with args.task_log.open(encoding="utf-8", errors="replace") as lines:
        result = reconcile(json.loads(args.report.read_bytes()), lines)
    print(json.dumps(result, allow_nan=False, indent=2))


if __name__ == "__main__":
    main()
