"""Offline load-step audit for p4_realtime report.json files. No network access."""
from __future__ import annotations

import argparse
from collections import defaultdict
from hashlib import sha256
import json
from math import ceil, isclose, isfinite
from pathlib import Path
import re


MIN_SECONDS = 60
MIN_RATIO = 0.98
TARGET_MS = 100


def _number(value):
    return type(value) in (float, int) and isfinite(value)


def _digest(value):
    return isinstance(value, str) and bool(re.fullmatch("[a-f0-9]{64}", value))


def _percentile(values, q):
    if not values:
        return None
    values = sorted(values)
    i = (len(values) - 1) * q
    return values[int(i)] + (values[ceil(i)] - values[int(i)]) * (i - int(i))


def _windows(first, rows):
    """First 60 s from the common first send. Do not drop cold or late samples."""
    windows = [dict(start_s=i * 10, sent=0, visible=0, slow=0) for i in range(6)]
    count = slow = 0
    peak = planned_peak = last = None
    for sent, visible, latency, planned in rows:
        count += 1
        slow += latency >= TARGET_MS
        last = sent if last is None else max(last, sent)
        peak = latency if peak is None else max(peak, latency)
        planned_peak = planned if planned_peak is None else max(planned_peak, planned)
        if sent < first + 60:
            window = windows[int((sent - first) // 10)]
            window["sent"] += 1
            window["slow"] += latency >= TARGET_MS
        if visible < first + 60:
            windows[int((visible - first) // 10)]["visible"] += 1
    pending = 0
    for window in windows:
        pending += window["sent"] - window["visible"]
        window["outstanding"] = pending
    cold = windows[0]
    rate = sum(w["visible"] for w in windows) / 60 if last is not None and last >= first + 60 else None
    return dict(slow_count=slow, slow_fraction=slow / count if count else None,
                max_ms=peak, planned_to_visible_max_ms=planned_peak, windows_10s=windows,
                first_10s_sent=cold["sent"], first_10s_slow=cold["slow"],
                first_10s_slow_fraction=cold["slow"] / cold["sent"] if cold["sent"] else None,
                first_60s_visible_per_s=rate)


def _traffic(rows, verified, burst):
    sent = sorted(row["sent"] for row in rows if _number(row.get("sent")))
    visible = sorted(row["visible"] for row in rows if _number(row.get("visible")))
    latency = [r["input_to_visible_ms"] for r in rows
               if _number(r.get("visible")) and _number(r.get("sent")) and _number(r.get("input_to_visible_ms"))]
    planned = [r["input_to_visible_ms"] + r["schedule_lag_ms"] for r in rows
               if all(_number(r.get(k)) for k in ("visible", "sent", "input_to_visible_ms", "schedule_lag_ms"))]
    span = sent[-1] - sent[0] if sent else 0
    elapsed = max(sent[-1], visible[-1]) - sent[0] if sent and visible else 0
    # Simultaneous sends precede receipts for a conservative combined peak.
    peak = received = 0
    for count, when in enumerate(sent, 1):
        while received < len(visible) and visible[received] < when:
            received += 1
        peak = max(peak, count - received)
    return dict(sent=len(sent), visible=len(visible), verified=verified, span_s=span, elapsed_s=elapsed,
                arrival_per_s=max(0, len(sent) - burst) / span if span else None,
                visible_per_s=len(visible) / elapsed if elapsed > 0 else None,
                backlog_max=peak, backlog_final=len(sent) - len(visible),
                p50_ms=_percentile(latency, .50), p95_ms=_percentile(latency, .95),
                p99_ms=_percentile(latency, .99),
                planned_to_visible_p95_ms=_percentile(planned, .95),
                under_100_fraction=sum(x < TARGET_MS for x in latency) / len(sent) if sent else None,
                error_rate=(len(sent) - verified) / len(sent) if sent else None)


def _terminal(lane, n):
    phases = lane.get("phases", [])
    if len(phases) != 1:
        return False
    phase, seal = phases[0], lane.get("seal", {})
    checks = phase.get("checkpoints", {})
    parts = phase.get("partition_quotes", {})
    targets = phase.get("input_target", {})
    tails = phase.get("tails", {})
    topic = f"marketlens.rt.{lane.get('run')}.inc-partitioned-"
    # Transaction commit markers consume physical offsets in the out topic.
    # The input and marker-free preview tails must match exactly.
    return bool(
        seal.get("complete") is True and seal.get("kind") == "final"
        and seal.get("run_id") == lane.get("run") and seal.get("day") == lane.get("day")
        and seal.get("accepted_quotes") == n and seal.get("duplicates") == seal.get("late") == 0
        and parts and seal.get("partition_count") == len(parts)
        and set(parts) == {str(i) for i in range(len(parts))}
        and all(type(v) is int and v >= 0 for v in parts.values()) and sum(parts.values()) == n
        and phase.get("matched") == n and phase.get("backlog_final") == 0
        and checks.get("completed", 0) > 0 and checks.get("failed") == 0
        and _number(phase.get("final_checkpoint_ms"))
        and _number(phase.get("segmented_audit_ms" if "sample_archive" in lane else "scalar_audit_ms"))
        and phase.get("savepoint") and tails.get(topic + "preview") == n + 1 and tails.get(topic + "out", 0) >= n + 1
        and targets == phase.get("input_committed") == {p: count + 2 for p, count in parts.items()}
        and all(tails.get(topic + "in" + (":" + p if p != "0" else "")) == v for p, v in targets.items())
        and _digest(lane.get("final_sha256")) and _number(lane.get("final_from_first_ms"))
        and phase.get("audit_digest", lane["final_sha256"]) == lane["final_sha256"]
    )


def _schedule(lanes, burst, interval):
    lags, early, late, end = [], [], [], []
    for lane in lanes:
        n = lane.get("planned", 0)
        width = ceil(n / burst / 10) * burst
        for i, row in enumerate(lane.get("samples", [])):
            lag = row.get("schedule_lag_ms")
            if _number(lag):
                lags.append(lag)
                if i < width:
                    early.append(lag)
                if i >= n - width:
                    late.append(lag)
                if i >= n - ceil(1000 / interval) * burst:
                    end.append(lag)
    first, last = _percentile(early, .95), _percentile(late, .95)
    return dict(lag_p95_ms=_percentile(lags, .95), lag_max_ms=max(lags, default=None),
                first_p95_lag_ms=first, last_p95_lag_ms=last,
                lag_growth_ms=last - first if early and late else None, last_second_max_lag_ms=max(end, default=None))


def _lane(lane, config):
    burst, interval = config["burst"], config["interval_ms"]
    rows = lane.get("samples", [])
    n = lane.get("planned", 0)
    metrics = _traffic(rows, lane.get("verified", 0), burst)
    schedule = _schedule([lane], burst, interval)
    reasons = []
    if n != (config["seconds"] * 1000 // interval + 2) * burst or len(rows) != n or metrics["verified"] != n:
        reasons.append("count")
    if (not rows or any(
            r.get("seq") != i + 1 or not all(_number(r.get(k)) for k in (
                "sent", "durable", "visible", "input_to_visible_ms", "transaction_ms", "schedule_lag_ms"))
            or not r["sent"] <= r["durable"] <= r["visible"]
            or not isclose(r["input_to_visible_ms"], (r["visible"] - r["sent"]) * 1000, abs_tol=1e-5)
            or (i and (r["sent"] < rows[i-1]["sent"] or r["visible"] < rows[i-1]["visible"]))
            for i, r in enumerate(rows))):
        reasons.append("samples")
    elif any(not isclose((r["sent"] - rows[0]["sent"]) * 1000 - (i // burst) * interval,
                         r["schedule_lag_ms"] - rows[0]["schedule_lag_ms"], abs_tol=1e-4)
             for i, r in enumerate(rows)):
        reasons.append("schedule")
    return _finish_lane(lane, config, metrics, schedule, reasons, rows[0].get("sent") if rows else None)


def _startup(phase, prime, first):
    if not prime:
        return not any(key in phase for key in ("seed_prime_offsets", "seed_prime_ms", "seed_prime_at"))
    offsets = phase.get("seed_prime_offsets")
    started, ready, elapsed = (phase.get(k) for k in ("phase_start", "seed_prime_at", "seed_prime_ms"))
    return (isinstance(offsets, dict) and offsets.keys() == phase["partition_quotes"].keys()
            and all(type(v) is int and v == 1 for v in offsets.values())
            and all(_number(x) for x in (started, ready, elapsed, first))
            and started <= ready <= first and 0 <= elapsed <= (ready - started) * 1000 + 1e-5)


def _finish_lane(lane, config, metrics, schedule, reasons, first):
    n, interval = lane.get("planned", 0), config["interval_ms"]
    target = config["burst"] * 1000 / interval
    if not _terminal(lane, n):
        reasons.append("terminal")
    elif not _startup(lane["phases"][0], config.get("prime", False), first):
        reasons.append("prime")
    if not _digest(lane.get("input_sha256")) or not lane.get("history"):
        reasons.append("input")
    follows = (not reasons and metrics["span_s"] >= MIN_SECONDS and metrics["backlog_final"] == 0
               and metrics["visible_per_s"] >= MIN_RATIO * target
               and schedule["last_second_max_lag_ms"] <= interval and schedule["lag_growth_ms"] <= interval)
    return dict(run=lane.get("run"), day=lane.get("day"), planned=n, target_per_s=target, **metrics, **schedule,
                visible_to_target=metrics["visible_per_s"] / target if metrics["visible_per_s"] is not None else None,
                follows=follows, latency_ok=not reasons and metrics["p95_ms"] < TARGET_MS, invalid=reasons)


def _workers(lanes, model):
    """Do not credit parallelism based solely on a requested process count."""
    pids = set()
    for lane in lanes:
        phases = lane.get("phases", [])
        if len(phases) != 1:
            return False
        worker = phases[0].get("model_worker", {})
        if not isinstance(worker, dict) or worker.get("mode", "thread") != model:
            return False
        if model == "thread":
            continue
        pid = worker.get("pid")
        if (type(pid) is not int or pid <= 0 or pid in pids or worker.get("exitcode") != 0
                or any(type(worker.get(k)) is not int or worker[k] <= 0
                       for k in ("input_bytes", "result_bytes", "batches"))
                or not ceil(lane["planned"] / 8) <= worker["batches"] <= lane["planned"]):
            return False
        pids.add(pid)
    return True


def _auditors(lanes, audit, restore=False):
    if audit == "thread":
        return all("audit_worker" not in phase for lane in lanes for phase in lane.get("phases", []))
    if restore and len(lanes) != 1:
        return False
    pids = set()
    for lane in lanes:
        n, phases = lane.get("planned"), lane.get("phases", [])
        if type(n) is not int or n <= 0 or n != lane.get("verified") or len(phases) != (2 if restore else 1):
            return False
        for i, phase in enumerate(phases):
            worker = phase.get("audit_worker")
            if not isinstance(worker, dict):
                return False
            # After restore the scalar worker replays the full prefix, not just
            # the new suffix. The earlier prefix has its own proof, never FINAL.
            prefix = restore and i == 0
            digest = phase.get("audit_digest") if prefix else lane.get("final_sha256")
            pid = worker.get("pid")
            elapsed, startup = worker.get("elapsed_ms"), worker.get("startup_ms", 0)
            if (type(pid) is not int or pid <= 0 or pid in pids
                    or type(worker.get("exitcode")) is not int or worker["exitcode"] != 0
                    or type(worker.get("rows")) is not int or worker["rows"] != (n // 2 if prefix else n)
                    or not _digest(digest) or worker.get("digest") != digest
                    or phase.get("audit_digest", digest) != digest
                    or not _number(worker.get("cpu_s")) or worker["cpu_s"] < 0
                    or not _number(elapsed) or elapsed <= 0 or not _number(startup) or not 0 <= startup <= elapsed
                    or not _number(phase.get("segmented_audit_ms")) or elapsed > phase["segmented_audit_ms"]):
                return False
            pids.add(pid)
    return all(phase.get("model_worker", {}).get("pid") not in pids
               for lane in lanes for phase in lane["phases"])


def _lane_workers(report, lanes, isolation, model, *, restore=False):
    """All roles use one PID namespace. A resumed lane retains its process,
    but both model and audit processes must be fresh for each phase.
    """
    if isolation == "shared":
        return "coordinator_pid" not in report and all("lane_worker" not in lane for lane in lanes)
    coordinator = report.get("coordinator_pid")
    if type(coordinator) is not int or coordinator <= 0 or (restore and len(lanes) != 1):
        return False
    pids = {coordinator}
    for index, lane in enumerate(lanes):
        worker = lane.get("lane_worker")
        if (not isinstance(worker, dict)
                or type(worker.get("port")) is not int or worker["port"] != 8100 + index
                or not _number(worker.get("cpu_s")) or worker["cpu_s"] < 0
                or type(worker.get("peak_rss_kib")) is not int or worker["peak_rss_kib"] <= 0):
            return False
        phases = lane.get("phases", [])
        if len(phases) != (2 if restore else 1):
            return False
        processes = [worker]
        for phase in phases:
            inference = phase.get("model_worker")
            if not isinstance(inference, dict) or inference.get("mode") != model:
                return False
            processes.extend((inference, phase.get("audit_worker")))
        for process in processes:
            if (not isinstance(process, dict) or type(process.get("pid")) is not int
                    or process["pid"] <= 0 or process["pid"] in pids
                    or type(process.get("exitcode")) is not int or process["exitcode"] != 0):
                return False
            pids.add(process["pid"])
    return True


def step(report, path=None):
    config, lanes = report["config"], report.get("lanes", [])
    journal = config.get("journal", "inline")
    if journal not in ("inline", "worker"):
        raise ValueError("unknown Journal policy")
    audit = config.get("audit", "thread")
    prime = config.get("prime", False)
    isolation = config.get("isolation", "shared")
    model = config.get("model", "thread")
    if isolation not in ("shared", "process") or isolation == "process" and (
            config.get("storage") != "stream" or journal != "worker"
            or model not in ("pipe", "shm") or audit != "process"):
        raise ValueError("invalid lane isolation policy")
    if (audit not in ("thread", "process") or audit == "process" and config.get("storage") != "stream"
            or type(prime) is not bool or prime and config.get("restore")):
        raise ValueError("invalid audit or startup policy")
    if config.get("restore"):
        return dict(status="excluded_recovery", journal=journal, isolation=isolation,
                    complete=report.get("complete") is True and not report.get("error")
                    and _lane_workers(report, lanes, isolation, model, restore=True)
                    and _auditors(lanes, audit, restore=True))
    count = config.get("runs", 2)
    if type(count) is not int or count not in (2, 4, 8):
        raise ValueError("expected 2, 4 or 8 runs")
    if model not in ("thread", "pipe", "shm"):
        raise ValueError("unknown model policy")
    interval, burst = config["interval_ms"], config["burst"]
    if any(type(x) is not int or x <= 0 for x in (interval, burst, config["seconds"])):
        raise ValueError("invalid pacing")
    storage = config.get("storage", "memory")
    batch = config.get("kafka_batch", 1)
    merge, wait = config.get("merge_rows", 0), config.get("merge_ms", 0)
    if (storage not in ("memory", "stream") or type(batch) is not int or not 1 <= batch <= 32
            or type(merge) is not int or merge != 0 and not 8 <= merge <= 64
            or not _number(wait) or not 0 <= wait <= 5 or not merge and wait
            or type(config.get("stagger", False)) is not bool):
        raise ValueError("invalid storage, batch, merge or pacing policy")
    if storage == "stream":
        if __package__:
            from .p4_stream_ladder import stream_metrics
        else:
            from p4_stream_ladder import stream_metrics
        audited, metrics, schedule, bounds = stream_metrics(path, report, windows=_windows)
        runs = [_finish_lane(lane, config, *values, first)
                for lane, values, (first, _) in zip(lanes, audited, bounds, strict=True)]
    else:
        if any("sample_archive" in lane for lane in lanes):
            raise ValueError("unexpected archive in memory report")
        runs = [_lane(lane, config) for lane in lanes]
        rows = [r for lane in lanes for r in lane.get("samples", [])]
        metrics = _traffic(rows, sum(r["verified"] for r in runs), burst * len(runs))
        first = min((r["sent"] for r in rows if _number(r.get("sent"))), default=None)
        metrics.update(_windows(first, (
            (r["sent"], r["visible"], r["input_to_visible_ms"], r["input_to_visible_ms"] + r["schedule_lag_ms"])
            for r in rows if all(_number(r.get(k)) for k in ("sent", "visible", "input_to_visible_ms", "schedule_lag_ms"))
            and r["sent"] <= r["visible"])))
        schedule = _schedule(lanes, burst, interval)
    target = burst * count * 1000 / interval
    days = [r["day"] for r in runs]
    valid = (report.get("complete") is True and not report.get("error") and len(runs) == count
             and config.get("base_url") == "http://gateway:8080" and report.get("checkpoint_ms") == 5000
             and all(days) and days[0] != days[1] and days == days[:2] * (count // 2)
             and len({r["run"] for r in runs}) == count and all(r["run"] and not r["invalid"] for r in runs)
             and _lane_workers(report, lanes, isolation, model) and _workers(lanes, model) and _auditors(lanes, audit)
             and all(metrics[k] == report.get(k) for k in ("sent", "visible", "verified"))
             and report.get("failed_or_unverified") == report.get("error_rate") == 0)
    overlap = None
    if valid:
        if storage == "memory":
            bounds = [(l["samples"][0]["sent"], l["samples"][-1]["sent"]) for l in lanes]
        overlap = min(last for _, last in bounds) - max(first for first, _ in bounds)
        valid = config["seconds"] >= MIN_SECONDS and overlap >= MIN_SECONDS
    follows = (valid and all(r["follows"] for r in runs) and metrics["visible_per_s"] >= target * MIN_RATIO
               and schedule["lag_growth_ms"] <= interval)
    latency_ok = valid and all(r["latency_ok"] for r in runs) and metrics["p95_ms"] < TARGET_MS
    status = "incomplete" if not valid else "overloaded" if not follows else "following"
    if not valid:
        metrics["first_60s_visible_per_s"] = None
    return dict(status=status, config=config, journal=journal, model=model, isolation=isolation, run_count=count,
                overlap_s=overlap, target_per_s=target,
                planned=sum(r["planned"] for r in runs),
                visible_to_target=metrics["visible_per_s"] / target if metrics["visible_per_s"] is not None else None,
                follows=follows, latency_ok=latency_ok, error=report.get("error"), runs=runs, **metrics, **schedule)


_COMPARISONS = {"journal": "comparison", "model": "model_comparison", "repeat": "repeat_comparison",
                "storage": "storage_comparison", "merge": "merge_comparison",
                "audit": "audit_comparison", "prime": "prime_comparison",
                "isolation": "isolation_comparison",
                "kafka_batch": "kafka_batch_comparison", "stagger": "stagger_comparison"}


def _collect(groups, report, result):
    # Old drivers did not write the default policies. Vary exactly one policy
    # at a time, keeping load, parallelism, history and input identical.
    config = dict(result["config"], journal=result["journal"], model=result["model"], runs=result["run_count"])
    config.setdefault("storage", "memory")
    config.setdefault("kafka_batch", 1)
    config.setdefault("stagger", False)
    config.setdefault("audit", "thread")
    config.setdefault("prime", False)
    config.setdefault("isolation", "shared")
    config["merge"] = (config.pop("merge_rows", 0), float(config.pop("merge_ms", 0)))
    code, jar = report.get("code"), report.get("jar_sha256")
    provenance = code and all(map(_digest, code.values())) and _digest(jar)
    for run, lane in zip(result["runs"], report["lanes"], strict=True):
        digest = lane.get("result_sha256")
        if not provenance or not _digest(digest):
            for field in _COMPARISONS.values():
                run[field] = "missing_provenance_or_digest"
            continue
        for dimension, field in _COMPARISONS.items():
            fixed = config.copy()
            mode = run["run"] if dimension == "repeat" else fixed.pop(dimension)
            identity = [code, jar, report.get("base"), fixed, lane["day"], lane["history"], lane["input_sha256"]]
            key = sha256(json.dumps(identity, sort_keys=True).encode()).hexdigest()
            groups[dimension][key][mode].append((run, digest))
            run[field] = "unpaired"


def _compare(groups, conflicts):
    compared = dict.fromkeys(_COMPARISONS, 0)
    for dimension, field in _COMPARISONS.items():
        for key, modes in groups[dimension].items():
            if len(modes) < 2:
                continue
            compared[dimension] += 1
            items = [(run, digest) for members in modes.values() for run, digest in members]
            same = len({digest for _, digest in items}) == 1
            for run, _ in items:
                run[field] = "matched" if same else "conflict"
            if not same:
                conflicts.append(dict(key=key, dimension=dimension, error="result_sha256 mismatch",
                                      runs={r["run"]: d for r, d in items},
                                      members=[dict(mode=mode, run=r["run"], result_sha256=d)
                                               for mode, members in modes.items() for r, d in members]))
    return compared


def summarize(paths):
    steps, conflicts = [], []
    groups = {name: defaultdict(lambda: defaultdict(list)) for name in _COMPARISONS}
    for path in paths:
        path = Path(path)
        if path.is_symlink() or not path.is_file() or path.stat().st_nlink != 1:
            raise ValueError("expected a regular report file")
        with path.open(encoding="utf-8-sig") as stream:
            report = json.load(stream)
        result = step(report, path)
        steps.append(dict(path=str(path), **result))
        if result["status"] in ("excluded_recovery", "incomplete"):
            continue
        _collect(groups, report, result)
    compared = _compare(groups, conflicts)
    return dict(scope="PREVIEW only", p4_closed=False, compared_groups=compared["journal"],
                **{key + "_compared_groups": n for key, n in compared.items() if key != "journal"},
                conflicts=conflicts,
                criteria=dict(min_paired_seconds=MIN_SECONDS, min_visible_to_target=MIN_RATIO,
                              arrival="first send to last send excluding first burst from count",
                              visible="first send to last WS including drain",
                              lag="last planned second max and last vs first 10% p95 growth <= interval",
                              latency="each run and combined p95 < 100ms",
                              windows="six 10s intervals from first send, slow (>=100ms) by send, visible by receipt",
                              error_rate="sent minus verified divided by sent"),
                steps=steps)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("reports", nargs="+", type=Path)
    args = parser.parse_args(argv)
    try:
        report = summarize(args.reports)
        print(json.dumps(report, indent=2, allow_nan=False))
    except (OSError, ValueError, KeyError, TypeError, AttributeError) as error:
        print(json.dumps(dict(error=str(error), p4_closed=False)))
        raise SystemExit(2) from error
    if report["conflicts"]:
        raise SystemExit(2)


if __name__ == "__main__":
    main()
