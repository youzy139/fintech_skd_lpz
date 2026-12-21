"""Offline load-step audit for p4_realtime report.json files. No network access."""
from __future__ import annotations

import argparse
from collections import defaultdict
from hashlib import file_digest, sha256
import json
from math import ceil, isclose, isfinite
from pathlib import Path
import re

if __package__:
    from .adaptive_batch import validate_p4_policy
    from .p4_audit_trace import verify_trace
else:
    from adaptive_batch import validate_p4_policy
    from p4_audit_trace import verify_trace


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


def _lane(lane, config, index=0):
    burst, interval = config["burst"], config["interval_ms"]
    rows = lane.get("samples", [])
    n = lane.get("planned", 0)
    metrics = _traffic(rows, lane.get("verified", 0), burst)
    schedule = _schedule([lane], burst, interval)
    reasons = []
    if n != (config["seconds"] * 1000 // interval + 2) * burst or len(rows) != n or metrics["verified"] != n:
        reasons.append("count")
    if "kafka_inflight" in config and rows:
        phase = (lane.get("phases") or [{}])[0]
        peak = phase.get("peak_inflight_groups")
        groups = ceil(burst / config.get("kafka_batch", 1)) * (n // burst)
        shift = interval * index / config.get("runs", 2) if config.get("stagger") else 0
        epoch = phase.get("send_epoch")
        if (type(peak) is not int or not 1 <= peak <= min(config["kafka_inflight"], groups)
                or phase.get("ingress_groups") != groups or phase.get("offset_ms") != shift
                or not all(_number(v) for v in (epoch, rows[0].get("sent"), rows[0].get("schedule_lag_ms")))
                or not isclose((rows[0]["sent"] - epoch) * 1000, shift + rows[0]["schedule_lag_ms"], abs_tol=1e-4)):
            reasons.append("ingress")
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
    # A pre-Savepoint prefix has no window seal, but still has seven seed receipts.
    parts = phase.get("partition_quotes", {str(i): 0 for i in range(7)})
    return (isinstance(offsets, dict) and offsets.keys() == parts.keys()
            and all(type(v) is int and v == 1 for v in offsets.values())
            and all(_number(x) for x in (started, ready, elapsed, first))
            and started <= ready <= first and 0 <= elapsed <= (ready - started) * 1000 + 1e-5)


def _warmup_proof(phase, enabled, source_ready=False):
    if source_ready:
        from .p4_source_ready import valid_proof
        if not valid_proof(phase):
            return False
    elif "admission" in phase:
        return False
    worker = phase.get("model_worker", {})
    if not isinstance(worker, dict) or worker.get("warmup_enabled", False) is not enabled:
        return False
    if not enabled:
        return (not any(k.startswith("seed_ready_") for k in phase)
                and not any(k.startswith("warmup_") and k != "warmup_enabled" for k in worker))
    batches, collections = worker.get("warmup_batches"), worker.get("warmup_gc_collections")
    cost, cpu, startup = (worker.get(k) for k in ("warmup_ms", "warmup_cpu_s", "startup_ms"))
    prime, ready, send = (phase.get(k) for k in ("seed_prime_at", "seed_ready_at", "send_epoch"))
    elapsed, polls, offsets = (phase.get(k) for k in ("seed_ready_ms", "seed_ready_polls", "seed_ready_offsets"))
    if source_ready:
        # Source processing is witnessed by the live aggregate gauge, not a group commit.
        gate = phase["admission"]
        ready = gate["ready_at"]
        elapsed, polls, offsets = (ready - gate["start"]) * 1000, gate["source_polls"], phase.get("seed_prime_offsets")
    return (batches == [8, 16] and all(type(n) is int for n in batches)
            and type(worker.get("warmup_fit_reused")) is bool
            and isinstance(collections, list) and len(collections) == 3
            and all(type(n) is int and n >= 0 for n in collections)
            and all(_number(n) and n >= 0 for n in (cost, cpu, startup, prime, ready, elapsed, send))
            and _startup(phase, True, ready)
            and 0 < cost <= startup <= (prime - phase["phase_start"]) * 1000 + 1e-5
            and ready <= send and elapsed <= (ready - prime) * 1000 + 1e-5
            and type(polls) is int and polls > 0
            and offsets == {str(i): 1 for i in range(7)} == phase["seed_prime_offsets"]
            and all(type(n) is int for n in offsets.values()))


def _finish_lane(lane, config, metrics, schedule, reasons, first):
    n, interval = lane.get("planned", 0), config["interval_ms"]
    target = config["burst"] * 1000 / interval
    if not _terminal(lane, n):
        reasons.append("terminal")
    elif not _startup(lane["phases"][0], config.get("prime", False), first):
        reasons.append("prime")
    elif not reasons and ("seal_to_final_ms" in lane or config.get("incremental_audit")):
        # Both timers must witness the same FINAL receipt, after the last PREVIEW.
        seal = lane["phases"][0].get("seal_start")
        tail = lane.get("seal_to_final_ms")
        if (not all(_number(t) for t in (first, seal, tail)) or tail < 0
                or seal < first + metrics["elapsed_s"]
                or not isclose(first + lane["final_from_first_ms"] / 1000,
                               seal + tail / 1000, rel_tol=0, abs_tol=1e-6)):
            reasons.append("final_clock")
    if not _digest(lane.get("input_sha256")) or not lane.get("history"):
        reasons.append("input")
    follows = (not reasons and metrics["span_s"] >= MIN_SECONDS and metrics["backlog_final"] == 0
               and metrics["visible_per_s"] >= MIN_RATIO * target
               and schedule["last_second_max_lag_ms"] <= interval and schedule["lag_growth_ms"] <= interval)
    return dict(run=lane.get("run"), day=lane.get("day"), planned=n, target_per_s=target, **metrics, **schedule,
                visible_to_target=metrics["visible_per_s"] / target if metrics["visible_per_s"] is not None else None,
                follows=follows, latency_ok=not reasons and metrics["p95_ms"] < TARGET_MS, invalid=reasons)


def _workers(lanes, model, batch_limit=8):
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
                or not ceil(lane["planned"] / batch_limit) <= worker["batches"] <= lane["planned"]):
            return False
        pids.add(pid)
    return True


def _incremental_proof(phase, worker, replayed, prefix, tail_ms, *, wal=False):
    """Tie the live scalar pass to the same full-prefix digest as the final reread."""
    proof = phase.get("incremental")
    if not isinstance(proof, dict):
        return False
    rows = worker["rows"]
    pages = ceil(rows / 100)
    checked = proof.get("checked_at_seal")
    pending = proof.get("peak_pending")
    if (any(type(proof.get(k)) is not int for k in ("rows", "pages", "replayed", "checked_at_seal", "peak_pending"))
            or proof["rows"] != rows or proof["pages"] != pages
            or type(worker.get("pages")) is not int or worker["pages"] != pages
            or type(phase.get("restored_rows")) is not int or phase["restored_rows"] != replayed
            or proof["replayed"] != replayed or not max(replayed, rows - checked, min(100, rows)) <= pending <= rows
            or not 0 <= checked <= rows or (checked != rows and checked % 100)
            or proof.get("digest") != worker["digest"] or proof["digest"] != phase.get("audit_digest")):
        return False
    start, finish = proof.get("started_at"), proof.get("finished_at")
    drain, recheck, http = (proof.get(k) for k in ("drain_ms", "recheck_ms", "online_http_ms"))
    launch, send, seal = (phase.get(k) for k in ("phase_start", "send_epoch", "seal_start"))
    final_http = phase.get("http_audit_ms")
    if not all(_number(x) and x >= 0 for x in (start, finish, launch, send, drain, recheck, http, final_http)):
        return False
    # The child can finish before the seal. Its lifetime overlaps the load and
    # may overlap drain, but the subsequent full Journal/HTTP pass is disjoint.
    live = (finish - start) * 1000
    total = phase["segmented_audit_ms"]
    return (start <= launch <= send <= finish
            and (("seal_start" not in phase) if prefix else
                 (_number(seal) and _number(tail_ms) and send <= seal
                  and (seal - start) * 1000 + drain + recheck <= total + 1e-5
                  and total <= (seal - start) * 1000 + tail_ms + 1e-5))
            and max(worker["elapsed_ms"], http) <= live + 1e-5
            and (final_http == 0 if wal else 0 < final_http <= recheck)
            and max(live, drain) + recheck <= total + 1e-5)


def _write_profile(proof):
    timings = proof.get("write_profile")
    if not isinstance(timings, dict) or set(timings) != {
            "sqlite_begin_ms", "journal_outbox_full_ms", "outbox_ms", "full_commit_ms"}:
        return False
    for stats in timings.values():
        if (not isinstance(stats, dict) or type(stats.get("n")) is not int or stats["n"] != proof["groups"]
                or not all(_number(stats.get(k)) for k in ("mean", "p50", "p95", "p99", "max"))
                or not 0 <= stats["p50"] <= stats["p95"] <= stats["p99"] <= stats["max"]
                or not 0 <= stats["mean"] <= stats["max"] + 1e-6):
            return False
    return True


def _seal_proof(path, lane, phase, *, prefix, restored):
    """Bind the cumulative page manifest to the checked trace and business offsets."""
    seal, worker, audit = phase.get("seal_pipeline"), phase["decision_worker"], phase["incremental"]
    if (not isinstance(seal, dict) or not _write_profile(worker)
            or worker.get("seal_mode") not in (("unsealed",) if prefix else ("incremental", "rescan"))
            or any(type(seal.get(k)) is not int or seal[k] != audit[k] for k in ("rows", "pages"))
            or seal.get("digest") != audit["digest"]):
        return False
    http = [seal.get(k) for k in ("preview_http_ms", "committed_http_ms", "receipt_check_ms")]
    if (not all(_number(v) and v > 0 for v in http)
            or not isclose(sum(http), phase["http_audit_ms"], abs_tol=1e-5)):
        return False
    counts, offsets = seal.get("partition_counts"), seal.get("partition_offsets")
    if not all(isinstance(values, list) and len(values) == 7
               and all(type(n) is int and n >= 0 for n in values) for values in (counts, offsets)):
        return False
    try:
        # verify_trace already checked identity, regular file, epoch, every
        # page and the final scalar digest. Bind the exact receipt bytes too.
        with (path.parent / audit["progress_file"]).open("rb") as trace:
            if seal.get("manifest_sha256") != file_digest(trace, "sha256").hexdigest():
                return False
        expected = last = worker["positions"]
        if restored:
            # Only recovery probes (<=256 rows) have a physical duplicate.
            # It advances the broker, but is never a business observation.
            if __package__:
                from .p4_stream_ladder import _records
            else:
                from p4_stream_ladder import _records
            expected, last = [0] * 7, [0] * 7
            for sample in _records(path, lane, audit["rows"]):
                part = sample["partition"]
                expected[part] += 1
                last[part] = sample["offset"]
        return counts == expected and offsets == last and sum(counts) == audit["rows"]
    except (OSError, ValueError, KeyError, IndexError, TypeError, OverflowError):
        return False


def _auditors(lanes, audit, restore=False, *, incremental=False, path=None, seal_pipeline=False,
              stream_proof=False):
    if any(("stream_proof" in phase) != bool(stream_proof) for lane in lanes for phase in lane.get("phases", [])):
        return False
    if not incremental and any("incremental" in phase for lane in lanes for phase in lane.get("phases", [])):
        return False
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
            if incremental:
                if path is None or not _incremental_proof(
                        phase, worker, n // 2 if i else 0, prefix, lane.get("seal_to_final_ms"),
                        wal=stream_proof in ("wal", "once")):
                    return False
                if not verify_trace(Path(path).parent, lane, phase) or i and phase["epoch"] <= phases[i - 1]["epoch"]:
                    return False
                if seal_pipeline and not _seal_proof(Path(path), lane, phase, prefix=prefix, restored=bool(i)):
                    return False
                if stream_proof:
                    if __package__:
                        from .p4_stream_trace import verify_delivery
                    else:
                        from p4_stream_trace import verify_delivery
                    if not verify_delivery(Path(path).parent, lane, phase, wal=stream_proof in ("wal", "once"),
                                           once=stream_proof == "once"):
                        return False
            pids.add(pid)
    return all(phase.get("model_worker", {}).get("pid") not in pids
               for lane in lanes for phase in lane["phases"])


def _lane_workers(report, lanes, isolation, model, *, restore=False):
    """All roles use one PID namespace. A resumed lane retains its process,
    but both model and audit processes must be fresh for each phase.
    """
    config = report["config"]
    business, vector = config.get("business_commit", False), config.get("vector", False)
    for lane in lanes:
        for i, phase in enumerate(lane.get("phases", [])):
            warm = config.get("warmup", False) and i == 0
            gate = config.get("source_ready", False)
            if not _warmup_proof(phase, warm or gate, gate) or restore and not warm and not _startup(phase, False, None):
                return False
            writer = phase.get("decision_worker", {})
            if not config.get("seal_pipeline") and ("seal_pipeline" in phase or isinstance(writer, dict)
                                                    and ("write_profile" in writer or "seal_mode" in writer)):
                return False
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
        for i, phase in enumerate(phases):
            inference = phase.get("model_worker")
            if (not isinstance(inference, dict) or inference.get("mode") != model
                    or inference.get("vector", False) is not vector or ("decision_worker" in phase) != business):
                return False
            batch_limit = config.get("limit", 8)
            if ("batch_limit" in inference or batch_limit > 8) and (
                    type(inference.get("batch_limit")) is not int or inference["batch_limit"] != batch_limit):
                return False
            cache = config.get("audit_cache", False)
            audit = phase.get("audit_worker")
            pacing = phase.get("incremental", {})
            pipeline = config.get("source_pipeline", False)
            if ("ack_overlap" in phase) != config.get("ack_overlap", False):
                return False
            if "ack_overlap" in phase:
                evidence = phase["ack_overlap"]
                n = lane["planned"]
                start, end = (n // 2 if i else 0), (n // 2 if restore and not i else n)
                if (not isinstance(evidence, dict) or any(type(evidence.get(k)) is not int for k in (
                        "start", "end", "proved", "matched", "capacity", "peak", "max_unproved"))
                        or evidence["start"] != start or evidence["end"] != end
                        or evidence["proved"] != end or evidence["matched"] != end
                        or phase.get("matched") != end - start or evidence["capacity"] != 128
                        or evidence.get("ttl_s") != 30 or not _digest(evidence.get("source_digest"))
                        or not 1 <= evidence["max_unproved"] <= evidence["peak"] <= min(128, end - start)):
                    return False
            if (not isinstance(audit, dict) or audit.get("cached", False) is not cache
                    or audit.get("incremental", False) is not config.get("audit_delta", False)
                    or not isinstance(pacing, dict) or pacing.get("adaptive", False) is not False
                    or phase.get("split_fetch", False) is not pipeline
                    or phase.get("source_pipeline", False) is not pipeline):
                return False
            counts = audit.get("cached_rows", 0), audit.get("fallback_rows", 0)
            if (any(type(n) is not int or n < 0 for n in counts)
                    or sum(counts) != (audit.get("rows") if cache else 0)):
                return False
            if business:
                proof = phase["decision_worker"]
                n = lane.get("planned")
                if (not isinstance(proof, dict) or type(n) is not int or n <= 0
                        or proof.get("split_delivery", False) is not config.get("split_delivery", False)
                        or proof.get("direct_delivery", False) is not config.get("direct_delivery", False)
                        or proof.get("provisional", False) is not config.get("provisional", False)
                        or any(type(proof.get(k)) is not int for k in ("rows", "restored_rows", "epoch", "groups"))
                        or proof["groups"] != phase.get("commits") or proof["groups"] < 1
                        or proof["epoch"] != phase.get("epoch") or proof["epoch"] < 1
                        or i and proof["epoch"] <= phases[0]["epoch"]
                        or proof["restored_rows"] != (n // 2 if i else 0)
                        or proof["rows"] != (n // 2 if restore and not i else n)
                        or not _number(proof.get("cpu_s")) or proof["cpu_s"] < 0
                        or not _number(proof.get("startup_ms")) or proof["startup_ms"] <= 0
                        or not isinstance(proof.get("positions"), list)
                        or len(proof["positions"]) != 7
                        or any(type(p) is not int or p < 0 for p in proof["positions"])
                        or not restore and dict(enumerate(proof["positions"])) != {
                            int(p): v for p, v in phase["partition_quotes"].items()}):
                    return False
                if config.get("direct_delivery"):
                    counts = proof.get("delivery_rows")
                    keys = {"PREVIEW", "COMMITTED", "sqlite"}
                    rows = proof["rows"] - proof["restored_rows"]
                    if (not isinstance(counts, dict) or set(counts) != keys
                            or any(type(x) is not int or x < 0 for x in counts.values())
                            or max(counts["PREVIEW"], counts["COMMITTED"]) > rows
                            or sum(counts.values()) != 2 * rows):
                        return False
                processes.append(proof)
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
    if config.get("source_commit", "stock") not in ("stock", "trace", "wake"):
        raise ValueError("invalid KafkaSource commit mode")
    methods = {phase.get("audit_worker", {}).get("math", "scalar")
               for lane in lanes for phase in lane.get("phases", [])
               if isinstance(phase.get("audit_worker"), dict)}
    if (len(methods) > 1 or not methods <= {"scalar", "prefix"}
            or "prefix" in methods and not config.get("audit_delta")):
        raise ValueError("inconsistent audit math across processes")
    writers = {phase["decision_worker"].get("writer_group", "off")
               for lane in lanes for phase in lane.get("phases", [])
               if isinstance(phase.get("decision_worker"), dict)}
    if (len(writers) > 1 or not writers <= {"off", "trace", "prepare"}
            or writers - {"off"} and (config.get("merge_ms") != 0 or not config.get("direct_delivery")
                                      or any(config.get(k) for k in ("seal_pipeline", "source_ready", "source_clock",
                                                                    "provisional", "trace_join", "ready_prefix")))):
        raise ValueError("inconsistent writer experiment")
    incremental = config.get("incremental_audit", False)
    limit = config.get("source_batch", 1)
    if (type(limit) is not int or not 1 <= limit <= 32 or limit > 1 and isolation != "process"
            or config.get("source_pipeline") and (limit <= 1 or config.get("fetch") != "drain")
            or config.get("trace_join") and not (config.get("source_pipeline") and config.get("business_commit"))
            or config.get("ready_prefix") and not (config.get("trace_join") and config.get("merge_rows")
                                                   and not config.get("provisional"))
            or config.get("audit_delta") and not config.get("audit_cache")
            or config.get("audit_cache") and not incremental
            or config.get("split_delivery") and not config.get("business_commit")
            or config.get("direct_delivery") and not config.get("split_delivery")
            or config.get("provisional") and not config.get("direct_delivery")):
        raise ValueError("incompatible isolated pipeline")
    for mode in ("vector", "business_commit", "audit_cache", "split_delivery", "warmup", "seal_pipeline",
                 "source_pipeline", "audit_delta", "direct_delivery", "provisional", "trace_join", "ready_prefix"):
        enabled = config.get(mode, False)
        if type(enabled) is not bool or enabled and isolation != "process":
            raise ValueError("experimental writers and models require isolated processes")
    if type(incremental) is not bool or incremental and isolation != "process":
        raise ValueError("incremental audit requires isolated process workers")
    stride = config.get("audit_stride", 1)
    if (type(stride) is not int or not 1 <= stride <= 4 or not incremental and stride != 1
            or config.get("audit_adaptive", False) is not False
            or any(type(details.get("stride", 1)) is not int or details.get("stride", 1) != stride
                   for lane in lanes for phase in lane.get("phases", [])
                   if isinstance(details := phase.get("incremental"), dict))):
        raise ValueError("inconsistent audit pacing")
    depth = config.get("kafka_inflight", 1)
    if (type(depth) is not int or depth not in (1, 2, 4)
            or depth > 1 and (type(config.get("kafka_batch")) is not int or not 2 <= config["kafka_batch"] <= 32)):
        raise ValueError("invalid Kafka pipeline depth")
    policy = validate_p4_policy(config)
    batch_limit = policy.max_batch_size
    if type(config.get("ack_overlap", False)) is not bool or type(config.get("deploy_pairs", False)) is not bool:
        raise ValueError("invalid protocol policy")
    if "receive_buffer" in config:
        if __package__:
            from .p4_receive_policy import valid_receive
        else:
            from p4_receive_policy import valid_receive
        if (not valid_receive(config) or writers != {"off"} or methods != {"prefix"}
                or any(ph.get("receive_buffer") is not config["receive_buffer"]
                       for lane in lanes for ph in lane.get("phases", []))):
            raise ValueError("invalid single-inflight gateway experiment")
    elif any("receive_buffer" in ph for lane in lanes for ph in lane.get("phases", [])):
        raise ValueError("unexpected gateway experiment evidence")
    if config.get("ack_overlap"):
        if __package__:
            from .p4_ack_overlap import valid_config
        else:
            from p4_ack_overlap import valid_config
        if not valid_config(config) or writers - {"off"}:
            raise ValueError("invalid ACK speculation policy")
    if config.get("deploy_pairs"):
        if config.get("runs") != 8 or config.get("restore") or len(lanes) != 8:
            raise ValueError("invalid paired deployment")
        previous = 0
        for index, lane in enumerate(lanes):
            phase, = lane["phases"]
            deploy = phase["deployment"]
            if (deploy["pair"] != index // 2 or deploy["running"] < 3 or deploy["task_polls"] < 1
                    or not deploy["wait_at"] <= phase["phase_start"] <= deploy["tasks_at"] <= phase["send_epoch"]
                    or phase["phase_start"] < previous):
                raise ValueError("inconsistent paired deployment")
            if index % 2:
                previous = max(deploy["tasks_at"], lanes[index-1]["phases"][0]["deployment"]["tasks_at"])
    elif any("deployment" in ph for lane in lanes for ph in lane.get("phases", [])):
        raise ValueError("unexpected deployment evidence")
    if any(type(config.get(k, False)) is not bool for k in ("source_ready", "source_clock")):
        raise ValueError("invalid source experiment flags")
    if config.get("source_ready") or config.get("source_clock"):
        from .p4_source_ready import valid_config
        if not valid_config(config):
            raise ValueError("invalid source experiment")
    if config.get("warmup") and (batch_limit != 16 or policy.max_wait_ms != 0
                                 or not (prime or config.get("restore") is True)):
        raise ValueError("warmup requires limit 16, zero batch wait and prime or recovery")
    sealed = config.get("seal_pipeline", False)
    if sealed and not (incremental and config.get("business_commit")):
        raise ValueError("seal pipeline requires incremental audit and business commitment")
    stream_proof = config.get("stream_proof", False)
    if type(stream_proof) is not bool and stream_proof not in ("wal", "once") or stream_proof and (
            not (incremental and config.get("business_commit")) or writers - {"off"}
            or any(config.get(mode) for mode in ("warmup", "source_clock", "source_ready",
                                                 "deploy_pairs", "ack_overlap", "trace_join",
                                                 "provisional", "seal_pipeline"))):
        raise ValueError("invalid independent stream proof policy")
    workers = [ph.get("decision_worker", {}) for lane in lanes for ph in lane.get("phases", [])]
    if "receipt_mode" in config:
        if __package__:
            from .p4_seal_checkpoint import valid_config
        else:
            from p4_seal_checkpoint import valid_config
        if (config["receipt_mode"] not in ("serial", "pipeline") or stream_proof != "wal" or not valid_config(config)
                or "seal_checkpoint" in config or writers - {"off"} or methods - {"prefix"}
                or report.get("checkpoint_ms") != 5000 or report.get("complete") and any(
                    w.get("receipt_mode") != config["receipt_mode"] or "receipt_failure" in w
                    or w.get("receipt_groups") != w.get("groups") for w in workers)):
            raise ValueError("inconsistent receipt experiment")
    elif any("receipt_mode" in w for w in workers):
        raise ValueError("unrequested receipt experiment")
    if "seal_checkpoint" in config:
        if __package__:
            from .p4_seal_checkpoint import valid_config, verify_lane
        else:
            from p4_seal_checkpoint import valid_config, verify_lane
        if (config["seal_checkpoint"] is not True or not valid_config(config) or writers - {"off"}
                or methods - {"prefix"} or report.get("checkpoint_ms") != 5000):
            raise ValueError("invalid final checkpoint policy")
        if report.get("complete"):
            for lane in lanes:
                verify_lane(lane, config.get("restore", False))
    elif any("seal_checkpoint" in phase for lane in lanes for phase in lane.get("phases", [])):
        raise ValueError("unexpected final checkpoint probe")
    if config.get("restore"):
        if __package__:
            from .p4_stream_ladder import recovery_decisions
        else:
            from p4_stream_ladder import recovery_decisions
        return dict(status="excluded_recovery", journal=journal, isolation=isolation,
                    complete=report.get("complete") is True and not report.get("error")
                    and _lane_workers(report, lanes, isolation, model, restore=True)
                    and (not config.get("business_commit") or recovery_decisions(path, lanes, limit, batch_limit))
                    and _auditors(lanes, audit, restore=True, incremental=incremental, path=path,
                                  seal_pipeline=sealed, stream_proof=stream_proof))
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
        runs = [_lane(lane, config, i) for i, lane in enumerate(lanes)]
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
             and _lane_workers(report, lanes, isolation, model) and _workers(lanes, model, batch_limit)
             and _auditors(lanes, audit, incremental=incremental, path=path,
                           seal_pipeline=sealed, stream_proof=stream_proof)
             and all(metrics[k] == report.get(k) for k in ("sent", "visible", "verified"))
             and report.get("failed_or_unverified") == report.get("error_rate") == 0)
    overlap = final_window = None
    if valid:
        if storage == "memory":
            bounds = [(l["samples"][0]["sent"], l["samples"][-1]["sent"]) for l in lanes]
        overlap = min(last for _, last in bounds) - max(first for first, _ in bounds)
        valid = config["seconds"] >= MIN_SECONDS and overlap >= MIN_SECONDS
        if valid and all("seal_to_final_ms" in lane for lane in lanes):
            end = max(first + lane["final_from_first_ms"] / 1000
                      for lane, (first, _) in zip(lanes, bounds, strict=True))
            elapsed = end - min(first for first, _ in bounds)
            final_window = dict(first_send_to_last_final_s=elapsed,
                                verified_inputs_per_s=metrics["verified"] / elapsed,
                                max_seal_to_final_ms=max(lane["seal_to_final_ms"] for lane in lanes))
    follows = (valid and all(r["follows"] for r in runs) and metrics["visible_per_s"] >= target * MIN_RATIO
               and schedule["lag_growth_ms"] <= interval)
    latency_ok = valid and all(r["latency_ok"] for r in runs) and metrics["p95_ms"] < TARGET_MS
    status = "incomplete" if not valid else "overloaded" if not follows else "following"
    if not valid:
        metrics["first_60s_visible_per_s"] = None
        metrics.pop("business_committed", None)
        metrics.pop("ordered_commit", None)
        metrics.pop("provisional", None)
    return dict(status=status, config=config, journal=journal, model=model, isolation=isolation, run_count=count,
                overlap_s=overlap, target_per_s=target, final_window=final_window,
                planned=sum(r["planned"] for r in runs),
                visible_to_target=metrics["visible_per_s"] / target if metrics["visible_per_s"] is not None else None,
                follows=follows, latency_ok=latency_ok, error=report.get("error"), runs=runs, **metrics, **schedule)


_COMPARISONS = {"limit": "limit_comparison", "max_wait_ms": "max_wait_ms_comparison",
                "ack_overlap": "ack_overlap_comparison", "deploy_pairs": "deploy_pairs_comparison",
                "source_commit": "source_commit_comparison",
                "source_ready": "source_ready_comparison", "source_clock": "source_clock_comparison",
                "writer_group": "writer_group_comparison", "audit_math": "audit_math_comparison",
                "stream_proof": "stream_proof_comparison",
                "model_return": "model_return_comparison",
                "seal_checkpoint": "seal_checkpoint_comparison",
                "receipt_mode": "receipt_mode_comparison",
                "receive_buffer": "receive_buffer_comparison",
                "warmup": "warmup_comparison", "seal_pipeline": "seal_pipeline_comparison",
                "direct_delivery": "direct_delivery_comparison", "provisional": "provisional_comparison",
                "source_pipeline": "source_pipeline_comparison", "audit_delta": "audit_delta_comparison",
                "audit_cache": "audit_cache_comparison", "source_batch": "source_batch_comparison",
                "split_delivery": "split_delivery_comparison", "journal": "comparison", "model": "model_comparison", "repeat": "repeat_comparison",
                "business_commit": "business_commit_comparison", "vector": "vector_comparison",
                "storage": "storage_comparison", "merge": "merge_comparison",
                "audit": "audit_comparison", "prime": "prime_comparison",
                "incremental_audit": "incremental_audit_comparison",
                "isolation": "isolation_comparison", "kafka_inflight": "kafka_inflight_comparison",
                "kafka_batch": "kafka_batch_comparison", "stagger": "stagger_comparison"}


def _collect(groups, report, result):
    # Old drivers did not write the default policies. Vary exactly one policy
    # at a time, keeping load, parallelism, history and input identical.
    config = dict(result["config"], journal=result["journal"], model=result["model"], runs=result["run_count"])
    config.setdefault("storage", "memory")
    config.setdefault("limit", 8)
    config.setdefault("max_wait_ms", 0)
    config.setdefault("business_commit", False)
    config.setdefault("vector", False)
    config.setdefault("source_batch", 1)
    config.setdefault("source_pipeline", False)
    config.setdefault("ack_overlap", False)
    config.setdefault("deploy_pairs", False)
    config.setdefault("source_commit", "stock")
    config.setdefault("source_ready", False)
    config.setdefault("source_clock", False)
    config.setdefault("audit_delta", False)
    # Old fixed-stride reports explicitly recorded the retired policy as false.
    config.pop("audit_adaptive", None)
    config.setdefault("audit_cache", False)
    config.setdefault("split_delivery", False)
    config.setdefault("direct_delivery", False)
    config.setdefault("provisional", False)
    config.setdefault("kafka_batch", 1)
    config.setdefault("kafka_inflight", 1)
    config.setdefault("stagger", False)
    config.setdefault("audit", "thread")
    config["incremental_audit"] = (config.get("incremental_audit", False), config.pop("audit_stride", 1))
    config.setdefault("prime", False)
    config.setdefault("warmup", False)
    config.setdefault("seal_pipeline", False)
    config.setdefault("stream_proof", False)
    config.setdefault("model_return", False)
    config.setdefault("seal_checkpoint", False)
    config.setdefault("receipt_mode", None)
    config.setdefault("receive_buffer", None)
    config.setdefault("isolation", "shared")
    config["merge"] = (config.pop("merge_rows", 0), float(config.pop("merge_ms", 0)))
    code, jar = report.get("code"), report.get("jar_sha256")
    provenance = code and all(map(_digest, code.values())) and _digest(jar)
    for run, lane in zip(result["runs"], report["lanes"], strict=True):
        # These switches arrive through the worker environment, not the driver CLI.
        phase = lane["phases"][0]
        config["audit_math"] = phase.get("audit_worker", {}).get("math", "scalar")
        config["writer_group"] = phase.get("decision_worker", {}).get("writer_group", "off")
        if config["seal_pipeline"] and lane["phases"][0]["decision_worker"]["seal_mode"] == "rescan":
            for field in _COMPARISONS.values():
                run[field] = "excluded_rescan"
            continue
        digest = lane.get("result_sha256")
        if not provenance or not _digest(digest):
            for field in _COMPARISONS.values():
                run[field] = "missing_provenance_or_digest"
            continue
        for dimension, field in _COMPARISONS.items():
            if dimension in ("receive_buffer", "receipt_mode") and config[dimension] is None:
                run[field] = "not_instrumented"
                continue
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
