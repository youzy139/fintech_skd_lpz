"""Offline capacity accounting for isolated P4 stream reports.

All percentiles include cold records. A completed finite task says nothing by
itself about sustained capacity. A Kafka read_committed observation measures
the consumer's receipt of the Flink copy, not the broker commit timestamp.
"""
from __future__ import annotations

import argparse
from bisect import bisect_right
from collections import Counter
from contextlib import closing
from hashlib import sha256
import json
from math import isfinite
from pathlib import Path
import sqlite3

if __package__:
    from .p4_audit_trace import _receipt
    from .p4_ladder import step
    from .p4_samples import _percentiles, _sample_lines, _scratch, _unique
    from .p4_stream_ladder import _records
else:
    from p4_audit_trace import _receipt
    from p4_ladder import step
    from p4_samples import _percentiles, _sample_lines, _scratch, _unique
    from p4_stream_ladder import _records


def _nonnegative(x):
    return type(x) in (int, float) and isfinite(x) and x >= 0


def _first(path, lane):
    # _timings exhausts the same archive below and verifies the digest again.
    with closing(_records(path, lane, lane["planned"])) as rows:
        return next(rows)["sent"]


def _receipts(path, lane):
    """The ladder has checked the sibling file, worker, epoch and final digest."""
    phase, = lane["phases"]
    if "incremental" in phase:
        source = path.parent / f"{lane['run']}.{phase['epoch']}.audit.jsonl"
        if source.is_symlink() or not source.is_file() or source.stat().st_nlink != 1:
            raise ValueError("invalid receipt file")
        with source.open("rb") as stream:
            for raw in _sample_lines(stream):
                yield json.loads(raw, object_pairs_hook=_receipt)


_FLOW = ("ack", "ack_to_take", "partition_wait", "verify", "source_dispatch",
         "inbox_wait", "inbox_to_model", "model", "check", "verified_wait",
         "writer_queue", "write", "committed_delivery")
_OVERLAP_FLOW = ("prior_ack_overlap", "remaining_ingress", "batch_prepare", "inbox_wait",
                 "inbox_to_model", "model", "response", "remaining_ack", "remaining_preview",
                 "batch_check", "verified_wait", "writer_queue", "write", "committed_delivery")


def _flow(row):
    """Disjoint elapsed segments per quote. A fetch wait includes event-loop scheduling."""
    take, verify, fetch, put = (row["source_" + key + "_ms"] for key in ("take", "verify", "fetch", "put"))
    tail = (row["verified_wait_ms"], row["journal_queue_ms"], row["journal_ms"],
            row["committed_ms"] - row["durable_ms"])
    if "model_ready_ms" in row:
        # Follow the model branch. Only charge ACK and the local Flink copy
        # after inference returns. Batch peers can still delay batch_check.
        ready, ingress = row["model_ready_ms"], row["ingress_ms"]
        returned = ready + row["queue_ms"] + row["model_ms"] + row["response_ms"]
        confirmed = max(returned, row["ack_ms"])
        both = max(confirmed, row["preview_ms"])
        checked = (row["checked"] - row["sent"]) * 1000
        durations = (row["prior_ack_overlap_ms"], ingress - row["prior_ack_overlap_ms"], ready - ingress,
                     put, row["queue_ms"] - put, row["model_ms"], row["response_ms"],
                     confirmed - returned, both - confirmed, checked - both, *tail)
    else:
        durations = (row["ack_ms"], take - row["ack_ms"], fetch, verify - fetch,
                     row["source_ms"] - take - verify, put, row["queue_ms"] - put,
                     row["model_ms"], row["join_ms"] - row["verified_wait_ms"], *tail)
    if (not all(type(x) in (int, float) and isfinite(x) and x >= -1e-5 for x in durations)
            or abs(sum(durations) - row["committed_ms"]) > 1e-5):
        raise ValueError("inconsistent source-to-commit stages")
    return tuple(max(value, 0.) for value in durations)


def _timings(path, lanes, ends, events, business, slowest=None):
    """Collect signed, per-record differences. Never subtract marginal p95s."""
    for lane in lanes:
        phase, = lane["phases"]
        checked = batches = batch_end = 0
        with closing(_receipts(path, lane)) as receipts:
            receipt = next(receipts, None)
            for sample in _records(path, lane, lane["planned"]):
                seq = sample["seq"]
                if seq > batch_end:
                    batch_end += sample["batch"]
                    batches += 1
                sent, visible = sample["sent"], sample["visible"]
                due = sent - sample["schedule_lag_ms"] / 1000
                events[bisect_right(ends, due)]["planned"] += 1
                events[bisect_right(ends, sent)]["sent"] += 1
                events[bisect_right(ends, visible)]["visible"] += 1
                # The trace records how many rows were visible under the same
                # lock that advanced the checked cursor. A receipt cannot
                # precede the WebSocket arrival of that row, even within a bin.
                while receipt and receipt["visible"] == seq:
                    if receipt["checked_at"] < visible:
                        raise ValueError("audit receipt precedes visible prefix")
                    events[bisect_right(ends, receipt["checked_at"])]["checked"] += receipt["rows"] - checked
                    checked = receipt["rows"]
                    receipt = next(receipts, None)
                preview, txn = sample["preview_ms"], sample["transaction_ms"]
                events[bisect_right(ends, sent + txn / 1000)]["flink_received"] += 1
                if business:
                    events[bisect_right(ends, sample["committed_at"])]["business_received"] += 1
                values = (preview, txn, txn - preview)
                if slowest is not None:
                    spans = _flow(sample)
                    if sample["committed_ms"] >= 100:
                        names = _OVERLAP_FLOW if "model_ready_ms" in sample else _FLOW
                        slowest[names[spans.index(max(spans))]] += 1
                    values += spans
                yield values
        if receipt or "incremental" in phase and checked != lane["verified"]:
            raise ValueError("incomplete audit receipts")
        worker = phase.get("model_worker")
        if worker is not None and worker.get("batches") != batches:
            raise ValueError("model batch count differs from archive")


def _windows(events, incremental, business):
    """Cumulative prefixes at each complete 10 s boundary, excluding the drain."""
    planned = sent = visible = checked = flink = committed = 0
    windows = []
    for i, delta in enumerate(events[:-1], 1):
        planned += delta["planned"]
        sent += delta["sent"]
        visible += delta["visible"]
        checked += delta["checked"]
        flink += delta["flink_received"]
        committed += delta["business_received"]
        if (not 0 <= checked <= visible <= sent <= planned or not 0 <= flink <= sent
                or not 0 <= committed <= sent):
            raise ValueError("noncausal progress")
        windows.append(dict(end_s=i * 10, planned=planned, sent=sent, visible=visible,
                            unsent=planned - sent, in_flight=sent - visible,
                            flink_received=flink, pending_flink=sent - flink,
                            flink_per_s=delta["flink_received"] / 10,
                            business_received=committed if business else None,
                            pending_business=sent - committed if business else None,
                            business_per_s=delta["business_received"] / 10 if business else None,
                            checked=checked if incremental else None,
                            pending_audit=visible - checked if incremental else None,
                            audit_growth=delta["visible"] - delta["checked"] if incremental else None,
                            sent_per_s=delta["sent"] / 10, visible_per_s=delta["visible"] / 10,
                            checked_per_s=delta["checked"] / 10 if incremental else None))
    return windows


def _cpu(lanes, n):
    phases = [lane["phases"][0] for lane in lanes]
    models = [phase.get("model_worker", {}) for phase in phases]
    auditors = [phase.get("audit_worker", {}) for phase in phases]
    decisions = [phase.get("decision_worker", {}) for phase in phases]
    owners = [lane.get("lane_worker", {}) for lane in lanes]

    def per_input(workers, key="cpu_s"):
        if any(key not in w for w in workers):
            return None
        if not all(_nonnegative(w[key]) for w in workers):
            raise ValueError("invalid process time")
        return sum(w[key] for w in workers) * 1000 / n

    active, model = per_input(models, "active_cpu_s"), per_input(models)
    if any(w.get("active_cpu_s", 0) > w.get("cpu_s", float("inf")) for w in models):
        raise ValueError("inconsistent model clocks")
    batches = sum(w["batches"] for w in models) if all(models) else None
    return dict(model_batches=batches, inputs_per_batch=n / batches if batches else None,
                model_active_ms_per_input=active, model_process_ms_per_input=model,
                audit_process_ms_per_input=per_input(auditors), lane_process_ms_per_input=per_input(owners),
                decision_process_ms_per_input=per_input(decisions))


def _metrics(path, report, verified):
    lanes = report["lanes"]
    first = min(_first(path, lane) for lane in lanes)
    span = min(report["config"]["seconds"], verified["span_s"])
    ends = [first + t for t in range(10, int(span) + 1, 10)]
    # The last bin catches events beyond the last complete window. Their
    # latency, CPU and FINAL observations still count in all whole-task metrics.
    events = [dict(planned=0, sent=0, visible=0, checked=0, flink_received=0, business_received=0)
              for _ in range(len(ends) + 1)]
    n = verified["verified"]
    business = report["config"].get("business_commit", False)
    with closing(_scratch()) as db:
        flow = business and report["config"].get("source_batch", 1) > 1 and "source_pipeline" in report["config"]
        slowest = Counter() if flow else None
        names = _OVERLAP_FLOW if report["config"].get("ack_overlap") else _FLOW
        width = 3 + (len(names) if flow else 0)
        db.execute("CREATE TABLE timings(" + ",".join(f"v{i} REAL NOT NULL" for i in range(width)) + ")")
        db.executemany("INSERT INTO timings VALUES (" + ",".join("?" for _ in range(width)) + ")",
                       _timings(path, lanes, ends, events, business, slowest))
        flink = {label: _percentiles(db, i, n) for i, label in enumerate((
            "preview_received_ms", "read_committed_received_ms", "committed_minus_preview_ms"))}

        extra = {key: verified[key] for key in ("ordered_commit", "provisional") if key in verified}
        if flow:
            if sum(slowest.values()) != verified["business_committed"]["slow"]:
                raise ValueError("unaccounted slow receipt")
            extra["source_to_commit"] = dict(
                stages_ms={label: _percentiles(db, i, n) for i, label in enumerate(names, 3)},
                longest_for_slow=dict(slowest), rows=n)

    final, start = verified["final_window"], report.get("monotonic_start")
    with_startup = None
    if start is not None and (not _nonnegative(start) or start > first):
        raise ValueError("invalid driver start time")
    if final and start is not None:
        elapsed = first - start + final["first_send_to_last_final_s"]
        with_startup = dict(startup_s=first - start, driver_start_to_last_final_s=elapsed,
                            verified_inputs_per_s=n / elapsed)
    percentiles = ("p50_ms", "p95_ms", "p99_ms", "planned_to_visible_p95_ms")
    runs = [{k: r[k] for k in ("run", "day", *percentiles)} for r in verified["runs"]]
    preview = {k: verified[k] for k in percentiles}
    preview.update(runs=runs, worst_lane_p95_ms=max(r["p95_ms"] for r in runs))
    fields = ("status", "target_per_s", "arrival_per_s", "visible_per_s", "first_60s_visible_per_s",
              "overlap_s", "span_s", "elapsed_s", "planned", "sent", "visible", "verified", "error_rate",
              "lag_p95_ms", "lag_max_ms", "backlog_max", "backlog_final", "final_window")
    return dict(**{key: verified[key] for key in fields}, preview=preview, flink=flink,
                business_committed=verified.get("business_committed"),
                windows_10s=_windows(events, report["config"].get("incremental_audit", False), business),
                cpu=_cpu(lanes, n), with_startup=with_startup, **extra)


def analyze(path):
    """Read a stream report and sibling files. Failed probes never publish rates."""
    path = Path(path)
    result = dict(path=str(path), status="incomplete", p4_closed=False)
    try:
        if path.is_symlink() or not path.is_file() or path.stat().st_nlink != 1:
            raise ValueError("invalid report path")
        # Stream manifests are small. Never materialize a legacy report
        # containing a whole in-memory run or an unbounded input file.
        with path.open("rb") as stream:
            raw = stream.read(8 * 1024 * 1024 + 1)
        if len(raw) > 8 * 1024 * 1024:
            raise ValueError("expected a stream manifest")
        result["report_sha256"] = sha256(raw).hexdigest()
        report = json.loads(raw.decode("utf-8-sig"), object_pairs_hook=_unique)
        if report["config"].get("storage") != "stream":
            return dict(result, status="unsupported_storage")
        if report.get("complete") is not True or any(l.get("unknown_counts") for l in report.get("lanes", [])):
            return dict(result, reason="driver_failure_or_unknown_counts")
        if report["config"]["seconds"] > 300:
            raise ValueError("duration outside driver limits")
        checked = step(report, path)
        if checked["status"] == "excluded_recovery":
            return dict(result, status="excluded_recovery", recovery_complete=checked["complete"])
        if checked["status"] == "incomplete":
            return dict(result, reason="incomplete_ladder_evidence")
        result.update(_metrics(path, report, checked))
    except (OSError, ValueError, TypeError, AttributeError, KeyError, IndexError, ArithmeticError,
            RecursionError, StopIteration, sqlite3.Error) as exc:
        result["reason"] = f"invalid_evidence:{type(exc).__name__}"
    return result


def summarize(paths):
    return dict(scope="isolated stream diagnostics", p4_closed=False,
                definitions=dict(status="ladder PREVIEW scheduling only",
                                 arrival="first send to last send excluding first burst per lane",
                                 visible="first send to last PREVIEW WebSocket including drain",
                                 windows="cumulative [first send, end) counts and interval rates, by receipt",
                                 pending="sent minus receipts per channel, not broker consumer-group lag",
                                 checked="incremental page receipts only, null without online proof",
                                 flink="consumer receipt times in ms from send, signed difference per record",
                                 task="verified input count divided by time to last daily FINAL WebSocket",
                                 cpu="process CPU time per verified input, model active excludes worker startup"),
                steps=[analyze(path) for path in paths])


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("reports", nargs="+", type=Path)
    summary = summarize(parser.parse_args(argv).reports)
    print(json.dumps(summary, indent=2, allow_nan=False))
    if any(s["status"] in ("incomplete", "unsupported_storage") or s.get("recovery_complete") is False
           for s in summary["steps"]):
        raise SystemExit(2)


if __name__ == "__main__":
    main()
