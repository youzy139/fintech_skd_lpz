"""Offline audit of sibling P4 JSONL archives. Never import the live gateway."""
from __future__ import annotations

from collections import Counter
from contextlib import closing
from hashlib import sha256
from itertools import islice
import json
from math import ceil, isclose
import os
from pathlib import Path
import re
import stat

if __package__:
    from .p4_samples import _sample_rows, _scratch, _unique, _validate
else:  # Direct p4_ladder.py invocation.
    from p4_samples import _sample_rows, _scratch, _unique, _validate


_STAGES = ("ack_ms", "source_ms", "preview_ms", "feature_compute_ms", "queue_ms", "batch_wait_ms",
           "model_ms", "join_ms", "journal_ms", "durable_ms", "websocket_ms", "transaction_ms",
           "schedule_lag_ms", "journal_queue_ms", "journal_resume_ms", "admission_ms",
           "planned_to_visible_ms", "dispatch_ms", "response_ms", "model_overhead_ms", "verified_wait_ms")


def _ack_receipts(path, lane):
    # Original overlap runs retained the lane process receipt but did not
    # yet export the last Journal row's source chain as a separate field.
    child = path.with_name(lane["run"] + ".lane.json")
    info = child.lstat()
    if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or child.is_symlink()
            or child.resolve(strict=True).parent != path.parent.resolve(strict=True)):
        raise ValueError("invalid ACK receipt path")
    with child.open("rb") as stream:
        if not os.path.samestat(info, os.fstat(stream.fileno())):
            raise ValueError("ACK receipt path changed")
        receipt = json.load(stream, object_pairs_hook=_unique)
    saved, = receipt["lanes"]
    if (receipt["complete"] is not True or receipt["pid"] != lane["lane_worker"]["pid"]
            or saved["run"] != lane["run"] or saved["phases"] != lane["phases"]):
        raise ValueError("ACK evidence differs from lane receipt")
    for phase in saved["phases"]:
        if ("journal_source_digest" in phase
                and phase["journal_source_digest"] != phase["ack_overlap"]["source_digest"]):
            raise ValueError("ACK evidence differs from Journal source chain")


def _records(path, lane, n):
    run, archive = lane["run"], lane["sample_archive"]
    name = f"{run}.samples.jsonl"
    if (not re.fullmatch("[a-f0-9]{32}", run) or archive["file"] != name or "samples" in lane
            or any(type(archive[k]) is not int or archive[k] != n for k in ("rows", "sent", "visible"))
            or not re.fullmatch("[a-f0-9]{64}", archive["sha256"])):
        raise ValueError("invalid sample manifest")
    if any("ack_overlap" in stage for stage in lane.get("phases", ())):
        _ack_receipts(path, lane)
    source = path.parent / name
    before = source.lstat()
    if (not stat.S_ISREG(before.st_mode) or before.st_nlink != 1 or source.is_symlink()
            or source.resolve(strict=True).parent != path.parent.resolve(strict=True)):
        raise ValueError("invalid sample path")
    digest = sha256()
    with source.open("rb") as stream:
        if not os.path.samestat(before, os.fstat(stream.fileno())):
            raise ValueError("sample path changed")
        count = 0
        for count, row in enumerate(_sample_rows(stream, stop=n, digest=digest), 1):
            yield row
        if count != n or stream.read(1) or digest.hexdigest() != archive["sha256"]:
            raise ValueError("invalid sample length or digest")


def _delivery_clocks(row, worker, batch_limit):
    if "direct_delivery" not in worker:
        return
    early = worker.get("provisional", False)
    stages = ("ordered_commit_ms", "committed_at", "committed_ms")
    if early:
        stages += ("provisional_at", "provisional_ms", "checked")
    _validate(row, stages, row["seq"], batch_limit)
    if early:
        elapsed = (row["provisional_at"] - row["sent"]) * 1000
        if (not row["sent"] <= row["checked"] <= row["durable"]
                or row["provisional_at"] < row["checked"]
                or not isclose(row["provisional_ms"], elapsed, abs_tol=1e-5)):
            raise ValueError("invalid provisional clock")
    elif "provisional_ms" in row or "provisional_at" in row:
        raise ValueError("unexpected provisional sample")
    if row["ordered_commit_ms"] < max(row["committed_ms"], row["input_to_visible_ms"], row.get("provisional_ms", 0)):
        raise ValueError("invalid ordered decision clock")


def _source_groups(records, phase, limit, batch_limit=8):
    remaining = groups = peak = 0
    worker = phase.get("model_worker", {})
    prove_batches = batch_limit > 8 or "batch_limit" in worker
    pending = batches = 0
    for row in records:
        _delivery_clocks(row, phase.get("decision_worker", {}), batch_limit)
        overlap = "ack_overlap" in phase
        if overlap != ("model_ready_ms" in row):
            raise ValueError("unmatched speculation clocks")
        if overlap:
            _validate(row, ("model_ready_ms", "checked", "model_ms", "response_ms", "join_ms",
                            "verified_wait_ms", "ingress_ms", "prior_ack_overlap_ms"), row["seq"], batch_limit)
            ready = row["model_ready_ms"]
            computed = ready + row["queue_ms"] + row["model_ms"]
            checked = (row["checked"] - row["sent"]) * 1000
            if (not 0 <= row["prior_ack_overlap_ms"] <= row["ingress_ms"] <= ready
                    or ready + row["source_put_ms"] > row["ack_ms"] + 1e-5
                    or checked + 1e-5 < max(row["ack_ms"], row["preview_ms"], computed + row["response_ms"])
                    or checked > row["durable_ms"] + 1e-5
                    or max(row["source_ms"], checked) - ready > phase["ack_overlap"]["ttl_s"] * 1000 + 1e-5
                    or not isclose(computed + row["join_ms"] - row["verified_wait_ms"], checked, abs_tol=1e-5)):
                raise ValueError("inconsistent precomputation or early commit")
        size = row.get("source_rows", 1)
        if type(size) is not int or not 1 <= size <= limit:
            raise ValueError("invalid source batch")
        if "source_pipeline" in phase:
            keys = ("source_take_ms", "source_verify_ms", "source_fetch_ms", "source_put_ms")
            _validate(row, (*keys, "ack_ms", "source_ms", "queue_ms"), row["seq"], batch_limit)
            taken, verified, fetch, put = (row[k] for k in keys)
            if (min(taken, verified, fetch, put) < 0 or fetch > verified + 1e-5
                    or taken + 1e-5 < row["ack_ms"] or taken + verified > row["source_ms"] + 1e-5
                    or put > row["queue_ms"] + 1e-5):
                raise ValueError("invalid input pipeline clocks")
            # Group members share the same dequeue and validation clocks.
            # Atomic model handoff also has one acceptance timestamp.
            clocks = (row["sent"] + taken / 1000, verified, fetch)
            if phase["source_pipeline"] and not overlap:
                clocks += (row["sent"] + (row["source_ms"] + put) / 1000,)
            if not remaining:
                expected_clocks = clocks
            elif any(abs(x - y) > 1e-7 for x, y in zip(clocks, expected_clocks, strict=True)):
                raise ValueError("inconsistent input batch clocks")
        if not remaining:
            remaining = expected = size
            groups += 1
            peak = max(peak, size)
        if size != expected:
            raise ValueError("inconsistent source group")
        remaining -= 1
        # A restored phase starts a fresh worker. No request may straddle
        # the cursor cut, even when a line has an otherwise valid digest.
        if prove_batches:
            if not pending:
                pending = batch = row["batch"]
                batches += 1
            if type(pending) is not int or not 1 <= pending <= batch_limit or row["batch"] != batch:
                raise ValueError("inconsistent model request")
            pending -= 1
        yield row
    if prove_batches and (pending or type(worker.get("batches")) is not int or batches != worker["batches"]):
        raise ValueError("model request count differs from archive")
    actual = phase.get("source_groups"), phase.get("source_peak")
    if (remaining or limit == 1 and actual != (None, None)
            or limit > 1 and (any(type(x) is not int for x in actual) or actual != (groups, peak))):
        raise ValueError("source groups do not match archive")


def _rows(path, lane, config, index, n):
    burst, interval = config["burst"], config["interval_ms"]
    width = ceil(n / burst / 10) * burst
    tail = n - ceil(1000 / interval) * burst
    offsets = Counter()
    phase = lane["phases"][0]
    merged = config.get("merge_rows", 0)
    batch_limit = config.get("limit", 8)
    send_groups = ceil(burst / config.get("kafka_batch", 1)) * (n // burst)
    shift = interval * index / config.get("runs", 2) if config.get("stagger") else 0
    if phase.get("ingress_groups") != send_groups or phase.get("offset_ms") != shift:
        raise ValueError("inconsistent batching or pacing")
    if "kafka_inflight" in config:
        peak = phase.get("peak_inflight_groups")
        if type(peak) is not int or not 1 <= peak <= min(send_groups, config["kafka_inflight"]):
            raise ValueError("inconsistent Kafka pipeline depth")
    commit_end = batch_end = prefix_end = commits = merged_commits = largest = 0
    previous = last_commit = last_release = last_early = None
    source = _source_groups(_records(path, lane, n), phase, config.get("source_batch", 1), batch_limit)
    if "receive_buffer" in config:
        if __package__:
            from .p4_receive_review import checked_batches
        else:
            from p4_receive_review import checked_batches
        source = checked_batches(source, config["receive_buffer"])
    for i, row in enumerate(source):
        _validate(row, _STAGES, i + 1, batch_limit)
        sent, durable, visible = row["sent"], row["durable"], row["visible"]
        lag, latency = row["schedule_lag_ms"], row["input_to_visible_ms"]
        if (min(row[k] for k in _STAGES) < 0 or latency < 0
                or previous and any(a < b for a, b in zip((sent, durable, visible), previous))
                or row["source_ms"] < row["ack_ms"] or row["ack_ms"] > row["durable_ms"]
                or not config.get("ack_overlap") and row["source_ms"] > row["durable_ms"]
                or row["preview_ms"] > row["durable_ms"]
                or not isclose(latency, (visible - sent) * 1000, abs_tol=1e-5)
                or not isclose(row["durable_ms"], (durable - sent) * 1000, abs_tol=1e-5)
                or not isclose(row["websocket_ms"], (visible - durable) * 1000, abs_tol=1e-5)
                or not isclose(row["planned_to_visible_ms"], latency + lag, abs_tol=1e-5)
                or not isclose(row["model_overhead_ms"], row["dispatch_ms"] + row["response_ms"], abs_tol=1e-5)):
            raise ValueError("inconsistent sample clock")
        previous = sent, durable, visible
        if "commits" not in phase or "commit_rows" not in row:
            raise ValueError("missing commit metadata")
        size = row["commit_rows"]
        if type(size) is not int or not 1 <= size <= (merged or batch_limit):
            raise ValueError("invalid commit size")
        ready = row.get("ready_rows") if config.get("ready_prefix") else row["batch"]
        if type(ready) is not int or not 1 <= ready <= row["batch"]:
            raise ValueError("invalid ready prefix length")
        if i == commit_end:
            commits += 1
            commit_end, commit_size, stamp = i + size, size, durable
            merged_commits += size > ready
            largest = max(size, largest)
        if i == batch_end:
            batch_end, batch_size = i + row["batch"], row["batch"]
        if i == prefix_end:
            prefix_end, prefix_size, checked = i + ready, ready, row.get("checked")
        if (size != commit_size or stamp != durable or row["batch"] != batch_size
                or prefix_size != ready or prefix_end > min(batch_end, commit_end)
                or config.get("ready_prefix") and (not checked or row["checked"] != checked)
                or not merged and size != batch_size):
            raise ValueError("inconsistent commit boundaries")
        if i == 0:
            first, first_lag = sent, lag
            if "kafka_inflight" in config and not isclose(
                    (first - phase["send_epoch"]) * 1000, shift + first_lag, abs_tol=1e-4):
                raise ValueError("inconsistent first dispatch")
        if not isclose((sent - first) * 1000 - (i // burst) * interval, lag - first_lag, abs_tol=1e-4):
            raise ValueError("inconsistent schedule")
        p = row["partition"]
        if type(p) is not int or not 0 <= p < 256 or type(row["offset"]) is not int or row["offset"] != offsets[p] + 1:
            raise ValueError("invalid sample offset")
        offsets[p] += 1
        decision = planned_decision = ordered = provisional = None
        if config.get("business_commit"):
            fields = ("committed_at", "committed_ms", "planned_to_committed_ms", "decision_write_ms")
            _validate(row, fields, i + 1, batch_limit)
            at, decision, planned_decision, write = (row[k] for k in fields)
            if (at < durable or last_commit is not None and at < last_commit
                    or not isclose(decision, (at - sent) * 1000, abs_tol=1e-5)
                    or not isclose(planned_decision, decision + lag, abs_tol=1e-5)
                    or write != row["journal_ms"] or at > phase["seal_start"]):
                raise ValueError("invalid COMMITTED clock")
            last_commit = at
            if "direct_delivery" in config:
                if "direct_delivery" not in phase["decision_worker"]:
                    raise ValueError("missing delivery policy")
                ordered = row["ordered_commit_ms"]
                release = sent + ordered / 1000
                if (release > phase["seal_start"] or last_release is not None and release < last_release - 1e-8):
                    raise ValueError("invalid release sequence")
                last_release = release
                if config.get("provisional"):
                    provisional = row["provisional_ms"]
                    if last_early is not None and row["provisional_at"] < last_early:
                        raise ValueError("invalid provisional sequence")
                    last_early = row["provisional_at"]
        elif "committed_at" in row or "committed_ms" in row:
            raise ValueError("unexpected business decision")
        yield (index, sent, visible, latency, latency + lag, lag,
               lag if i < width else None, lag if i >= n - width else None, lag if i >= tail else None,
               decision, planned_decision, ordered, provisional)
    if commits and (commit_end != n or phase["commits"] != commits or phase["merged_commits"] != merged_commits
                    or phase["largest_commit"] != largest):
        raise ValueError("commit totals differ from samples")
    parts = phase["partition_quotes"]
    if sum(parts.values()) != n or any(parts.get(str(p)) != count for p, count in offsets.items()):
        raise ValueError("partition receipt mismatch")


def _quantiles(db, where, args, column, count, qs=(.95,)):
    if not count:
        return [None] * len(qs)
    ranks = [(count - 1) * q for q in qs]
    selected = sorted({i for rank in ranks for i in (int(rank), ceil(rank))})
    values, start = {}, 0
    # Column names and filter fragments are private constants, never report input.
    sql = f"SELECT {column} FROM samples WHERE {where} AND {column} IS NOT NULL ORDER BY {column}"
    with closing(db.execute(sql, args)) as cursor:
        for i in selected:
            values[i] = next(islice(cursor, i - start, None))[0]
            start = i + 1
    return [values[int(r)] + (values[ceil(r)] - values[int(r)]) * (r - int(r)) for r in ranks]


def _stats(db, burst, verified, lane=None):
    where, args = ("1", ()) if lane is None else ("lane=?", (lane,))
    n, first, last, end, under, high, tail, early_n, late_n = db.execute(
        f"""SELECT count(*),min(sent),max(sent),max(visible),sum(latency<100),max(lag),max(tail),
                   count(early),count(late) FROM samples WHERE {where}""", args).fetchone()
    span, elapsed = (last - first, end - first) if n else (0, 0)
    if n and elapsed <= 0:
        raise ValueError("invalid archive elapsed time")
    backlog = peak = 0
    # Match the in-memory audit's conservative tie break: send before receipt.
    for (delta,) in db.execute(
            f"""SELECT delta FROM (SELECT sent AS t,1 AS delta FROM samples WHERE {where}
                UNION ALL SELECT visible,-1 FROM samples WHERE {where}) ORDER BY t,delta DESC""", args * 2):
        backlog += delta
        peak = max(peak, backlog)
    p50, p95, p99 = _quantiles(db, where, args, "latency", n, (.50, .95, .99))
    planned, = _quantiles(db, where, args, "planned", n)
    lag, = _quantiles(db, where, args, "lag", n)
    early, = _quantiles(db, where, args, "early", early_n)
    late, = _quantiles(db, where, args, "late", late_n)
    metrics = dict(sent=n, visible=n, verified=verified, span_s=span, elapsed_s=elapsed,
                   arrival_per_s=max(0, n - burst) / span if span else None,
                   visible_per_s=n / elapsed if n else None, backlog_max=peak, backlog_final=backlog,
                   p50_ms=p50, p95_ms=p95, p99_ms=p99, planned_to_visible_p95_ms=planned,
                   under_100_fraction=under / n if n else None, error_rate=(n - verified) / n if n else None)
    schedule = dict(lag_p95_ms=lag, lag_max_ms=high, first_p95_lag_ms=early, last_p95_lag_ms=late,
                    lag_growth_ms=late - early if n else None, last_second_max_lag_ms=tail)
    return metrics, schedule, (first, last)


def recovery_decisions(path, lanes, source_batch=1, batch_limit=8):
    """Check the two durable cursors, including the duplicate before the Savepoint."""
    try:
        lane, = lanes
        first, second = lane["phases"]
        n = lane["planned"]
        if not 2 <= n <= 256:
            return False
        positions = [0] * 7
        def restored_rows():
            with closing(_records(Path(path), lane, n)) as source:
                yield from _source_groups(islice(source, n // 2), first, source_batch, batch_limit)
                yield from _source_groups(source, second, source_batch, batch_limit)
        for i, row in enumerate(restored_rows()):
            _validate(row, ("committed_at", "committed_ms", "planned_to_committed_ms", "decision_write_ms",
                            "schedule_lag_ms", "journal_ms"), i + 1, batch_limit)
            part = row["partition"]
            if i == 0:
                duplicate = part
            if i == n // 2:
                if first["decision_worker"]["positions"] != positions:
                    return False
                positions[duplicate] += 1
            if type(part) is not int or not 0 <= part < 7:
                return False
            positions[part] += 1
            if (type(row["offset"]) is not int or positions[part] != row["offset"]
                    or row["committed_at"] < row["durable"]
                    or not isclose(row["committed_ms"], (row["committed_at"] - row["sent"]) * 1000, abs_tol=1e-5)
                    or not isclose(row["planned_to_committed_ms"], row["committed_ms"] + row["schedule_lag_ms"],
                                   abs_tol=1e-5)
                    or row["decision_write_ms"] != row["journal_ms"]):
                return False
        return second["decision_worker"]["positions"] == positions
    except (ValueError, KeyError, TypeError, OSError, IndexError, OverflowError):
        return False


def _decisions(db, lanes, column="decision"):
    if column not in ("decision", "ordered", "provisional"):
        raise ValueError("unknown subscription metric")

    def metrics(index=None):
        where, args = ("1", ()) if index is None else ("lane=?", (index,))
        n, first, last, slow = db.execute(
            f"SELECT count(*),min(sent),max(sent+{column}/1000.0),sum({column}>=100) FROM samples WHERE {where}",
            args).fetchone()
        p50, p95, p99 = _quantiles(db, where, args, column, n, (.5, .95, .99))
        planned, = _quantiles(db, where, args, "planned_decision" if column == "decision" else column + "+lag", n)
        return dict(rows=n, p50_ms=p50, p95_ms=p95, p99_ms=p99, planned_p95_ms=planned,
                    slow=slow, received_per_s=n / (last - first))

    runs = [dict(run=lane["run"], **metrics(i)) for i, lane in enumerate(lanes)]
    worst = max(r["p95_ms"] for r in runs)
    total = metrics()
    return dict(**total, runs=runs, worst_lane_p95_ms=worst, latency_ok=max(worst, total["p95_ms"]) < 100)


def stream_metrics(path, report, *, windows=None):
    """Verify one archive at a time. Only validated files contribute to the totals."""
    if path is None:
        raise ValueError("stream reports require their report path")
    path = Path(path)
    if path.is_symlink() or not path.is_file() or path.stat().st_nlink != 1:
        raise ValueError("expected a regular report file")
    config, lanes = report["config"], report.get("lanes", [])
    n = (config["seconds"] * 1000 // config["interval_ms"] + 2) * config["burst"]
    if n > 999_000 or len(lanes) > 8 or config["burst"] > 64 or config["interval_ms"] > 1000:
        raise ValueError("stream report exceeds the driver limits")
    audited, bounds = [], []
    with closing(_scratch()) as db:
        db.execute("CREATE TABLE samples(lane,sent,visible,latency,planned,lag,early,late,tail,"
                   "decision,planned_decision,ordered,provisional)")
        db.execute("CREATE INDEX by_lane ON samples(lane)")
        for index, lane in enumerate(lanes):
            reasons = []
            try:
                if type(lane.get("planned")) is not int or lane["planned"] != n:
                    raise ValueError("wrong archive count")
                if ("kafka_inflight" in config and config.get("stagger") and config.get("isolation") == "process"
                        and lane["phases"][0]["send_epoch"] != lanes[0]["phases"][0]["send_epoch"]):
                    raise ValueError("independent lanes do not share a common schedule")
                with db:
                    db.executemany("INSERT INTO samples VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
                                   _rows(path, lane, config, index, n))
            except (ValueError, KeyError, TypeError, AttributeError, IndexError, OSError, OverflowError, RecursionError):
                reasons.append("sample_archive")
            verified = lane.get("verified", 0)
            if type(verified) is not int or verified != n:
                reasons.append("count")
                verified = 0
            metrics, schedule, limits = _stats(db, config["burst"], verified if not reasons else 0, index)
            audited.append((metrics, schedule, reasons))
            bounds.append(limits)
        verified = sum(item[0]["verified"] for item in audited)
        metrics, schedule, (first, _) = _stats(db, config["burst"] * len(lanes), verified)
        if config.get("business_commit") and lanes and verified == n * len(lanes):
            metrics["business_committed"] = _decisions(db, lanes)
            if "direct_delivery" in config:
                metrics["ordered_commit"] = _decisions(db, lanes, "ordered")
            if config.get("provisional"):
                metrics["provisional"] = _decisions(db, lanes, "provisional")
        if windows is not None:
            metrics.update(windows(first, db.execute("SELECT sent,visible,latency,planned FROM samples")))
    return audited, metrics, schedule, bounds
