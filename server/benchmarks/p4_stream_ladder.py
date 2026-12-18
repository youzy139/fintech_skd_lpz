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
    from .p4_samples import _scratch, _validate
else:  # Direct p4_ladder.py invocation.
    from p4_samples import _scratch, _validate


_STAGES = ("ack_ms", "source_ms", "preview_ms", "feature_compute_ms", "queue_ms", "batch_wait_ms",
           "model_ms", "join_ms", "journal_ms", "durable_ms", "websocket_ms", "transaction_ms",
           "schedule_lag_ms", "journal_queue_ms", "journal_resume_ms", "admission_ms",
           "planned_to_visible_ms", "dispatch_ms", "response_ms", "model_overhead_ms", "verified_wait_ms")
_MAX_LINE = 65536


def _unique(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("duplicate sample field")
    return result


def _records(path, lane, n):
    run, archive = lane["run"], lane["sample_archive"]
    name = f"{run}.samples.jsonl"
    if (not re.fullmatch("[a-f0-9]{32}", run) or archive["file"] != name or "samples" in lane
            or any(type(archive[k]) is not int or archive[k] != n for k in ("rows", "sent", "visible"))
            or not re.fullmatch("[a-f0-9]{64}", archive["sha256"])):
        raise ValueError("invalid sample manifest")
    source = path.parent / name
    before = source.lstat()
    if (not stat.S_ISREG(before.st_mode) or before.st_nlink != 1 or source.is_symlink()
            or source.resolve(strict=True).parent != path.parent.resolve(strict=True)):
        raise ValueError("invalid sample path")
    digest = sha256()
    with source.open("rb") as stream:
        if not os.path.samestat(before, os.fstat(stream.fileno())):
            raise ValueError("sample path changed")
        for _ in range(n):
            raw = stream.readline(_MAX_LINE + 1)
            if len(raw) > _MAX_LINE or not raw.endswith(b"\n"):
                raise ValueError("missing or oversized sample")
            digest.update(raw)
            yield json.loads(raw.decode("utf-8"), object_pairs_hook=_unique)
        if stream.read(1) or digest.hexdigest() != archive["sha256"]:
            raise ValueError("invalid sample length or digest")


def _rows(path, lane, config, index, n):
    burst, interval = config["burst"], config["interval_ms"]
    width = ceil(n / burst / 10) * burst
    tail = n - ceil(1000 / interval) * burst
    offsets = Counter()
    phase = lane["phases"][0]
    merged = config.get("merge_rows", 0)
    send_groups = ceil(burst / config.get("kafka_batch", 1)) * (n // burst)
    shift = interval * index / config.get("runs", 2) if config.get("stagger") else 0
    if phase.get("ingress_groups") != send_groups or phase.get("offset_ms") != shift:
        raise ValueError("inconsistent batching or pacing")
    commit_end = batch_end = commits = merged_commits = largest = 0
    previous = None
    for i, row in enumerate(_records(path, lane, n)):
        _validate(row, _STAGES, i + 1)
        sent, durable, visible = row["sent"], row["durable"], row["visible"]
        lag, latency = row["schedule_lag_ms"], row["input_to_visible_ms"]
        if (type(row["seq"]) is not int or row["seq"] != i + 1 or row["batch"] > config.get("limit", 8)
                or min(row[k] for k in _STAGES) < 0 or latency < 0
                or previous and any(a < b for a, b in zip((sent, durable, visible), previous))
                or not row["ack_ms"] <= row["source_ms"] <= row["durable_ms"]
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
        if type(size) is not int or not 1 <= size <= (merged or 8):
            raise ValueError("invalid commit size")
        if i == commit_end:
            commits += 1
            commit_end, commit_size, stamp = i + size, size, durable
            merged_commits += size > row["batch"]
            largest = max(size, largest)
        if i == batch_end:
            batch_end, batch_size = i + row["batch"], row["batch"]
        if (size != commit_size or stamp != durable or row["batch"] != batch_size
                or batch_end > commit_end or not merged and size != batch_size):
            raise ValueError("inconsistent commit boundaries")
        if i == 0:
            first, first_lag = sent, lag
        if not isclose((sent - first) * 1000 - (i // burst) * interval, lag - first_lag, abs_tol=1e-4):
            raise ValueError("inconsistent schedule")
        p = row["partition"]
        if type(p) is not int or not 0 <= p < 256 or type(row["offset"]) is not int or row["offset"] != offsets[p] + 1:
            raise ValueError("invalid sample offset")
        offsets[p] += 1
        yield (index, sent, visible, latency, latency + lag, lag,
               lag if i < width else None, lag if i >= n - width else None, lag if i >= tail else None)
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
        db.execute("CREATE TABLE samples(lane,sent,visible,latency,planned,lag,early,late,tail)")
        db.execute("CREATE INDEX by_lane ON samples(lane)")
        for index, lane in enumerate(lanes):
            reasons = []
            try:
                if type(lane.get("planned")) is not int or lane["planned"] != n:
                    raise ValueError("wrong archive count")
                with db:
                    db.executemany("INSERT INTO samples VALUES(?,?,?,?,?,?,?,?,?)",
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
        if windows is not None:
            metrics.update(windows(first, db.execute("SELECT sent,visible,latency,planned FROM samples")))
    return audited, metrics, schedule, bounds
