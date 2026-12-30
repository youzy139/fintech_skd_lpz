"""Open-loop QuotePlan encoder calibration. No sockets, sinks, models or P4 results.

One worker emits every Nth deadline, irrespective of how late the previous event was.
The local sink hashes the actual canonical wire bytes, including a framing newline.
Per-second witnesses replace the full per-event archive only for this offline probe.
"""
from __future__ import annotations

import argparse
import asyncio
from dataclasses import asdict, dataclass
from datetime import date, datetime, timezone
from hashlib import sha256
import json
import multiprocessing as mp
import os
from pathlib import Path
import platform
from time import perf_counter_ns, process_time, sleep
from uuid import uuid4

from .p4_lane_barrier import make_barriers
from .p4_partitioned import QuotePlan
from .preview_stream import _encode

SECOND = 1_000_000_000
BIN = 100_000  # 100 us upper bounds, one overflow bin
RUN_LIMIT = 999_000
TARGET = 100_000


@dataclass(frozen=True)
class Schedule:
    rate: int = 104_000
    seconds: int = 61
    workers: int = 8
    max_lag_ms: int = 100

    def __post_init__(self):
        if (any(type(x) is not int for x in asdict(self).values()) or not 1 <= self.workers <= 16
                or not 1 <= self.seconds <= 300 or not 1 <= self.max_lag_ms <= 1000
                or not self.workers <= self.rate <= 500_000 or self.rate % self.workers):
            raise ValueError("invalid schedule: rate must be a multiple of workers")

    @property
    def quota(self):
        return self.rate // self.workers

    def lengths(self):
        """Interleave distinct run IDs instead of extending any Flink cursor."""
        total = self.quota * self.seconds
        runs = (total + RUN_LIMIT - 1) // RUN_LIMIT
        return [(total + runs - 1 - i) // runs for i in range(runs)]


def _percentiles(hist):
    total = sum(hist)
    result = {}
    for rank in (50, 95, 99):
        cumulative = 0
        for i, count in enumerate(hist):
            cumulative += count
            if cumulative * 100 >= total * rank:
                result[f"p{rank}"] = (i + 1) * BIN / 1e6 if total and i < len(hist) - 1 else None
                break
    return result


def _generate(cfg, index, plans, start, stream, stats, barrier, *, clock=perf_counter_ns, pause=sleep):
    """Measure completion of encoding and hashing. Keep all debt on the original timeline."""
    limit = cfg.max_lag_ms * 1_000_000
    hist = [0] * (limit // BIN + 1)
    actual = [0] * (cfg.seconds + 1)
    stats.update(origin_ns=start, generated=0, actual=actual, lag_hist=hist, max_lag_ns=0,
                 peak_due_unfinished=0, bytes=0)
    streams = len(plans)
    for segment in range(cfg.seconds):
        digest = sha256()
        first = segment * cfg.quota
        size = peak = 0
        try:
            for i in range(first, first + cfg.quota):
                if i % 128 == 0 and barrier.aborted:
                    raise InterruptedError("another encoder stopped")
                due = start + ((i * cfg.workers + index) * SECOND + cfg.rate - 1) // cfg.rate
                while (remaining := due - clock()) > 0:
                    pause(remaining / SECOND)
                payload = _encode(plans[i % streams][i // streams]) + b"\n"
                digest.update(payload)
                now = clock()
                if not i:
                    stats["first_ns"] = now
                stats["last_ns"] = now
                elapsed, lag = now - start, now - due
                # Include this event until its bytes are ready. Account for every
                # deadline missed during a stall, even across segment boundaries.
                due_count = min(cfg.quota * cfg.seconds, (elapsed * cfg.rate // SECOND - index) // cfg.workers + 1)
                stats["peak_due_unfinished"] = max(stats["peak_due_unfinished"], due_count - i)
                size += len(payload)
                actual[min(cfg.seconds, elapsed // SECOND)] += 1
                hist[min(lag // BIN, len(hist) - 1)] += 1
                stats["generated"] += 1
                peak = max(peak, lag)
                if lag >= limit:
                    raise TimeoutError("encoder exceeded its open-loop debt limit")
        finally:
            stats["bytes"] += size
            stats["max_lag_ns"] = max(stats["max_lag_ns"], peak)
            stream.write(_encode(dict(second=segment, first_index=first, rows=stats["generated"] - first,
                                      bytes=size, sha256=digest.hexdigest(), max_lag_ns=peak,
                                      last_ns=stats.get("last_ns"))) + b"\n")
            stream.flush()


def _write(path, data):
    with path.open("xb") as output:
        output.write(_encode(data) + b"\n")


def _trace(path, cfg, lane):
    digest = sha256()
    size = peak = last = 0
    with path.open("rb") as stream:
        for second in range(cfg.seconds):
            raw = stream.readline(1025)
            row = json.loads(raw)
            if (len(raw) > 1024 or _encode(row) + b"\n" != raw or row["second"] != second
                    or row["first_index"] != second * cfg.quota or row["rows"] != cfg.quota
                    or row["last_ns"] < last or row["bytes"] <= 0 or row["max_lag_ns"] < 0
                    or len(row["sha256"]) != 64 or len(bytes.fromhex(row["sha256"])) != 32):
                raise ValueError("invalid load segment")
            peak = max(peak, row["max_lag_ns"])
            size += row["bytes"]
            last = row["last_ns"]
            digest.update(raw)
        if stream.read(1) or (size, peak, last) != (lane["bytes"], lane["max_lag_ns"], lane["last_ns"]):
            raise ValueError("segment totals disagree")
    return digest.hexdigest()


def _worker(root, cfg, index, base, runs, barrier):
    trace = root / f"{index}.jsonl"
    stats = dict(index=index, pid=os.getpid(), complete=False)
    try:
        plans = [QuotePlan([dict(item, run_id=run) for item in base], n)
                 for run, n in zip(runs, cfg.lengths(), strict=True)]
        barrier.bind(index)
        with trace.open("xb") as stream:
            origin = asyncio.run(barrier.start_time(perf_counter_ns() / SECOND))
            cpu = process_time()
            _generate(cfg, index, plans, round(origin * SECOND), stream, stats, barrier)
            stats.update(active_cpu_s=process_time() - cpu, complete=True)
    except BaseException as exc:
        barrier.abort()
        stats.update(error=type(exc).__name__)
        raise
    finally:
        stats["cpu_s"] = process_time()
        _write(root / f"{index}.json", stats)


def _summarize(cfg, lanes):
    if (len(lanes) != cfg.workers or len({r["pid"] for r in lanes}) != cfg.workers
            or len({r.get("origin_ns") for r in lanes}) != 1):
        raise ValueError("encoder identities or clocks disagree")
    for i, r in enumerate(lanes):
        if (r["exitcode"] != 0 or r["index"] != i or not r["complete"] or r["pid"] <= 0
                or r["generated"] != cfg.quota * cfg.seconds or len(r["actual"]) != cfg.seconds + 1
                or sum(r["actual"]) != sum(r["lag_hist"]) or sum(r["actual"]) != r["generated"]
                or r["max_lag_ns"] >= cfg.max_lag_ms * 1_000_000 or r["lag_hist"][-1]):
            raise ValueError("incomplete generator")
    total = cfg.rate * cfg.seconds
    hist = list(map(sum, zip(*(r["lag_hist"] for r in lanes), strict=True)))
    *actual, tail = map(sum, zip(*(r["actual"] for r in lanes), strict=True))
    elapsed = (max(r["last_ns"] for r in lanes) - lanes[0]["origin_ns"]) / SECOND
    overlap = (min(r["last_ns"] for r in lanes) - max(r["first_ns"] for r in lanes)) / SECOND
    debt, produced = [], 0
    for second, count in enumerate(actual, 1):
        produced += count
        debt.append(second * cfg.rate - produced)
    if min(debt) < 0 or debt[-1] != tail:
        raise ValueError("events outside schedule")
    rate = total / max(elapsed, cfg.seconds)
    return dict(generated=total, encoded_bytes=sum(r["bytes"] for r in lanes), generated_per_second=actual,
                deadline_debt=debt, after_window=tail, overlap_s=overlap,
                rate_with_drain=rate, rate_in_window=produced / cfg.seconds,
                lag_upper_ms=_percentiles(hist), max_lag_ms=max(r["max_lag_ns"] for r in lanes) / 1e6,
                active_cpu_s=sum(r["active_cpu_s"] for r in lanes),
                encoder_over_100k=overlap >= 60 and min(actual) > TARGET and rate > TARGET)


def _panel():
    from app.services.replay import ReplayDataCatalog
    from market_core.ingestion.assets import AssetRepository
    from .preview_stream import prepare

    server = Path(__file__).resolve().parents[1]
    config = json.loads((server / "config.example.json").read_text(encoding="utf-8"))
    repo = AssetRepository(server.parent / "competition-data")
    catalog = ReplayDataCatalog([repo.load(meta) for meta in repo.catalog()])
    _, base, _ = prepare(catalog, config, date(2020, 4, 16), "0" * 32)
    return base


def run(cfg, root, panel=_panel):
    from .p4_lane_process import _join

    root.mkdir(exist_ok=False)
    started = perf_counter_ns()
    ctx = mp.get_context("spawn")
    barrier, _ = make_barriers(ctx, cfg.workers)
    children, lanes = [], []
    report = dict(scope="offline QuotePlan encoding + SHA-256 only", p4_closed=False, complete=False,
                  started=datetime.now(timezone.utc).isoformat(), config=asdict(cfg), lanes=lanes,
                  python=platform.python_version(), source_sha256=sha256(Path(__file__).read_bytes()).hexdigest())
    try:
        base = panel()
        runs = [[uuid4().hex for _ in cfg.lengths()] for _ in range(cfg.workers)]
        report.update(daily_assets=len(base), day=base[0]["day"], panel_sha256=sha256(_encode(base)).hexdigest(),
                      runs=runs, rows_per_run=cfg.lengths())
        if len(base) > min(cfg.lengths()):
            raise ValueError("plan shorter than the asset panel")
        try:
            for i, ids in enumerate(runs):
                child = ctx.Process(target=_worker, args=(root, cfg, i, base, ids, barrier))
                child.start()
                children.append(child)
            deadline = started + (cfg.seconds + 120) * SECOND
            while any(p.is_alive() for p in children):
                if (barrier.aborted or any(p.exitcode not in (None, 0) for p in children)
                        or perf_counter_ns() > deadline):
                    barrier.abort()
                    break
                sleep(.05)
        finally:
            if any(p.is_alive() for p in children):
                barrier.abort()
            _join(children, barrier, grace=5)
            for i, child in enumerate(children):
                lane = dict(index=i, pid=child.pid, exitcode=child.exitcode, unknown_counts=True)
                lanes.append(lane)
                child.close()
                summary = root / f"{i}.json"
                if summary.is_file():
                    stats = json.loads(summary.read_bytes())
                    if stats["pid"] != lane["pid"] or stats["index"] != i:
                        raise ValueError("encoder identity mismatch")
                    lane.update(stats, unknown_counts="generated" not in stats)
        if barrier.aborted:
            raise RuntimeError("encoder failed")
        for i, lane in enumerate(lanes):
            lane["trace_sha256"] = _trace(root / f"{i}.jsonl", cfg, lane)
        report["result"] = _summarize(cfg, lanes)
        report["startup_s"] = (lanes[0]["origin_ns"] - started) / SECOND
        report["complete"] = True
        return report
    except BaseException as exc:
        report["error"] = type(exc).__name__
        raise
    finally:
        report["wall_s"] = (perf_counter_ns() - started) / SECOND
        _write(root / "report.json", report)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for key, default in asdict(Schedule()).items():
        parser.add_argument("--" + key.replace("_", "-"), type=int, default=default)
    cfg = Schedule(**vars(parser.parse_args()))
    root = Path(__file__).resolve().parents[1] / "data" / ("rt12-load-" + uuid4().hex[:12])
    print(root, flush=True)
    print(json.dumps(run(cfg, root)["result"], allow_nan=False))


if __name__ == "__main__":
    main()
