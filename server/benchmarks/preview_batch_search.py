"""Offline burst latency for independent previews of one market day."""
from __future__ import annotations

import argparse
from copy import deepcopy
from dataclasses import asdict
from datetime import date, datetime, timezone
from hashlib import sha256
import json
import os
from pathlib import Path
import sys
from time import perf_counter_ns
from uuid import uuid4


LIMITS = (1, 2, 4, 8, 16, 32)
ORDERS = (LIMITS, LIMITS[::-1], (8, 1, 16, 2, 32, 4))
THREADS = ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS")
SERVER = Path(__file__).resolve().parents[1]


def _normalized(result):
    row = asdict(result)
    del row["replay_time"]
    if not row["state"] or row["state"]["trained_through"] >= row["event_time"]:
        raise ValueError("invalid model horizon")
    return row


def _burst(engine, snapshots, limit):
    from .preview_batch import BatchPreview

    # One fresh cursor per burst. Its first fit remains inside the measured window.
    batcher = BatchPreview(engine) if limit else None
    size = limit or 1
    output, available_ms = [], []
    start = perf_counter_ns()
    for pos in range(0, len(snapshots), size):
        chunk = snapshots[pos:pos + size]
        rows = batcher.preview_many(chunk) if batcher else [engine.preview(chunk[0])]
        elapsed = (perf_counter_ns() - start) / 1e6
        if len(rows) != len(chunk):
            raise ValueError("missing or extra preview")
        output.extend(rows)
        available_ms.extend([elapsed] * len(chunk))
    return output, available_ms, batcher.fallback_count if batcher else 0


def _summary(values):
    import numpy as np

    p50, p95, p99 = np.percentile(values, (50, 95, 99)).tolist()
    return dict(n=len(values), p50=p50, p95=p95, p99=p99, maximum=max(values),
                under_100=sum(ms < 100 for ms in values))


def _compare(catalog, config, day, refit, log):
    from app.services.replay_feed import _same
    from market_core.domain.replay import AssetObservation, ReplayDayInput
    from .preview_stream import _encode, prepare

    seed, quotes, template = prepare(catalog, config, day, "0" * 32)
    prices = [AssetObservation(q["code"], day, q["value"]) for q in quotes]
    if len(prices) != 31:
        raise ValueError("expected the 31-quote comparison workload")
    snapshots = [ReplayDayInput(day, tuple(prices[:count])) for count in range(1, len(prices) + 1)]
    baseline = deepcopy(template)
    outputs, times, _ = _burst(baseline, snapshots, None)
    expected = [_normalized(row) for row in outputs]
    if bool(baseline.fit_hits) != refit:
        raise ValueError("unexpected refit boundary")
    stamp = day.isoformat()
    print(json.dumps(dict(day=stamp, mode="sequential", available_ms=times, fit_hits=baseline.fit_hits)),
          file=log, flush=True)
    samples = {limit: [] for limit in LIMITS}
    fallbacks = dict.fromkeys(LIMITS, 0)
    for turn, order in enumerate(ORDERS, 1):
        for limit in order:
            results, elapsed, count = _burst(deepcopy(template), snapshots, limit)
            mismatches = [i for i, (actual, reference) in enumerate(zip(results, expected, strict=True), 1)
                          if not _same(_normalized(actual), reference)]
            print(json.dumps(dict(day=stamp, mode="batch", turn=turn, limit=limit, available_ms=elapsed,
                                  fallback_count=count, mismatched_sequences=mismatches)), file=log, flush=True)
            if mismatches:
                raise ValueError(f"preview mismatch on {stamp}, turn {turn}, limit {limit}, seq {mismatches}")
            samples[limit].extend(elapsed)
            fallbacks[limit] += count
    return dict(day=stamp, refit=refit, quotes=len(quotes), sequential=_summary(times),
                input_sha256=sha256(_encode([seed, *quotes])).hexdigest(),
                limits={limit: dict(**_summary(samples[limit]), fallback_count=fallbacks[limit])
                        for limit in LIMITS})


def run(root: Path, output: Path):
    # Set before importing NumPy, pandas or the model libraries in the CLI process.
    for key in THREADS:
        os.environ[key] = "1"
    if not output.resolve().is_relative_to((SERVER / "data").resolve()):
        raise ValueError("benchmark output must be under server/data")
    directory = output / uuid4().hex
    directory.mkdir(parents=True, exist_ok=False)
    print(directory, flush=True)
    report = dict(complete=False, started=datetime.now(timezone.utc).isoformat(), orders=ORDERS,
                  python=sys.version, threads={key: os.environ[key] for key in THREADS}, days=[])
    try:
        from threadpoolctl import threadpool_info, threadpool_limits
        from app.services.replay import ReplayDataCatalog
        from market_core.ingestion.assets import AssetRepository
        from .preview_batch import BatchPreview  # noqa: F401

        repo = AssetRepository(root)
        config = json.loads((SERVER / "config.example.json").read_text(encoding="utf-8"))
        with threadpool_limits(limits=1), (directory / "samples.jsonl").open("x", encoding="utf-8") as log:
            report["pools"] = [(p["internal_api"], p["num_threads"]) for p in threadpool_info()]
            if any(n != 1 for _, n in report["pools"]):
                raise RuntimeError("expected one thread per BLAS/OpenMP pool")
            catalog = ReplayDataCatalog([repo.load(item) for item in repo.catalog()])
            report["assets"] = len(catalog.series)
            for day, refit in ((date(2020, 4, 15), False), (date(2020, 4, 16), True)):
                result = _compare(catalog, config, day, refit, log)
                report["days"].append(result)
                print(json.dumps(result), flush=True)
        report["complete"] = True
    except Exception as exc:
        report["error"] = f"{type(exc).__name__}: {exc}"
        raise
    finally:
        with (directory / "summary.json").open("x", encoding="utf-8") as stream:
            json.dump(report, stream, allow_nan=False, indent=2)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    sys.path.insert(0, str(SERVER))
    run(args.root, args.output)
