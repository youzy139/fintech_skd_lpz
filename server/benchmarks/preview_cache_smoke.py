"""ABBA comparison on increasing intraday snapshots from read-only daily data."""
from __future__ import annotations

import argparse
from copy import deepcopy
from dataclasses import asdict, replace
from datetime import date
import json
from pathlib import Path
from time import perf_counter

import numpy as np

from app.services.replay import ReplayDataCatalog
from market_core.domain.replay import ReplayDayInput
from market_core.ingestion.assets import AssetRepository
from .incremental_engine import make_incremental
from .preview_engine import PreviewEngine


def compare(closed, snapshots, log):
    expected = []
    stats = {"baseline": [], "cached": []}
    for turn, mode in enumerate(("baseline", "cached", "cached", "baseline")):
        start = perf_counter()
        cache = PreviewEngine(closed, snapshots[0].event_date) if mode == "cached" else None
        for i, batch in enumerate(snapshots):
            output = cache.preview(batch) if cache else deepcopy(closed).advance(batch)
            elapsed = (perf_counter() - start) * 1000
            if not output.state or output.state["trained_through"] >= output.event_time:
                raise ValueError("preview did not produce a valid state")
            stats[mode].append(elapsed)
            result = replace(output, replay_time="")
            if turn == 0:
                expected.append(result)
            elif result != expected[i]:
                a, b = asdict(result), asdict(expected[i])
                differences = {k: (a[k], b[k]) for k in a if a[k] != b[k]}
                raise ValueError(f"preview mismatch at {turn}/{i}: {differences}")
            print(json.dumps(dict(day=batch.event_date.isoformat(), turn=turn, mode=mode, step=i,
                                  ms=elapsed, hit_count=cache.fit_hits if cache else 0,
                                  version=output.model_version)), file=log, flush=True)
            start = perf_counter()
    return {k: dict(n=len(v), total=sum(v), p=np.percentile(v, [50, 95, 99]).tolist()) for k, v in stats.items()}


def main(root: Path, output: Path):
    repo = AssetRepository(root)
    catalog = ReplayDataCatalog([repo.load(item) for item in repo.catalog()])
    settings = Path(__file__).resolve().parents[1] / "config.example.json"
    config = json.loads(settings.read_text(encoding="utf-8"))
    start = date(2020, 4, 15)
    closed = make_incremental(catalog.build_engine(config["model"], config["alerts"], start))
    print("assets", len(catalog.series), "input", catalog.input_version(date(2020, 4, 30)), flush=True)
    with output.open("x", encoding="utf-8") as log:
        modes = set()
        for day in (d for d in catalog.dates if start <= d <= date(2020, 4, 30)):
            batch = catalog.read(day)
            model = closed.model_session.model
            refit = (len(closed.features) - model.minimum_history) % model.refit_interval == 0
            if refit not in modes:
                items = [o for o in batch.observations if o.code in closed._codes]
                complete = {code for code, col in zip(closed._codes, np.stack(closed._closes).T, strict=True)
                            if np.all(col > 0)}
                items.sort(key=lambda o: (o.code not in complete, o.code))
                if len(items) > 1:
                    snapshots = [ReplayDayInput(day, tuple(items[:i])) for i in range(1, len(items) + 1)]
                    result = compare(closed, snapshots, log)
                    print(day, "refit", refit, json.dumps(result), flush=True)
                    modes.add(refit)
            closed.advance(batch)
            if len(modes) == 2:
                break
        if modes != {True, False}:
            raise RuntimeError("missing ordinary or refit day")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    main(args.root, args.output)
