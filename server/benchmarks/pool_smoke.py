"""Resident authority and incremental-window smoke, using isolated topics per attempt."""
from __future__ import annotations

import asyncio
from datetime import date, timedelta
import json
from pathlib import Path
from time import monotonic
from uuid import uuid4

from app.services.replay import ReplayDataCatalog
from market_core.ingestion.assets import AssetRepository
from .authority_worker import prewarm
from .model_pool import ModelPool
from .resident_replay import DAYS, main as replay


async def run():
    directory = Path("/results") / ("pool-" + uuid4().hex)
    directory.mkdir(exist_ok=False)
    print(directory, flush=True)
    started = monotonic()
    summary = dict(complete=False, cases=[])
    try:
        config = json.loads(Path("/app/server/config.example.json").read_text(encoding="utf-8"))
        repo = AssetRepository(Path("/data/competition"))
        catalog = ReplayDataCatalog([repo.load(m) for m in repo.catalog()])
        plans = {str(y): [str(date(y, 4, 12) + timedelta(days=i)) for i in range(DAYS)]
                 for y in (2020, 2018)}
        snapshot = prewarm(catalog, config, plans)
        summary["history_setup_ms"] = (monotonic() - started) * 1000

        async def case(name, pool=None, incremental=False, fault=None):
            root, report = await replay(restore=bool(fault), visibility="coordinated", chain_windows=True,
                                        compute_ahead=True, authority=True, warm_authority=pool is None,
                                        pool=pool, incremental=incremental, fault=fault, shared=(catalog, config))
            stats = report["authority"]
            if not report["complete"] or not stats["complete"] or len(stats["rows"]) != 2 * DAYS:
                raise RuntimeError("incomplete authority validation")
            summary["cases"].append(dict(name=name, directory=root.name,
                                         **{key: value for key, value in stats.items() if key != "rows"}))

        await case("spawn")
        async with ModelPool(snapshot, plans) as pool:
            summary["pool"] = pool.stats
            await case("resident", pool)
            await case("incremental", pool, True)
            await case("incremental-repeat", pool, True)
            await case("resident-repeat", pool)
            await case("published-restore", pool, True, "published")
            workers = [item["checkouts"][0]["worker"] for item in summary["cases"][1:5]]
            if len(set(workers)) != 2 or workers[:2] != workers[2:]:
                raise RuntimeError("resident worker reuse was not verified")
        summary["complete"] = True
    finally:
        summary["elapsed_ms"] = (monotonic() - started) * 1000
        with (directory / "summary.json").open("x", encoding="utf-8") as output:
            json.dump(summary, output, indent=2)


if __name__ == "__main__":
    asyncio.run(run())
