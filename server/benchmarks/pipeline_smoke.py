"""Paired ABBA input scheduling or storage comparison, then a separate recovery run."""
from __future__ import annotations

import argparse
import asyncio
from datetime import date, timedelta
import json
from math import isfinite
from pathlib import Path
from time import monotonic
from uuid import uuid4

from .compare_compute_ahead import distribution, summarize
from .pool_smoke import AssetRepository, DAYS, ModelPool, ReplayDataCatalog, prewarm, replay


FIELDS = ("input_wait_ms", "ready_to_applied_ms", "applied_ms", "model_ms", "storage_ms", "original_read_ms")


def _setup():
    config = json.loads(Path("/app/server/config.example.json").read_text(encoding="utf-8"))
    repo = AssetRepository(Path("/data/competition"))
    catalog = ReplayDataCatalog([repo.load(m) for m in repo.catalog()])
    plans = {str(y): [str(date(y, 4, 12) + timedelta(days=i)) for i in range(DAYS)] for y in (2020, 2018)}
    return (catalog, config), plans, prewarm(catalog, config, plans)


def _metrics(rows):
    result = {}
    for field in FIELDS:
        values = [row.get(field) for row in rows]
        if not values or any(type(v) not in (int, float) or not isfinite(v) or v < 0 for v in values):
            raise ValueError(f"invalid timing: {field}")
        result[field] = dict(n=len(values), **distribution(values), max=max(values),
                             under_100_ratio=sum(v < 100 for v in values) / len(values))
    return result


def _validate(root, report, pipeline, restore, plans):
    # Also verify the committed path's ordered events, per-day digests, late outputs,
    # final group positions and Savepoint for every phase, including the prefix.
    digests, _ = summarize(root, ahead=True, restore=restore)
    stats = report["authority"]
    lanes = report["lanes"]
    dates = {days[0]: days for days in plans.values()}
    if (report["pipeline"] is not pipeline or report["incremental"] is not True or not stats["complete"]
            or len(lanes) != 2 or {lane["first"] for lane in lanes} != dates.keys()):
        raise ValueError("unexpected pipeline configuration or calendar")
    runs = {lane["run"] for lane in lanes}
    if stats["candidate_ends"] != dict.fromkeys(runs, DAYS):
        raise ValueError("wrong candidate tail")
    expected = [(lane["run"], day) for lane in lanes for day in dates[lane["first"]]]
    rows = stats["rows"]
    if ([(r["run"], r["day"]) for r in rows] != expected or stats["exact"] != len(expected)
            or any(r["exact"] is not True or r["matched"] is not True for r in rows)):
        raise ValueError("missing, unordered or inexact decision")
    _metrics(rows)
    first = stats["first_to_applied_ms"]
    if type(first) not in (int, float) or not isfinite(first) or first < 0:
        raise ValueError("invalid first-to-applied timing")
    fault = "published" if restore else None
    if (report["fault"] != fault or stats["crash"] != fault or stats["exits"] != ([93, 0] if restore else [0])
            or stats["duplicates"] != int(restore) or len(stats["checkouts"]) != 1 + int(restore)):
        raise ValueError("unexpected publication or recovery")
    if restore:
        before, after = stats["epochs"]
        if (any(after[r] <= before[r] for r in runs)
                or stats["checkouts"][0]["worker"] == stats["checkouts"][1]["worker"]):
            raise ValueError("missing worker takeover")
    return digests


async def run(results=Path("/results"), journal=None):
    directory = results / ("pipeline-" + uuid4().hex)
    directory.mkdir(exist_ok=False)
    print(directory, flush=True)
    started = monotonic()
    summary = dict(complete=False, cases=[])
    a, b = ("bind", "volume") if journal is not None else ("baseline", "pipeline")
    groups = {a: [], b: []}
    cases = ((a, a), (b, b), (b + "-repeat", b), (a + "-repeat", a), ("published-restore", b))
    reference = None
    try:
        shared, plans, snapshot = _setup()
        summary["history_setup_ms"] = (monotonic() - started) * 1000
        async with ModelPool(snapshot, plans) as pool:
            summary["pool"] = pool.stats
            for name, group in cases:
                restore = name == "published-restore"
                pipeline = journal is not None or group == b
                storage = journal if group == b else None
                case = dict(name=name, pipeline=pipeline, journal=storage is not None, restore=restore, complete=False)
                summary["cases"].append(case)
                root, report = await replay(
                    restore=restore, fault="published" if restore else None, pipeline=pipeline,
                    visibility="coordinated", chain_windows=True, compute_ahead=True, authority=True,
                    pool=pool, incremental=True, shared=shared, journal=storage,
                )
                case["directory"] = root.name
                stats = report["authority"]
                case["authority"] = {k: v for k, v in stats.items() if k != "rows"}
                case["jobs"] = [{k: v for k, v in job.items()
                                 if k in ("phase", "savepoint", "offsets") or k.endswith("_ms") and isinstance(v, (int, float))}
                                for job in report["jobs"]]
                digests = _validate(root, report, pipeline, restore, plans)
                if reference is None:
                    reference = digests
                elif digests != reference:
                    raise ValueError("daily outputs changed between runs")
                if not restore:
                    groups[group].extend(stats["rows"])
                case["complete"] = True
            workers = [c["authority"]["checkouts"][0]["worker"] for c in summary["cases"][:4]]
            if len(set(workers)) != 2 or workers[:2] != workers[2:]:
                raise ValueError("ABBA did not reuse both workers")
        summary["aggregate"] = {name: _metrics(rows) for name, rows in groups.items()}
        summary["complete"] = True
    finally:
        summary["elapsed_ms"] = (monotonic() - started) * 1000
        with (directory / "summary.json").open("x", encoding="utf-8") as output:
            json.dump(summary, output, indent=2)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--compare-storage", action="store_true",
                        help="keep pipeline scheduling fixed and compare the bind mount with /journal")
    args = parser.parse_args(argv)
    asyncio.run(run(results=Path("/results"), journal=Path("/journal") if args.compare_storage else None))


if __name__ == "__main__":
    main()
