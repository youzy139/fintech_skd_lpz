"""Compare original and compact delivery with the same read-only subscriber."""
from __future__ import annotations

import asyncio
import json
from math import isfinite
from pathlib import Path
from time import monotonic
from uuid import uuid4

from .pipeline_smoke import ModelPool, _metrics, _setup, _validate, distribution, replay


def _valid(value):
    return type(value) in (float, int) and isfinite(value) and value >= 0


def delivery_metrics(rows, restore=False):
    result = _metrics(rows)
    for field in ("direct_ms", "committed_ms"):
        values = [row.get(field) for row in rows]
        if restore and field == "committed_ms":
            values = [v for v in values if v is not None]
        if not values or not all(map(_valid, values)):
            raise ValueError(f"invalid timing: {field}")
        result[field] = dict(n=len(values), **distribution(values), max=max(values),
                             under_100_ratio=sum(v < 100 for v in values) / len(values))
    return result


async def run(results=Path("/results"), *, merge_only=False, partitioned=False, single_writer=False):
    if single_writer and not partitioned:
        raise ValueError("single writer requires partitioned publication")
    if merge_only and partitioned:
        raise ValueError("choose a single delivery comparison")
    directory = results / ("delivery-" + uuid4().hex)
    directory.mkdir(exist_ok=False)
    print(directory, flush=True)
    started = monotonic()
    summary = dict(complete=False, cases=[], merge_only=merge_only, partitioned=partitioned, single_writer=single_writer)
    groups = {"original": [], "compact": []}
    cases = (("original", False), ("compact", True), ("compact-repeat", True),
             ("original-repeat", False), ("published-restore", True))
    reference = None
    try:
        shared, plans, snapshot = _setup()
        summary["history_setup_ms"] = (monotonic() - started) * 1000
        async with ModelPool(snapshot, plans) as pool:
            summary["pool"] = pool.stats
            for name, compact in cases:
                restore = name == "published-restore"
                case = dict(name=name, compact=compact, subscribe=True, restore=restore, complete=False)
                summary["cases"].append(case)
                root, report = await replay(
                    restore=restore, fault="published" if restore else None, pipeline=True,
                    visibility="coordinated", chain_windows=True, compute_ahead=True, authority=True,
                    pool=pool, incremental=True, shared=shared, journal=Path("/journal"),
                    compact=compact, subscribe=True, merge_only=compact and merge_only,
                    partitioned=compact and partitioned, single_writer=compact and single_writer,
                )
                case["directory"] = root.name
                stats = report["authority"]
                case["authority"] = {k: v for k, v in stats.items() if k != "rows"}
                case["jobs"] = [{k: v for k, v in job.items() if k in ("phase", "savepoint", "offsets")
                                 or k.endswith("_ms") and isinstance(v, (int, float))} for job in report["jobs"]]
                if report["compact"] is not compact or report.get("subscribe", True) is not True:
                    raise ValueError("unexpected delivery mode")
                if report.get("merge_only", False) != (compact and merge_only):
                    raise ValueError("wrong publisher mode")
                if report.get("partitioned", False) != (compact and partitioned):
                    raise ValueError("wrong partitioned mode")
                if report.get("single_writer", False) != (compact and single_writer):
                    raise ValueError("wrong writer mode")
                digests = _validate(root, report, True, restore, plans)
                if reference is None:
                    reference = digests
                elif reference != digests:
                    raise ValueError("daily outputs changed between runs")
                if not _valid(stats.get("first_to_direct_ms")):
                    raise ValueError("invalid first-to-direct timing")
                case["authority"].update(delivery_metrics(stats["rows"], restore))
                if not restore:
                    from .delivery_diagnostics import summarize
                    case["diagnostics"] = summarize(stats["rows"])
                    groups["compact" if compact else "original"].extend(stats["rows"])
                case["complete"] = True
            workers = [c["authority"]["checkouts"][0]["worker"] for c in summary["cases"][:4]]
            if len(set(workers)) != 2 or workers[:2] != workers[2:]:
                raise ValueError("ABBA did not reuse both workers")
        summary["aggregate"] = {name: delivery_metrics(rows) for name, rows in groups.items()}
        summary["complete"] = True
    finally:
        summary["elapsed_ms"] = (monotonic() - started) * 1000
        with (directory / "summary.json").open("x", encoding="utf-8") as output:
            json.dump(summary, output, indent=2)


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--merge-only", action="store_true", help="combine lease and decision, keep serial publication")
    parser.add_argument("--partitioned", action="store_true", help="dedicated publisher loop with one FIFO per run")
    parser.add_argument("--single-writer", action="store_true", help="serialize database work on the decision loop")
    asyncio.run(run(**vars(parser.parse_args())))
