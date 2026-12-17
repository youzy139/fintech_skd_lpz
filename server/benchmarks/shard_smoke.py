"""Compare decision database layouts or writer ownership with partitioned publishers."""
from __future__ import annotations

import argparse
import asyncio
from hashlib import sha256
import json
from pathlib import Path
from time import monotonic
from uuid import uuid4

from .delivery_diagnostics import _distribution, summarize
from .delivery_smoke import _valid, delivery_metrics
from .pipeline_smoke import ModelPool, _setup, _validate, replay


def _archive(root, report, sharded):
    runs = {lane["run"] for lane in report["lanes"]}
    names = {"contract.txt", "runs.json", "inbox.sqlite"}
    if sharded:
        names.add("shards.json")
        names.update(f"authority-{run}.sqlite" for run in runs)
    else:
        names.add("authority.sqlite")
    hashes = report["archive_sha256"]
    if len(runs) != 2 or names != hashes.keys():
        raise ValueError("wrong database archive set")
    for name, digest in hashes.items():
        if Path(name).name != name or sha256((root / name).read_bytes()).hexdigest() != digest:
            raise ValueError("database archive digest mismatch")
    return hashes


def _aggregate(rows):
    # Only pool row-level durations. Rates and absolute clocks stay per case.
    metrics = delivery_metrics(rows)
    for field in ("commit_lock_ms", "mark_lock_ms", "inbox_lock_ms", "queue_wait_ms",
                  "offer_wait_ms", "oldest_ms", "queued", "outbox_read_ms", "kafka_ack_ms",
                  "mark_ms", "inbox_ms"):
        metrics[field] = _distribution([r[field] for r in rows])
    for path in ("direct", "applied"):
        metrics[f"model_to_{path}_ms"] = _distribution([
            r[f"{path}_ms"] - (r["committed_ms"] - r["storage_ms"]) for r in rows
        ])
    return metrics


async def run(results=Path("/results"), *, owned=False):
    directory = results / ("shard-" + uuid4().hex)
    directory.mkdir(exist_ok=False)
    print(directory, flush=True)
    started = monotonic()
    summary = dict(complete=False, cases=[], compact=True, subscribe=True, partitioned=True,
                   single_writer=False, owned=owned)
    a, b = ("split", "owned") if owned else ("shared", "sharded")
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
                sharded = owned or group == b
                per_run_writer = owned and group == b
                case = dict(name=name, sharded=sharded, owned=per_run_writer, restore=restore, complete=False)
                summary["cases"].append(case)
                root, report = await replay(
                    restore=restore, fault="published" if restore else None, pipeline=True,
                    visibility="coordinated", chain_windows=True, compute_ahead=True, authority=True,
                    pool=pool, incremental=True, shared=shared, journal=Path("/journal"),
                    compact=True, subscribe=True, partitioned=True, single_writer=False,
                    sharded=sharded, owned=per_run_writer,
                )
                case["directory"] = root.name
                stats = report["authority"]
                case["authority"] = {k: v for k, v in stats.items() if k != "rows"}
                case["jobs"] = [{k: v for k, v in job.items() if k in ("phase", "savepoint", "offsets")
                                 or k.endswith("_ms") and isinstance(v, (int, float))} for job in report["jobs"]]
                if (report["sharded"] is not sharded or report["owned"] is not per_run_writer
                        or report["compact"] is not True
                        or report["subscribe"] is not True or report["partitioned"] is not True
                        or report["single_writer"] is not False or report.get("merge_only", False)):
                    raise ValueError("unexpected database or publisher mode")
                digests = _validate(root, report, True, restore, plans)
                case["archive_sha256"] = _archive(root, report, sharded)
                if reference is None:
                    reference = digests
                elif digests != reference:
                    raise ValueError("daily outputs changed between runs")
                if not _valid(stats.get("first_to_direct_ms")):
                    raise ValueError("invalid first-to-direct timing")
                case["authority"].update(delivery_metrics(stats["rows"], restore))
                if not restore:
                    case["diagnostics"] = summarize(stats["rows"])
                    groups[group].extend(stats["rows"])
                case["complete"] = True
            workers = [c["authority"]["checkouts"][0]["worker"] for c in summary["cases"][:4]]
            if len(set(workers)) != 2 or workers[:2] != workers[2:]:
                raise ValueError("ABBA did not reuse both workers")
        summary["aggregate"] = {name: _aggregate(rows) for name, rows in groups.items()}
        summary["complete"] = True
    finally:
        summary["elapsed_ms"] = (monotonic() - started) * 1000
        with (directory / "summary.json").open("x", encoding="utf-8") as output:
            json.dump(summary, output, indent=2)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--owned", action="store_true",
                        help="compare split writers with one writer per run, keeping databases sharded")
    args = parser.parse_args(argv)
    asyncio.run(run(owned=args.owned))


if __name__ == "__main__":
    main()
