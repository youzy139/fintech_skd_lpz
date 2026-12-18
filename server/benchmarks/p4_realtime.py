"""Multi-run, isolated Nginx -> Kafka -> Flink -> model -> Journal -> Nginx WS measurement."""
from __future__ import annotations

import argparse
import asyncio
from collections import Counter
from contextlib import AsyncExitStack, ExitStack, asynccontextmanager
from copy import deepcopy
from datetime import date, datetime, timedelta, timezone
from hashlib import sha256
import json
import os
from pathlib import Path
import platform
from time import perf_counter as clock, process_time
from uuid import uuid4

from app.services.replay import ReplayDataCatalog
from market_core.ingestion.assets import AssetRepository
from .adaptive_batch import AdaptiveBatchPolicy
from .journal_lane import JournalLane
from .p4_gateway import Stream, check_item, connect, gateway, page
from .p4_partitioned import Job, Partitioned, workload
from .preview_commit import _verify_prefix
from .preview_journal import Journal
from .preview_model_process import resident
from .preview_result_service import PreviewResultService, final_digest
from .preview_stream import _encode, prepare
from .realtime_features import distribution

STAGES = ("input_to_visible_ms", "ack_ms", "source_ms", "preview_ms", "feature_compute_ms",
          "queue_ms", "batch_wait_ms", "model_ms", "join_ms", "journal_ms", "durable_ms",
          "websocket_ms", "transaction_ms", "schedule_lag_ms", "journal_queue_ms",
          "journal_resume_ms", "admission_ms", "planned_to_visible_ms",
          "dispatch_ms", "response_ms", "model_overhead_ms")


def utc():
    return datetime.now(timezone.utc).isoformat()


def summary(groups, recovery=False):
    rows = [row for group in groups for row in group]
    if not rows or any(not group for group in groups):
        raise ValueError("no full samples")
    span = min(group[-1]["sent"] for group in groups) - max(group[0]["sent"] for group in groups)
    elapsed = max(row["visible"] for row in rows) - min(row["sent"] for row in rows)
    valid = not recovery and span >= 60
    if elapsed <= 0 or any(row["sent"] > row["durable"] or row["durable"] > row["visible"] for row in rows):
        raise ValueError("invalid delivery clock")
    return dict(samples=len(rows), overlap_s=span, elapsed_with_drain_s=elapsed, sustained=valid,
                verified_previews_per_s=len(rows) / elapsed, under_100=sum(r["input_to_visible_ms"] < 100 for r in rows),
                batch_sizes=dict(Counter(r["batch"] for r in rows)),
                stages={key: distribution([row[key] for row in rows]) for key in STAGES})


@asynccontextmanager
async def writer(path, run, contract, services, create, *, worker=False):
    resources = ExitStack()
    async with JournalLane(worker, on_close=resources.close) as lane:

        def open_writer():
            journal = Journal(path, run, contract, create=create)
            resources.callback(journal.close)
            service = resources.enter_context(
                PreviewResultService(journal, run, contract, lease_ttl_ms=15000, lane=lane))
            lease = service.acquire(uuid4().hex)
            resources.callback(service.release, lease.owner, lease.epoch)
            return service, lease

        try:
            service, lease = await lane.call(open_writer)
            services[run] = service

            async def renew():
                while True:
                    await asyncio.sleep(4)
                    await lane.call(service.renew, lease.owner, lease.epoch)

            async with asyncio.TaskGroup() as tasks:
                pulse = tasks.create_task(renew())
                try:
                    yield service, lease
                finally:
                    pulse.cancel()
        finally:
            services.pop(run, None)


async def audit_pages(base, run, contract, rows):
    cursor = 0
    while cursor < len(rows):
        result = await asyncio.to_thread(page, base, run, "PREVIEW", cursor)
        if not result["items"]:
            raise ValueError("missing durable page")
        for item in result["items"]:
            cursor += 1
            check_item(item, run, contract, cursor, "PREVIEW", cursor)
            if _encode(item["payload"]) != _encode(rows[cursor - 1]):
                raise ValueError("HTTP cursor differs from Journal")
        if result["next_cursor"] != cursor or result["done"] != (cursor == len(rows)):
            raise ValueError("invalid durable cursor")


async def publish_final(base, service, lease, rows):
    run = service.run
    if (await asyncio.to_thread(page, base, run, "FINAL"))["items"]:
        raise ValueError("premature FINAL")
    digest = final_digest(rows)
    async with connect(base, f"/ws/{run}?kind=FINAL") as socket:
        await service.lane.call(service.finalize, lease.owner, lease.epoch, digest, count=len(rows))
        message = await socket.recv()
        visible = clock()
        item = json.loads(message)
        check_item(item, run, service.contract, 1, "FINAL", len(rows))
        if item["final_digest"] != digest or _encode(item["payload"]) != _encode(rows[-1]):
            raise ValueError("wrong final snapshot")
        result = await asyncio.to_thread(page, base, run, "FINAL")
        if result != dict(items=[item], next_cursor=1, done=True):
            raise ValueError("wrong final readback")
    return visible


async def run_lane(args, root, info, services, streams, seed, quotes, engine, barriers):
    run, contract = seed["run_id"], info["contract"]
    path = Path("/journal") / f"{run}.sqlite"
    client = Partitioned(seed, args.buffer_ms)
    samples = info["samples"] = [dict(seq=q["seq"]) for q in quotes]
    policy = AdaptiveBatchPolicy(args.limit, args.max_wait_ms)
    cuts = (0, len(quotes) // 2, len(quotes)) if args.restore else (0, len(quotes))
    reference = deepcopy(engine)
    previous = None
    async with AsyncExitStack() as stack:
        await client.open(stack)
        trace = stack.enter_context((root / f"{run}.jsonl").open("x", buffering=1))
        for phase, (start, end) in enumerate(zip(cuts, cuts[1:])):
            stage = {}
            info["phases"].append(stage)
            begin = clock()
            async with writer(path, run, contract, services, not start, worker=args.journal == "worker") as (service, lease):
                rows = await service.lane.call(service.journal.read)
                prefix = await asyncio.to_thread(_verify_prefix, reference, seed, quotes[:start], rows)
                stage.update(epoch=lease.epoch, restored_rows=len(rows))
                async with client.phase(stage, previous):
                    async with resident(args.model, engine, prefix[0], run, start + 1, stage) as model:
                        if not start:
                            await client.initialize(seed)
                        else:
                            info["recovery_ready_ms"] = (clock() - begin) * 1000
                        stream = streams[run] = Stream(client, service, lease, policy, quotes, samples,
                                                       start, end, prefix, model, args)
                        # Do not charge slower job/worker startup to another lane's socket timeout.
                        await barriers[phase].wait()
                        async with client.fetching(args.fetch):
                            await stream.exchange(args.base_url, barriers[phase], stage, trace)
                            # Empty partitions have no quote to trigger a read of their seed.
                            await client.verify_source()
                        # Keep scalar audits and shutdown work outside every lane's load window.
                        await barriers[phase].wait()
                    if start:
                        info["recovery_first_visible_ms"] = (samples[start]["visible"] - begin) * 1000
                    if end == len(quotes):
                        stage["seal_start"] = clock()
                        await client.seal(stage, quotes[-1] if args.restore else None)
                        preview, committed = [await client.consumer.getone(part) for part in client.outputs]
                        if preview.value != committed.value:
                            raise ValueError("unconfirmed seal")
                        latest = json.loads(stream.raw[-1])["features"]
                        info["seal"] = client.marker(committed.value, latest, args.restore)
                    else:
                        # A physical duplicate before the Savepoint must not change the accepted prefix.
                        await client.send(quotes[0], client.positions[1][0])
                    await client.verify_source()
                previous = stage["savepoint"]
                rows = await service.lane.call(service.journal.read)
                if (len(rows) != end or stream.visible != [sha256(_encode(r)).digest() for r in rows[start:]]
                        or any((r["kafka_partition"], r["kafka_offset"]) != client.positions[r["seq"]] for r in rows)):
                    raise ValueError("WebSocket or input metadata differs from durable facts")
                await audit_pages(args.base_url, run, contract, rows)
                verify = clock()
                await asyncio.to_thread(_verify_prefix, reference, seed, quotes[:end], rows)
                stage["scalar_audit_ms"] = (clock() - verify) * 1000
                if end == len(quotes):
                    when = await publish_final(args.base_url, service, lease, rows)
                    info.update(final_from_first_ms=(when - samples[0]["sent"]) * 1000,
                                seal_to_final_ms=(when - stage["seal_start"]) * 1000,
                                final_sha256=final_digest(rows), verified=len(rows))
                    # Compare business data across independent runs without run-specific proofs.
                    info["result_sha256"] = final_digest(
                        {key: row[key] for key in ("day", "seq", "code", "features", "state", "alerts")}
                        for row in rows)
                elif (await asyncio.to_thread(page, args.base_url, run, "FINAL"))["items"]:
                    raise ValueError("partial run exposed FINAL")
    info["summary"] = summary([samples], args.restore)


def plan(catalog, config, args, day, info):
    run = uuid4().hex
    seed, raw, engine = prepare(catalog, config, day, run)
    seed["partitions"] = list(range(7))
    size = len(raw) if args.restore else (args.seconds * 1000 // args.interval_ms + 2) * args.burst
    quotes = list(workload(raw, size))
    version = catalog.input_version(day - timedelta(days=1))
    contract = sha256(_encode([seed, version, config["model"], config["alerts"]])).hexdigest()
    normalized = [{k: v for k, v in q.items() if k != "run_id"} for q in quotes]
    info.update(run=run, day=str(day), contract=contract, history=version, phases=[], daily_assets=len(raw),
                input_sha256=sha256(_encode(normalized)).hexdigest(), planned=size)
    return seed, quotes, engine


async def execute(args, root, report):
    config = json.loads(Path("/app/server/config.example.json").read_text(encoding="utf-8"))
    repo = AssetRepository(Path("/data/competition"))
    catalog = ReplayDataCatalog([repo.load(m) for m in repo.catalog()])
    services, streams = {}, {}
    days = [date(2020, 4, 16)] if args.restore else [date(2020, 4, 15), date(2020, 4, 16)] * (args.runs // 2)
    manager = Job(dict(rest_url="http://jobmanager:8081"))
    report["cluster"] = await asyncio.to_thread(manager._request_sync, "/overview")
    if report["cluster"]["slots-available"] < 2 * len(days):
        raise RuntimeError("need two free Flink slots per run")
    lanes = report["lanes"] = [{} for _ in days]
    plans = [plan(catalog, config, args, day, info) for day, info in zip(days, lanes)]
    barriers = [asyncio.Barrier(len(days)) for _ in range(2)]
    report["ready_utc"] = utc()
    async with gateway(services, streams), asyncio.timeout(args.seconds + 300), asyncio.TaskGroup() as tasks:
        for info, inputs in zip(lanes, plans):
            tasks.create_task(run_lane(args, root, info, services, streams, *inputs, barriers))
    report["summary"] = summary([info["samples"] for info in lanes], args.restore)
    if not args.restore and not report["summary"]["sustained"]:
        raise RuntimeError("less than 60 seconds of overlapping inputs")


def options(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", choices=["http://gateway:8080"], default="http://gateway:8080")
    parser.add_argument("--seconds", type=int, default=61)
    parser.add_argument("--interval-ms", type=int, default=250)
    parser.add_argument("--burst", type=int, default=8)
    parser.add_argument("--buffer-ms", type=int, choices=[5, 100], default=100)
    parser.add_argument("--fetch", choices=["ordered", "drain"], default="drain")
    parser.add_argument("--journal", choices=["inline", "worker"], default="inline")
    parser.add_argument("--model", choices=["thread", "pipe", "shm"], default="thread")
    parser.add_argument("--runs", type=int, choices=[2, 4, 8], help="paired workload, default 2")
    parser.add_argument("--limit", type=int, choices=[1, 2, 4, 8], default=8)
    parser.add_argument("--max-wait-ms", type=float, default=0)
    parser.add_argument("--restore", action="store_true", help="separate recovery probe, excluded from sustained tests")
    args = parser.parse_args(argv)
    if args.restore and args.runs is not None:
        parser.error("recovery is a single, separate run")
    args.runs = 1 if args.restore else args.runs or 2
    if (not 60 <= args.seconds <= 300 or not 10 <= args.interval_ms <= 1000 or not 1 <= args.burst <= 64
            or not 0 <= args.max_wait_ms <= 10
            or (args.seconds * 1000 // args.interval_ms + 2) * args.burst * args.runs > 100000):
        parser.error("expected bounded input and at least 60 s")
    return args


def main():
    import resource
    args = options()
    root = Path("/results") / uuid4().hex
    root.mkdir(exist_ok=False)
    print(root, flush=True)
    report = dict(complete=False, started=utc(), monotonic_start=clock(),
                  config=vars(args), base=os.environ["MARKETLENS_GIT_REVISION"],
                  flink_image=os.environ["RT_FLINK_IMAGE"], python=platform.python_version(), checkpoint_ms=5000,
                  jar_sha256=sha256(Path("/package.jar").read_bytes()).hexdigest(),
                  code={p.name: sha256(p.read_bytes()).hexdigest() for p in Path(__file__).parent.glob("*.py")},
                  workload="daily close + simulated timestamps and revisions", p4_closed=False)
    cpu = process_time()
    try:
        asyncio.run(execute(args, root, report))
        report["complete"] = True
    except BaseException as exc:
        report["error"] = type(exc).__name__
        raise
    finally:
        lanes = report.get("lanes", [])
        sent = sum("sent" in row for lane in lanes for row in lane.get("samples", []))
        seen = sum("visible" in row for lane in lanes for row in lane.get("samples", []))
        verified = sum(lane.get("verified", 0) for lane in lanes)
        report.update(finished=utc(), driver_cpu_s=process_time() - cpu,
                      peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                      sent=sent, visible=seen, verified=verified, failed_or_unverified=sent - verified,
                      error_rate=(sent - verified) / sent if sent else None)
        with (root / "report.json").open("x", encoding="utf-8") as output:
            json.dump(report, output, indent=2, allow_nan=False)
        print(json.dumps({k: v for k, v in report.items() if k not in ("lanes", "code")}), flush=True)


if __name__ == "__main__":
    main()
