"""Multi-run, isolated Nginx -> Kafka -> Flink -> model -> Journal -> Nginx WS measurement."""
from __future__ import annotations

import argparse
import asyncio
from collections import Counter
from contextlib import AsyncExitStack, ExitStack, asynccontextmanager, closing
from copy import deepcopy
from datetime import date, datetime, timedelta, timezone
from functools import partial
from hashlib import sha256
import json
import os
from pathlib import Path
import platform
from threading import Event
from time import perf_counter as clock, process_time
from uuid import uuid4

from app.services.replay import ReplayDataCatalog
from market_core.ingestion.assets import AssetRepository
from .adaptive_batch import P4_BATCH_SIZES, validate_p4_policy
from .journal_lane import JournalLane
from .p4_audit_process import PAGE, ScalarAudit
from .p4_commit_process import authority
from .p4_decision import check_delivery
from .p4_gateway import Stream, check_item, connect, gateway, page
from .p4_incremental_audit import IncrementalAudit, check_resume
from .p4_lane_process import archived_rows, run_processes
from .p4_partitioned import Job, Partitioned, QuotePlan, workload
from .p4_samples import SampleStore, streaming_summary
from .p4_spool import Spool
from .preview_commit import _verify_prefix
from .preview_journal import Journal
from .preview_model_process import _settled, resident
from .preview_result_service import PreviewResultService, final_digest
from .preview_stream import _encode, prepare
from .realtime_features import distribution

STAGES = ("input_to_visible_ms", "ack_ms", "source_ms", "preview_ms", "feature_compute_ms",
          "queue_ms", "batch_wait_ms", "model_ms", "join_ms", "journal_ms", "durable_ms",
          "websocket_ms", "transaction_ms", "schedule_lag_ms", "journal_queue_ms",
          "journal_resume_ms", "admission_ms", "planned_to_visible_ms",
          "dispatch_ms", "response_ms", "model_overhead_ms", "verified_wait_ms")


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
async def writer(path, run, contract, services, create, *, worker=False, decision=None, split_delivery=False):
    resources = ExitStack()
    async with JournalLane(worker, on_close=resources.close) as lane, AsyncExitStack() as readers:
        if split_delivery:
            if not worker or decision is None:
                raise ValueError("separate readers require the business writer")
            from .p4_commit_process import DeliveryLane
            reader = await readers.enter_async_context(JournalLane(True))
            lane = DeliveryLane(lane, reader)

        def open_writer():
            if decision is not None:
                return resources.enter_context(authority(path, contract, create=create, lane=lane, **decision))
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
    return await publish_proof(base, service, lease, len(rows), rows[-1], final_digest(rows))


async def publish_proof(base, service, lease, count, last, digest, profile=None):
    run = service.run
    if profile is not None:
        before = clock()
    if (await asyncio.to_thread(page, base, run, "FINAL"))["items"]:
        raise ValueError("premature FINAL")
    if profile is not None:
        checked = clock()
    async with connect(base, f"/ws/{run}?kind=FINAL") as socket:
        if profile is not None:
            connected = clock()
        await service.lane.call(service.finalize, lease.owner, lease.epoch, digest, count=count)
        if profile is not None:
            confirmed = clock()
        message = await socket.recv()
        visible = clock()
        item = json.loads(message)
        check_item(item, run, service.contract, 1, "FINAL", count)
        if item["final_digest"] != digest or _encode(item["payload"]) != _encode(last):
            raise ValueError("wrong final snapshot")
        result = await asyncio.to_thread(page, base, run, "FINAL")
        if result != dict(items=[item], next_cursor=1, done=True):
            raise ValueError("wrong final readback")
        if profile is not None:
            profile.update(empty_http_ms=(checked - before) * 1000, connect_ms=(connected - checked) * 1000,
                           finalize_ms=(confirmed - connected) * 1000, ws_ms=(visible - confirmed) * 1000,
                           after_visible_ms=(clock() - visible) * 1000)
    return visible


def input_digest(quotes):
    """Same canonical JSON array as the in-memory workload, streamed in input order."""
    digest = sha256(b"[")
    for i, item in enumerate(quotes):
        if i:
            digest.update(b",")
        digest.update(_encode({k: v for k, v in item.items() if k != "run_id"}))
    digest.update(b"]")
    return digest.hexdigest()


def audit_stream(base, service, spool, reference, seed, quotes, end, stage, cancelled=None, audit="thread",
                 online_proof=None, seal_pipeline=False, root=None, delivery=None):
    """Check every source, subscriber, page and scalar decision with one live HTTP page."""
    if ("incremental" in stage) != (online_proof is not None) or online_proof is not None and audit != "process":
        raise ValueError("missing or unexpected incremental audit")
    if len(spool.visible) != end or len(spool.positions) != end:
        raise ValueError("missing streaming proofs")
    if ("stream_proof" in stage) != (delivery is not None) or delivery is not None and (
            online_proof is None or seal_pipeline or len(spool.decisions) != end):
        raise ValueError("missing or unexpected delivery proof")
    if seal_pipeline:
        if online_proof is None:
            raise ValueError("sealed snapshot requires incremental audit")
        from .p4_seal import reconcile
        return reconcile(base, service, spool, seed, end, stage, cancelled, online_proof, root)
    run = seed["run_id"]
    full, business = sha256(), sha256()
    last, count = None, 0
    http_seconds = 0

    def checked_rows(rows):
        nonlocal last, count, http_seconds
        while count < end:
            if cancelled is not None and cancelled.is_set():
                raise InterruptedError("segmented audit cancelled")
            before = clock()
            response = page(base, run, "PREVIEW", count)
            if "decision_worker" in stage:
                committed = page(base, run, "COMMITTED", count)
                if (committed["next_cursor"], committed["done"]) != (response["next_cursor"], response["done"]):
                    raise ValueError("committed cursor differs from preview")
                for i, (item, preview) in enumerate(zip(committed["items"], response["items"], strict=True), count + 1):
                    check_item(item, run, service.contract, i, "COMMITTED", i)
                    check_delivery(item, run, service.contract, i)
                    if (_encode(item["payload"]) != _encode(preview["payload"])
                            or spool.decisions[i - 1] != sha256(_encode(item)).digest()):
                        raise ValueError("business outbox differs from WS or durable preview")
            http_seconds += clock() - before
            if not 1 <= len(response["items"]) <= min(100, end - count):
                raise ValueError("invalid durable page size")
            for item in response["items"]:
                count += 1
                check_item(item, run, service.contract, count, "PREVIEW", count)
                last = next(rows, None)
                if last is None:
                    raise ValueError("missing Journal row")
                raw = _encode(last)
                if (_encode(item["payload"]) != raw or sha256(raw).digest() != spool.visible[count - 1]
                        or (last["kafka_partition"], last["kafka_offset"]) != spool.positions[count]):
                    raise ValueError("WebSocket, HTTP or Kafka position differs from Journal")
                if count > 1:
                    full.update(b"\n")
                    business.update(b"\n")
                full.update(raw)
                if delivery is not None and (count % PAGE == 0 or count == end):
                    prefixes.update(full.digest())
                business.update(_encode({k: last[k] for k in ("day", "seq", "code", "features", "state", "alerts")}))
                yield last
            if response["next_cursor"] != count or response["done"] != (count == end):
                raise ValueError("invalid durable cursor")
        # Exhaustion also checks the snapshot's final progress and hash chain.
        if next(rows, None) is not None:
            raise ValueError("unexpected Journal tail")
        if "ack_overlap" in stage:
            stage["journal_source_digest"] = last["source_digest"]
            if stage["ack_overlap"]["source_digest"] != last["source_digest"]:
                raise ValueError("asynchronous proof differs from Journal source chain")

    started = clock()
    if delivery is not None:
        prefixes = sha256()
        delivery.seal(root, stage, online_proof, end, cancelled)
        if delivery.wal:
            return delivery.reconcile_wal(root, service, spool, stage, online_proof, started, cancelled)
        control = clock()
    with closing(service.journal.iter_verified()) as rows:
        if audit == "thread":
            _verify_prefix(reference, seed, quotes[:end], checked_rows(rows))
        elif audit == "process":
            if online_proof is None:
                with ScalarAudit(reference, seed, end, cancelled) as worker:
                    for quote, fact in zip(quotes[:end], checked_rows(rows), strict=True):
                        worker.submit(quote, fact)
                    proof = worker.finish(full.hexdigest())
            else:
                # Always exhaust the post-barrier WAL snapshot and recheck all
                # HTTP, WS and source evidence, even if the auditor caught up.
                for _ in checked_rows(rows):
                    pass
                proof = online_proof
                if stage["incremental"]["digest"] != full.hexdigest():
                    raise ValueError("incremental audit differs from final snapshot")
            if (proof["digest"] != full.hexdigest() or proof["rows"] != end or proof["exitcode"] != 0
                    or proof["pid"] <= 0 or proof["pid"] == os.getpid()):
                raise ValueError("unconfirmed scalar process audit")
            stage["audit_worker"] = proof
        else:
            raise ValueError("unknown audit mode")
    if cancelled is not None and cancelled.is_set():
        raise InterruptedError("segmented audit cancelled")
    finished = clock()
    if delivery is not None:
        delivery.compare(full.hexdigest(), prefixes.hexdigest(), (finished - control) * 1000)
    if online_proof is not None:
        stage["incremental"]["recheck_ms"] = (finished - started) * 1000
        started = stage["incremental"]["started_at"]
    stage.update(segmented_audit_ms=(finished - started) * 1000, http_audit_ms=http_seconds * 1000,
                 audit_digest=full.hexdigest())
    return full.hexdigest(), business.hexdigest(), last


@asynccontextmanager
async def deploy_phase(client, stage, previous, args, barrier, lane):
    """Bound concurrent first deployments. Every lane attends every rendezvous."""
    if not getattr(args, "deploy_pairs", False):
        async with client.phase(stage, previous):
            yield
        return
    from .p4_source_ready import running_tasks
    pair = lane // 2
    proof = stage["deployment"] = dict(wait_at=clock(), pair=pair)
    for _ in range(pair):
        await barrier.wait()
    async with client.phase(stage, previous):
        async with asyncio.timeout(30):
            await running_tasks(client, proof)
        # No checkpoint is requested or skipped. The regular all-lane send
        # barrier below remains the only origin of the absolute input plan.
        for _ in range(pair, args.runs // 2 - 1):
            await barrier.wait()
        yield


async def run_lane(args, root, info, services, streams, seed, quotes, engine, barriers, lane):
    run, contract = seed["run_id"], info["contract"]
    path = Path("/journal") / f"{run}.sqlite"
    client = Partitioned(seed, args.buffer_ms)
    client.trace_join = getattr(args, "trace_join", False)
    if args.source_commit != "stock":
        client.manager.settings["source_commit"] = args.source_commit
    samples = info["samples"] = (SampleStore(len(quotes)) if args.storage == "stream"
                                 else [dict(seq=q["seq"]) for q in quotes])
    policy = validate_p4_policy(vars(args))
    cuts = (0, len(quotes) // 2, len(quotes)) if args.restore else (0, len(quotes))
    reference = deepcopy(engine)
    previous = None
    async with AsyncExitStack() as stack:
        spool = None
        delivery = None
        if getattr(args, "stream_proof", False):
            from .p4_stream_proof import DeliveryProof
            delivery = DeliveryProof(stack, run, contract, len(client.parts),
                                     wal=args.stream_proof in ("wal", "once"), once=args.stream_proof == "once")
        if args.storage == "stream":
            spool = stack.enter_context(Spool(client.parts))
            client.audit, client.positions = spool.audit, spool.positions
        await client.open(stack, split=args.source_pipeline)
        client_open = clock()
        trace = stack.enter_context((root / f"{run}.jsonl").open("x", buffering=1))
        for phase, (start, end) in enumerate(zip(cuts, cuts[1:])):
            # Record completed work on the same monotonic clock as the send
            # barrier. No extra readiness probe or change to the send plan.
            ready = {"client_open": client_open}
            stage = {"readiness_at": ready}
            info["phases"].append(stage)
            begin = clock()
            decision = (dict(seed=seed, plan=quotes, start=start, end=end, stage=stage,
                             direct_delivery=args.direct_delivery, provisional=args.provisional,
                             seal_pipeline=args.seal_pipeline,
                             duplicate_at=len(quotes) // 2 if args.restore else None)
                        if args.business_commit else None)
            async with (writer(path, run, contract, services, not start,
                               worker=args.journal == "worker", decision=decision,
                               split_delivery=args.split_delivery) as (service, lease),
                        AsyncExitStack() as resources):
                ready["writer"] = clock()
                rows = await service.lane.call(service.prefix if decision else service.journal.read)
                if args.incremental_audit:
                    check_resume(info["phases"][phase - 1] if start else None, rows, lease.epoch, start)
                prefix = await asyncio.to_thread(_verify_prefix, reference, seed, quotes[:start], rows)
                stage.update(epoch=lease.epoch, restored_rows=len(rows))
                online = None
                if args.incremental_audit:
                    auditor = IncrementalAudit(root, args.base_url, contract, reference, seed, quotes,
                                               start, end, stage, stride=args.audit_stride, lane=lane, runs=args.runs,
                                               audit_cache=args.audit_cache, delta=args.audit_delta,
                                               seal_pipeline=args.seal_pipeline)
                    online = await resources.enter_async_context(auditor.running())
                    ready["audit"] = clock()
                async with deploy_phase(client, stage, previous, args, barriers[phase], lane):
                    async with resident(args.model, engine, prefix[0], run, start + 1, stage,
                                        vector=args.vector, batch_limit=args.limit,
                                        warmup=(args.warmup or getattr(args, "source_ready", False)) and not start,
                                        trace=getattr(args, "model_return", None), last_sequence=end, contract=contract) as model:
                        ready["model"] = clock()
                        if not start:
                            sending_seed = clock()
                            await client.initialize(seed)
                            stage["seed_ack_ms"] = (clock() - sending_seed) * 1000
                            ready["seed_ack"] = clock()
                        else:
                            info["recovery_ready_ms"] = (clock() - begin) * 1000
                        stream = streams[run] = Stream(client, service, lease, policy, quotes, samples,
                                                       start, end, prefix, model, args, lane=lane, spool=spool)
                        stream.online_audit = online
                        if hasattr(args, "receive_buffer"):
                            from .p4_receive_buffer import DeliveryClock
                            service.delivery_clock = DeliveryClock(samples)
                        if delivery is not None:
                            delivery.begin(stage, start, end)
                            stream.delivery_proof = delivery
                        # Do not charge slower job/worker startup to another lane's socket timeout.
                        await barriers[phase].wait()
                        async with client.fetching(args.fetch):
                            if (args.prime or args.warmup) and not start:
                                await client.prime(stage)
                            if getattr(args, "source_ready", False):
                                from .p4_source_ready import admit
                                await admit(client, service, stage, args.base_url, warm_readers)
                            if args.warmup and not start:
                                await client.wait_seed_commit(stage)
                                await asyncio.to_thread(warm_readers, args.base_url, run, stage)
                            await stream.exchange(args.base_url, barriers[phase], stage, trace)
                            # Empty partitions have no quote to trigger a read of their seed.
                            await client.verify_source()
                        # No lane may start shutdown or final reconciliation during a peer's load window.
                        await barriers[phase].wait()
                        if spool is not None:
                            checking = clock()
                            await _settled(stream.finish_samples)
                            stage["spool_check_ms"] = (clock() - checking) * 1000
                    if getattr(args, "model_return", None):
                        from .p4_model_return import seal_trace
                        seal_trace(stream)
                    if start:
                        info["recovery_first_visible_ms"] = (samples[start]["visible"] - begin) * 1000
                    if online is not None:
                        online.mark_seal()
                    if end == len(quotes):
                        stage["seal_start"] = clock()
                        if getattr(args, "seal_checkpoint", False):
                            stage["seal_checkpoint"] = {}
                        await client.seal(stage, quotes[-1] if args.restore else None)
                        timing = stage["seal_at"] = {"sent": clock()}
                        preview = await client.consumer.getone(client.outputs[0])
                        timing["fast_marker"] = clock()
                        if "seal_checkpoint" in stage:
                            # Only a complete marker with every partition digest and
                            # no pending revisions can arm the final checkpoint.
                            marker = client.marker(preview.value, json.loads(stream.raw[-1])["features"], args.restore)
                            if (preview.topic != client.outputs[0].topic or preview.partition != 0
                                    or preview.offset != len(quotes)):
                                raise ValueError("unexpected fast marker position")
                            client.seal_marker = preview.value
                        else:
                            committed = await client.consumer.getone(client.outputs[1])
                            timing["transaction_marker"] = clock()
                            if preview.value != committed.value:
                                raise ValueError("unconfirmed seal")
                            latest = json.loads(stream.raw[-1])["features"]
                            info["seal"] = client.marker(committed.value, latest, args.restore)
                    else:
                        # A physical duplicate before the Savepoint must not change the accepted prefix.
                        await client.send(quotes[0], client.positions[1][0])
                    await client.verify_source()
                    if "seal_at" in stage:
                        timing["source_checked"] = clock()
                previous = stage["savepoint"]
                if "seal_checkpoint" in stage:
                    info["seal"] = marker
                if "seal_at" in stage:
                    timing["stopped_and_drained"] = clock()
                if spool is not None:
                    cancelled = Event()
                    proof = await online.drain() if online is not None else None
                    if "seal_at" in stage:
                        timing["audit_ready"] = clock()
                    if delivery is not None and delivery.once and end == len(quotes):
                        await delivery.fence(service, lease, stage, proof)
                    digest, business, last = await _settled(
                        audit_stream, args.base_url, service, spool, reference, seed, quotes, end, stage,
                        cancelled, args.audit, proof, args.seal_pipeline, root, delivery, interrupt=cancelled.set)
                    if end == len(quotes):
                        timing["rechecked"] = clock()
                        # Start the atomic recheck with a freshly renewed lease. Expiry
                        # during verification still rolls back the whole finalization.
                        await service.lane.call(service.renew, lease.owner, lease.epoch)
                        publishing = clock()
                        timing["renewed"] = publishing
                        profile = stage.setdefault("final_profile", {})
                        when = await publish_proof(args.base_url, service, lease, end, last, digest, profile)
                        timing["visible"] = when
                        stage["final_publish_ms"] = (when - publishing) * 1000
                        info.update(final_from_first_ms=(when - samples[0]["sent"]) * 1000,
                                    seal_to_final_ms=(when - stage["seal_start"]) * 1000,
                                    final_sha256=digest, verified=end, result_sha256=business)
                    elif (await asyncio.to_thread(page, args.base_url, run, "FINAL"))["items"]:
                        raise ValueError("partial run exposed FINAL")
                    continue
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
    if spool is None:
        info["summary"] = summary([samples], args.restore)
    else:
        info["summary"] = await _settled(partial(streaming_summary, batch_limit=args.limit),
                                         [samples], STAGES, args.restore)


def warm_readers(base, run, stage):
    """Exercise both read-only projections through Nginx without inserting a fact."""
    before = clock()
    for kind in ("PREVIEW", "COMMITTED"):
        if page(base, run, kind) != dict(items=[], next_cursor=0, done=True):
            raise ValueError("expected an empty business stream before admission")
    stage["reader_warmup_ms"] = (clock() - before) * 1000


def plan(catalog, config, args, day, info):
    run = uuid4().hex
    seed, raw, engine = prepare(catalog, config, day, run)
    seed["partitions"] = list(range(7))
    size = len(raw) if args.restore else (args.seconds * 1000 // args.interval_ms + 2) * args.burst
    quotes = QuotePlan(raw, size) if args.storage == "stream" else list(workload(raw, size))
    version = catalog.input_version(day - timedelta(days=1))
    contract = sha256(_encode([seed, version, config["model"], config["alerts"]])).hexdigest()
    info.update(run=run, day=str(day), contract=contract, history=version, phases=[], daily_assets=len(raw),
                input_sha256=input_digest(quotes), planned=size)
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
    report["ready_utc"] = utc()
    # Larger disk-backed audits can outlive the fixed allowance. Exchange and
    # broker deadlines stay unchanged; the extra time never counts as throughput.
    audit_budget = max(300, sum(l["planned"] for l in lanes) // 100) if args.storage == "stream" else 300
    report["audit_budget_s"] = audit_budget
    if args.isolation == "process":
        report["coordinator_pid"] = os.getpid()
        async with asyncio.timeout(args.seconds + audit_budget):
            await run_processes(args, root, lanes, plans)
        groups = [archived_rows(root, info) for info in lanes]
    else:
        barriers = [asyncio.Barrier(len(days)) for _ in range(2)]
        async with gateway(services, streams), asyncio.timeout(args.seconds + audit_budget), asyncio.TaskGroup() as tasks:
            for lane, (info, inputs) in enumerate(zip(lanes, plans)):
                tasks.create_task(run_lane(args, root, info, services, streams, *inputs, barriers, lane))
        groups = [info["samples"] for info in lanes]
    stages = STAGES + (("committed_ms", "planned_to_committed_ms", "decision_write_ms") if args.business_commit else ())
    if args.business_commit:
        stages += ("ordered_commit_ms",)
    if args.provisional:
        stages += ("provisional_ms",)
    report["summary"] = (streaming_summary(groups, stages, args.restore, batch_limit=args.limit) if args.storage == "stream"
                         else summary(groups, args.restore))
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
    parser.add_argument("--kafka-batch", type=int, default=1)
    parser.add_argument("--kafka-inflight", type=int, choices=[1, 2, 4], default=1,
                        help="ordered pending Kafka groups, default 1 (requires batch > 1 for overlap)")
    parser.add_argument("--stagger", action="store_true")
    parser.add_argument("--merge-rows", type=int, default=0)
    parser.add_argument("--merge-ms", type=float, default=0)
    parser.add_argument("--storage", choices=["memory", "stream"], default="memory")
    parser.add_argument("--isolation", choices=["shared", "process"], default="shared",
                        help="per-run private gateway, event loop and clients (isolated benchmark only)")
    parser.add_argument("--audit", choices=["thread", "process"], default="thread",
                        help="independent per-run scalar verification process (stream storage only)")
    parser.add_argument("--incremental-audit", action="store_true",
                        help="verify persistent pages concurrently, then reconcile after all Flink barriers")
    parser.add_argument("--audit-stride", type=int, choices=[1, 2, 3, 4], default=1,
                        help="release one online page per N visible pages until end of input")
    parser.add_argument("--business-commit", action="store_true",
                        help="separate FULL business writer, transactional outbox and COMMITTED subscription")
    parser.add_argument("--audit-cache", action="store_true", help="reuse pre-day constants in the scalar auditor")
    parser.add_argument("--source-pipeline", action="store_true",
                        help="split input consumer, bounded group handoff and sequential transaction timing")
    parser.add_argument("--ack-overlap", action="store_true",
                        help="speculate on validated Kafka bytes, require all ACKs before the Flink join")
    parser.add_argument("--audit-delta", action="store_true", help="update changed scalar columns per revision")
    parser.add_argument("--source-batch", type=int, default=1, help="read up to 32 already confirmed inputs")
    parser.add_argument("--split-delivery", action="store_true", help="dedicated reader for settled business writes")
    parser.add_argument("--direct-delivery", action="store_true",
                        help="serve the acknowledged outbox tail to both live subscriptions")
    parser.add_argument("--provisional", action="store_true",
                        help="additional non-durable, non-resumable model/Flink subscription")
    parser.add_argument("--vector", action="store_true", help="isolated vectorized model experiment")
    parser.add_argument("--prime", action="store_true",
                        help="verify Kafka partition seeds before admitting the first real burst")
    parser.add_argument("--source-clock", action="store_true",
                        help="record first ingress frames and individual Kafka ACK callbacks")
    parser.add_argument("--source-ready", action="store_true",
                        help="check live seed coverage, task deployment, ISR and model/writer readiness")
    parser.add_argument("--deploy-pairs", action="store_true",
                        help="deploy two jobs at a time up to task RUNNING on a fresh stack")
    parser.add_argument("--warmup", action="store_true",
                        help="exercise a private model copy and wait for the Flink seed offsets before admission")
    parser.add_argument("--source-commit", choices=["stock", "trace", "wake"], default="stock",
                        help="isolated KafkaSource offset tracing with optional fetch wakeup")
    parser.add_argument("--trace-join", action="store_true",
                        help="record per-revision preview poll, handoff, inference and verification clocks")
    parser.add_argument("--ready-prefix", action="store_true",
                        help="release verified contiguous prefixes of a model batch in the isolated experiment")
    parser.add_argument("--seal-pipeline", action="store_true",
                        help="pipeline the final HTTP reconciliation and validate the writer's running digest")
    parser.add_argument("--model", choices=["thread", "pipe", "shm"], default="thread")
    parser.add_argument("--runs", type=int, choices=[2, 4, 8], help="paired workload, default 2")
    parser.add_argument("--limit", type=int, choices=P4_BATCH_SIZES, default=8)
    parser.add_argument("--max-wait-ms", type=float, default=0)
    parser.add_argument("--restore", action="store_true", help="separate recovery probe, excluded from sustained tests")
    args = parser.parse_args(argv)
    streaming = os.getenv("MARKETLENS_P4_STREAM_PROOF", "0")
    if streaming not in ("0", "1", "wal", "once"):
        parser.error("MARKETLENS_P4_STREAM_PROOF must be 0, 1, wal or once")
    if streaming != "0":
        if (not (args.business_commit and args.incremental_audit)
                or os.getenv("MARKETLENS_P4_WRITER_GROUP") is not None
                or any(getattr(args, mode, False) for mode in (
                    "warmup", "source_clock", "source_ready", "deploy_pairs", "ack_overlap",
                    "trace_join", "provisional", "seal_pipeline"))):
            parser.error("stream proof requires independent business commits and incremental audit")
        args.stream_proof = True if streaming == "1" else streaming
    try:
        validate_p4_policy(vars(args))
    except ValueError as exc:
        parser.error(str(exc))
    if args.direct_delivery and not args.split_delivery:
        parser.error("--direct-delivery requires --split-delivery")
    if args.ack_overlap:
        from .p4_ack_overlap import valid_config
        if not valid_config(vars(args)) or os.getenv("MARKETLENS_P4_WRITER_GROUP") is not None:
            parser.error("ACK overlap requires the independent single-inflight business audit configuration")
    if args.trace_join and not (args.source_pipeline and args.business_commit):
        parser.error("--trace-join requires --source-pipeline and --business-commit")
    if args.ready_prefix and not (args.trace_join and args.merge_rows and not args.provisional):
        parser.error("--ready-prefix requires --trace-join and merged commits without provisional delivery")
    if args.provisional and not args.direct_delivery:
        parser.error("--provisional requires --direct-delivery")
    if args.deploy_pairs and (args.runs != 8 or args.source_ready or args.source_clock):
        parser.error("paired deployment requires an independent fresh eight-lane run")
    if args.source_ready or args.source_clock or args.deploy_pairs:
        from .p4_source_ready import valid_config
        if os.getenv("MARKETLENS_P4_WRITER_GROUP") is not None or not valid_config(vars(args)):
            parser.error("source experiments require fresh isolated wake/prime runs, limit 16, no other experiments")
    if args.warmup and not (args.vector and args.limit == 16 and args.max_wait_ms == 0
                            and args.business_commit and (args.prime or args.restore)):
        parser.error("--warmup requires vector business commits, limit 16, no batching delay and --prime or --restore")
    if args.seal_pipeline and not (args.incremental_audit and args.business_commit):
        parser.error("--seal-pipeline requires --incremental-audit and --business-commit")
    if (args.business_commit or args.vector) and args.isolation != "process":
        parser.error("business commit and vector trials require --isolation process")
    if args.source_pipeline and (args.fetch != "drain" or args.source_batch <= 1):
        parser.error("--source-pipeline requires drain and a batched source")
    if args.audit_delta and not args.audit_cache:
        parser.error("--audit-delta requires --audit-cache")
    if args.audit_cache and not args.incremental_audit:
        parser.error("--audit-cache requires --incremental-audit")
    if args.split_delivery and not args.business_commit:
        parser.error("--split-delivery requires --business-commit")
    if not 1 <= args.source_batch <= 32 or args.source_batch > 1 and args.isolation != "process":
        parser.error("source batch requires 1..32 and isolated processes for batches")
    if args.audit_stride != 1 and not args.incremental_audit:
        parser.error("--audit-stride requires --incremental-audit")
    if args.incremental_audit and args.isolation != "process":
        parser.error("--incremental-audit requires --isolation process and --audit process")
    if args.isolation == "process" and (args.storage != "stream" or args.journal != "worker"
                                       or args.model == "thread" or args.audit != "process"):
        parser.error("process isolation requires stream storage, worker Journal, pipe/shm model and process audit")
    if args.restore and args.runs is not None:
        parser.error("recovery is a single, separate run")
    if args.audit == "process" and args.storage != "stream":
        parser.error("process audit requires --storage stream")
    if args.prime and args.restore:
        parser.error("--prime is only for fresh sustained runs")
    args.runs = 1 if args.restore else args.runs or 2
    if os.getenv("MARKETLENS_P4_RECEIPTS") is not None:
        from .p4_receipt_pipeline import validate_options
        try:
            validate_options(vars(args))
        except ValueError as exc:
            parser.error(str(exc))
    checkpoint = os.getenv("MARKETLENS_P4_SEAL_CHECKPOINT", "0")
    if checkpoint != "0":
        from .p4_seal_checkpoint import valid_config
        if (checkpoint != "1" or not valid_config(vars(args))
                or os.getenv("MARKETLENS_P4_AUDIT_MATH") != "prefix"
                or any(os.getenv("MARKETLENS_P4_" + key) is not None
                       for key in ("RECEIPTS", "WRITER_GROUP", "RECEIVE_BUFFER"))):
            parser.error("seal checkpoint requires the independent wake/prefix/WAL baseline")
        args.seal_checkpoint = True
    receive = os.getenv("MARKETLENS_P4_RECEIVE_BUFFER")
    if receive is not None:
        from .p4_receive_policy import valid_receive
        args.receive_buffer = receive == "1"
        if (receive not in ("0", "1") or not valid_receive(vars(args))
                or os.getenv("MARKETLENS_P4_WRITER_GROUP") is not None
                or os.getenv("MARKETLENS_P4_AUDIT_MATH") != "prefix"):
            parser.error("receive comparison requires the isolated single-inflight prefix audit baseline")
    mode = os.getenv("MARKETLENS_P4_MODEL_RETURN")
    if mode is not None:
        if mode not in ("sync", "direct") or not getattr(args, "seal_checkpoint", False):
            parser.error("the model return experiment requires the isolated active-seal baseline")
        args.model_return = mode
    if (not 1 <= args.kafka_batch <= 32 or args.stagger and args.restore
            or args.kafka_inflight > 1 and args.kafka_batch == 1
            or not 0 <= args.merge_ms <= 5 or not args.merge_rows and args.merge_ms
            or args.merge_rows and not 8 <= args.merge_rows <= 64):
        parser.error("invalid Kafka group, Journal budget or recovery schedule")
    minimum = 1 if args.storage == "stream" else 10
    if (not 60 <= args.seconds <= 300 or not minimum <= args.interval_ms <= 1000 or not 1 <= args.burst <= 64
            or not 0 <= args.max_wait_ms <= 10
            or (args.seconds * 1000 // args.interval_ms + 2) * args.burst >
            (999_000 if args.storage == "stream" else 100_000 // args.runs)):
        parser.error("expected bounded input and at least 60 s")
    return args


def archive_samples(root, report, *, batch_limit=8):
    sent = seen = 0
    failures = []
    for lane in report.get("lanes", []):
        if "sample_archive" in lane:
            # The isolated owner has already closed its temporary sample store.
            sent += lane["sample_archive"]["sent"]
            seen += lane["sample_archive"]["visible"]
            continue
        samples = lane.get("samples", [])
        if not isinstance(samples, SampleStore):
            sent += sum("sent" in row for row in samples)
            seen += sum("visible" in row for row in samples)
            continue
        del lane["samples"]
        try:
            path = root / (lane["run"] + ".samples.jsonl")
            archive = samples.archive(path, STAGES, complete=report["complete"], batch_limit=batch_limit)
            lane["sample_archive"] = archive
            sent += archive["sent"]
            seen += archive["visible"]
        except Exception as exc:
            failures.append(exc)
            lane["archive_failure"] = type(exc).__name__
            try:
                sent += sum("sent" in row for row in samples.rows())
                seen += sum("visible" in row for row in samples.rows())
            except Exception as counter_error:
                failures.append(counter_error)
                lane["unknown_counts"] = True
        finally:
            samples.close()
    if failures:
        report.update(complete=False, archive_errors=len(failures))
    return sent, seen, failures


def main(args=None):
    import resource
    if args is None:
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
        sent, seen, failures = archive_samples(root, report, batch_limit=args.limit)
        verified = sum(lane.get("verified", 0) for lane in lanes)
        unknown = any(lane.get("unknown_counts") for lane in lanes)
        report.update(finished=utc(), driver_cpu_s=process_time() - cpu,
                      peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                      sent=None if unknown else sent, visible=None if unknown else seen, verified=verified,
                      failed_or_unverified=None if unknown else sent - verified,
                      error_rate=(sent - verified) / sent if sent and not unknown else None)
        with (root / "report.json").open("x", encoding="utf-8") as output:
            json.dump(report, output, indent=2, allow_nan=False)
        print(json.dumps({k: v for k, v in report.items() if k not in ("lanes", "code")}), flush=True)
        if failures:
            raise ExceptionGroup("sample archival failed", failures)


if __name__ == "__main__":
    main()
