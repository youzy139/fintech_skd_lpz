"""Private Linux Nginx probe. A supervisor survives a SIGKILL of the entire lane.

Only a drained, independently replayable input prefix is supported. Never retry
an ambiguous send or reuse a cursor, lease, or audit result from a dead worker.
"""
from __future__ import annotations

import asyncio
from contextlib import AsyncExitStack, closing
from copy import deepcopy
from datetime import date
from hashlib import sha256
import json
import multiprocessing as mp
import os
from pathlib import Path
import signal
import sqlite3
from time import perf_counter as clock, time_ns
from uuid import uuid4

from . import p4_realtime as rt
from .p4_decision import check_delivery, verify_window
from .p4_gateway import check_item, lane_url
from .p4_kafka_batch import _prepare, _publish
from .p4_partitioned import (AIOKafkaAdminClient, AIOKafkaConsumer, AIOKafkaProducer,
                             BROKER, Partitioned, check_drained)
from .p4_stream_proof import DeliveryProof
from .preview_model_process import _pack_bootstrap, _unpack_bootstrap
from .preview_stream import _encode


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def absent(pid):
    status = Path(f"/proc/{pid}/status")
    try:
        return any(line.startswith("State:") and "Z (zombie)" in line
                   for line in status.read_text().splitlines())
    except FileNotFoundError:
        return True


def pending(path, prefix):
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        epoch, expires, final = db.execute("SELECT epoch,expires,final_seq FROM service_state WHERE id=1").fetchone()
        require(epoch == 1 and not final and db.execute(
            "SELECT COUNT(*) FROM decision_outbox").fetchone() == (prefix,), "unexpected durable prefix")
        return expires - time_ns() // 1_000_000


async def reopen(client, stack, seed, quotes, spool, handoff, samples):
    client.admin = AIOKafkaAdminClient(bootstrap_servers=BROKER)
    client.producer = AIOKafkaProducer(bootstrap_servers=BROKER, enable_idempotence=True, acks="all")
    for item, stop in ((client.admin, client.admin.close), (client.producer, client.producer.stop)):
        stack.push_async_callback(stop)
        await item.start()

    async def reader(parts):
        c = AIOKafkaConsumer(bootstrap_servers=BROKER, group_id=None, enable_auto_commit=False,
                             isolation_level="read_committed", auto_offset_reset="earliest", fetch_max_wait_ms=10)
        stack.push_async_callback(c.stop)
        await c.start()
        c.assign(parts)
        await c.seek_to_beginning()
        return c

    client.source_consumer = source = await reader(client.inputs)
    client.consumer = await reader(client.outputs)
    client.read = dict.fromkeys(client.parts, 0)
    for p in client.parts:
        client.audit[p].append((None, _encode(seed)))
        client.targets[p] = 1
        await client.read_through(p, 0)
    records = _prepare(client, quotes, 1, client.targets)
    acks = []
    for _, p, offset, key, raw in records:
        record = await source.getone(client.inputs[p])
        require((record.offset, record.key, record.value) == (offset, key, raw), "unproved input")
        acks.append(record)
        client.read[p] += 1
    _publish(client, records, acks)
    client._source_cursor = len(records)
    await client.verify_source()
    tails = await source.end_offsets(client.inputs)
    require([tails[t] for t in client.inputs] == list(client.targets.values()) == handoff["targets"],
            "ambiguous input tail")
    client.job = handoff["job"]
    state = await asyncio.to_thread(client.manager._request_sync, f"/jobs/{client.job}")
    require(state["state"] == "RUNNING" and client.run in state["name"], "orphan identity")
    stage = {"job": client.job}
    await client.barrier(stage)
    stage["savepoint"] = await client.manager.stop(client.job)
    require(stage["savepoint"], "missing orphan savepoint")
    for part, projection in zip(client.outputs, [spool.preview, spool.committed], strict=True):
        for index in range(len(quotes)):
            projection.append((await client.consumer.getone(part)).value)
            if part == client.outputs[1]:
                samples.transaction_received(index, clock())
    spool.verify_outputs()
    stage["tails"] = await check_drained(source, client.inputs) | await check_drained(client.consumer, client.outputs)
    return stage


async def replay(base, rows, delivery, spool, first):
    run, contract = delivery.run, delivery.contract
    delivery.begin({"epoch": 1}, 0, len(rows))
    for kind, target in (("PREVIEW", spool.visible), ("COMMITTED", spool.decisions)):
        async with rt.connect(base, f"/ws/{run}?kind={kind}&after=0") as socket:
            for seq, row in enumerate(rows, 1):
                item = json.loads(await socket.recv())
                check_item(item, run, contract, seq, kind, seq)
                delivery.expect(kind, item)
                if kind == "COMMITTED":
                    check_delivery(item, run, contract, seq)
                payload = _encode(item["payload"])
                require(payload == _encode(row), "replayed payload")
                delivery.accept(kind, item, payload)
                target.append(sha256(_encode(item) if kind == "COMMITTED" else payload).digest())
        require(sha256(b"".join(target)).hexdigest() == first[kind], "replay differs from original receipts")
    delivery.confirmed = len(rows)


async def lane(root, block, resumed):
    args, info, (seed, quotes, engine) = _unpack_bootstrap(block)
    run, contract = info["run"], info["contract"]
    path = Path("/journal") / f"{run}.sqlite"
    start, end = (len(quotes)//2, len(quotes)) if resumed else (0, len(quotes)//2)
    base = lane_url(args.base_url, 0)
    services, streams, stage = {}, {}, {}
    client = Partitioned(seed, args.buffer_ms)
    client.manager.settings["source_commit"] = "wake"
    result = dict(run=run, pid=os.getpid(), phase=stage, start=start, end=end)
    async with AsyncExitStack() as stack, asyncio.timeout(160):
        spool = stack.enter_context(rt.Spool(client.parts))
        client.audit, client.positions = spool.audit, spool.positions
        samples = stack.enter_context(rt.SampleStore(len(quotes)))
        previous = None
        if resumed:
            first = json.loads((root / "lost.json").read_bytes())
            require(first["run"] == run and first["end"] == start and first["pid"] != os.getpid(), "wrong lane")
            result["lease_remaining_ms"] = pending(path, start)
            result["orphan"] = await reopen(client, stack, seed, list(quotes[:start]), spool, first, samples)
            previous = result["orphan"]["savepoint"]
            async with asyncio.timeout(25):
                while pending(path, start) > 0 or not all(absent(p) for p in first["children"]):
                    await asyncio.sleep(.1)
        else:
            await client.open(stack, split=True)
        await stack.enter_async_context(rt.gateway(services, streams, port=8100))
        decision = dict(seed=seed, plan=quotes, start=start, end=end, stage=stage,
                        direct_delivery=True, duplicate_at=None)
        service, lease = await stack.enter_async_context(rt.writer(
            path, run, contract, services, not resumed, worker=True, decision=decision, split_delivery=True))
        stage["epoch"] = lease.epoch
        rows = await service.lane.call(service.prefix)
        require(len(rows) == start and lease.epoch == 1 + int(resumed), "bad takeover cursor")
        prefix = rt._verify_prefix(deepcopy(engine), seed, quotes[:start], rows)
        proof = DeliveryProof(stack, run, contract, len(client.parts), wal=True)
        if resumed:
            for i, row in enumerate(rows):
                verify_window(spool.preview[i], quotes[i], row)
            await replay(base, rows, proof, spool, first)
            require(not (await asyncio.to_thread(rt.page, base, run, "FINAL"))["items"], "early FINAL")
        proof.begin(stage, start, end)
        auditor = rt.IncrementalAudit(root, base, contract, deepcopy(engine), seed, quotes, start, len(quotes),
                                      stage, audit_cache=True, delta=True)
        audit = await stack.enter_async_context(auditor.running())
        async with client.phase(stage, previous):
            async with rt.resident("pipe", engine, prefix[0], run, start+1, stage,
                                   vector=True, batch_limit=16) as model:
                if not resumed:
                    await client.initialize(seed)
                stream = streams[run] = rt.Stream(client, service, lease, rt.validate_p4_policy(vars(args)),
                                                   quotes, samples, start, end, prefix,
                                                   model, args, spool=spool)
                stream.delivery_proof, stream.online_audit = proof, audit
                async with client.fetching("drain"):
                    with (root / f"traffic-{lease.epoch}.jsonl").open("x") as trace:
                        await stream.exchange(base, asyncio.Barrier(1), stage, trace)
                    await client.verify_source()
                stream.finish_samples()
                if not resumed:
                    result.update(job=client.job, children=[p.pid for p in mp.active_children()],
                                  targets=list(client.targets.values()),
                                  PREVIEW=sha256(b"".join(spool.visible)).hexdigest(),
                                  COMMITTED=sha256(b"".join(spool.decisions)).hexdigest())
                    print(result["children"], flush=True)
                    require(len(result["children"]) == 3 and pending(path, end) > 0, "invalid crash window")
                    with (root / "lost.json").open("xb") as f:
                        f.write(_encode(result))
                        f.flush()
                        os.fsync(f.fileno())
                    os.kill(os.getpid(), signal.SIGKILL)
            audit.mark_seal()
            stage["seal_checkpoint"] = {}
            await client.seal(stage, None)
            times = stage["seal_at"] = {"sent": clock()}
            marker = await client.consumer.getone(client.outputs[0])
            times["fast_marker"] = clock()
            require(marker.offset == end and marker.partition == 0, "invalid preview tail")
            result["seal"] = client.marker(marker.value, json.loads(stream.raw[-1])["features"], False)
            client.seal_marker = marker.value
            await client.verify_source()
            times["source_checked"] = clock()
        times["stopped_and_drained"] = clock()
        verified = await audit.drain()
        digest, business, last = await asyncio.to_thread(
            rt.audit_stream, base, service, spool, engine, seed, quotes, end, stage,
            None, "process", verified, False, root, proof)
        await service.lane.call(service.renew, lease.owner, lease.epoch)
        result.update(digest=digest, business=business, visible=await rt.publish_proof(
            base, service, lease, end, last, digest))
    require(all(stage[k]["exitcode"] == 0 for k in ("model_worker", "decision_worker", "audit_worker")),
            "nonzero replacement process status")
    (root / "recovered.json").write_bytes(_encode(result))


def child(*args):
    asyncio.run(lane(*args))


def main():
    args = rt.options()
    require(args.restore and getattr(args, "seal_checkpoint", False) and os.name == "posix",
            "dedicated Linux recovery probe only")
    root = Path("/results") / uuid4().hex
    root.mkdir()
    print(root, flush=True)
    config = json.loads(Path("/app/server/config.example.json").read_text())
    repo = rt.AssetRepository(Path("/data/competition"))
    catalog = rt.ReplayDataCatalog([repo.load(m) for m in repo.catalog()])
    ctx, info = mp.get_context("spawn"), {}
    plan = rt.plan(catalog, config, args, date(2020, 4, 16), info)
    block = _pack_bootstrap(ctx, args, info, plan)
    for resumed, expected in ((False, -signal.SIGKILL), (True, 0)):
        worker = ctx.Process(target=child, args=(root, block, resumed))
        worker.start()
        worker.join(200)
        require(worker.exitcode == expected, "unexpected lane termination")
        name = "recovered" if resumed else "lost"
        data = json.loads((root / f"{name}.json").read_bytes())
        require(data["pid"] == worker.pid and data["run"] == info["run"], "wrong worker")
        print(name, worker.pid, data["start"], data["end"], flush=True)


if __name__ == "__main__":
    main()
