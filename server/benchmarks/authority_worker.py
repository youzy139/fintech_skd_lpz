"""Isolated window decision authority. No subscription to the Flink transaction output."""
from __future__ import annotations

import argparse
import asyncio
from contextlib import AsyncExitStack
from datetime import date, timedelta
from hashlib import sha256
import json
import os
from pathlib import Path
from time import monotonic
from uuid import uuid4

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from app.services.replay import ReplayDataCatalog
from app.services.replay_feed import advance_checked
from app.services.replay_shadow import ReplayFeatureShadow
from market_core.domain.events import MarketDayEvent
from market_core.ingestion.assets import AssetRepository
from market_core.models.feature_contracts import market_input_version

from .authority_store import Authority, LeaseBusy
from .shard_store import JournalOwner
from .confirmation_worker import load_runs
from .window_proof import WindowProof, business_digest


def contract_for(history, config, plans):
    spec = dict(protocol="isolated-window-v1", history=history, plans=plans,
                model=config["model"], alerts=config["alerts"])
    return sha256(json.dumps(spec, sort_keys=True, allow_nan=False).encode()).hexdigest()


def history_versions(catalog, plans):
    return {run: catalog.input_version(date.fromisoformat(days[0]) - timedelta(days=1))
            for run, days in plans.items()}


def prewarm(catalog, config, plans):
    history = history_versions(catalog, plans)
    engines = {run: catalog.build_engine(config["model"], config["alerts"], date.fromisoformat(days[0]))
               for run, days in plans.items()}
    return history, engines


def checked_engines(snapshot, config, plans, contract):
    history, engines = snapshot
    if (set(engines) != set(plans) or len({id(e) for e in engines.values()}) != len(plans)
            or contract_for(history, config, plans) != contract):
        raise ValueError("different calculation contract")
    for run, engine in engines.items():
        if (engine.model_settings != config["model"] or engine.alert_settings != config["alerts"]
                or market_input_version(engine.history) != history[run]):
            raise ValueError("wrong prewarm inputs or configuration")
        if engine.last_event_date is not None or any(
                not asset.frame.empty and asset.frame["date"].max().date() >= date.fromisoformat(plans[run][0])
                for asset in engine.history):
            raise ValueError("cache must contain only pre-start history")
    return engines


def compute(engine, shadow, raw):
    event = json.loads(raw)
    result, check = advance_checked(engine, MarketDayEvent.from_dict(event).to_batch(), shadow,
                                    event.get("shadow_features"))
    if check["source"] != "flink" or check["status"] != "matched":
        raise ValueError("unverified candidate")
    return dict(features=result.features, state=result.state, alerts=list(result.alerts))


async def _db_call(store, method, *args, **kwargs):
    if isinstance(store, JournalOwner):
        return await store.call(method, *args, **kwargs)
    result = getattr(store, method)(*args, **kwargs)
    return result, getattr(store, "lock_ms", None)


class Writer:
    def __init__(self, run, days, contract, engine, store, owner, epoch):
        self.run = run
        self.days = days
        self.store = store
        self.fence = run, owner, epoch
        self.engine = engine
        self.shadow = ReplayFeatureShadow(engine, date.fromisoformat(days[0]), True)
        self.proof = WindowProof(run, days, contract)
        self.history = {}
        self.source = TopicPartition(f"marketlens.resident.{run}.in", 0)
        self.candidate = TopicPartition(f"marketlens.resident.{run}.candidate", 0)

    async def restore(self, consumer, *, cooperative=False):
        history, _ = await _db_call(self.store, "history", self.run)
        if not history:
            return
        through = max(row["proof"]["input_offset"] for row in history)
        while True:
            record = await consumer.getone(self.source)
            self.proof.ingest(record.offset, record.value)
            if record.offset >= through:
                break
            if cooperative:
                await asyncio.sleep(0)
        for row in history:
            proof = self.proof.prove(row["raw"])
            if proof != row["proof"]:
                raise ValueError("input replay did not reproduce the durable proof")
            rebuilt = compute(self.engine, self.shadow, row["raw"])
            if rebuilt != row["result"]:
                raise ValueError("model replay disagrees with the committed decision")
            self.history[row["day"]] = row
            if cooperative:
                await asyncio.sleep(0)

    async def flush(self, producer, crash, *, first_only=False, timing=None, owner_loop=None):
        async def on_owner(method, *args):
            call = _db_call(self.store, method, *args)
            if owner_loop is None:
                return await call
            return await asyncio.wrap_future(asyncio.run_coroutine_threadsafe(call, owner_loop))

        started = monotonic()
        pending, _ = await on_owner("pending", *self.fence)
        if first_only and not pending:
            raise RuntimeError("missing durable outbox entry")
        for payload in pending[:1] if first_only else pending:
            event = json.loads(payload)
            if timing is not None and (event["run"], event["day"]) != (timing["run"], timing["day"]):
                raise ValueError("outbox order changed")
            dispatch = monotonic()
            await producer.send_and_wait(f"marketlens.resident.{self.run}.decisions", payload,
                                         key=event["id"].encode(), partition=0)
            ack = monotonic()
            if crash == "published":
                os._exit(93)
            _, mark_lock_ms = await on_owner("mark_sent", *self.fence, event["id"])
            if timing is not None:
                finished = monotonic()
                timing.update(outbox_read_ms=(dispatch - started) * 1000, kafka_ack_ms=(ack - dispatch) * 1000,
                              mark_ms=(finished - ack) * 1000, mark_lock_ms=mark_lock_ms,
                              finished_at=finished, ack_at=ack)

    async def accept(self, message, consumer, producer, crash, emit, publisher=None, *, merge_only=False):
        from .window_proof import NeedInput
        acquired = monotonic()
        while True:
            try:
                proof = self.proof.prove(message.value)
                break
            except NeedInput:
                source = await consumer.getone(self.source)
                self.proof.ingest(source.offset, source.value)
        day = proof["day"]
        verified = monotonic()
        old = self.history.get(day)
        if old:
            if business_digest(old["raw"]) != proof["business_digest"]:
                raise ValueError("changed window on replay")
            result = old["result"]
        else:
            if day != self.days[len(self.history)]:
                raise ValueError("candidate arrived out of order")
            result = compute(self.engine, self.shadow, message.value)
        calculated = monotonic()
        combined = merge_only or publisher is not None
        if not combined:
            self.store.renew(*self.fence)
        _, lock_ms = await _db_call(self.store, "commit", *self.fence, day, message.offset, message.value, proof, result,
                                    renew_ms=5000 if combined else None,
                                    before_commit=(lambda: os._exit(91)) if crash == "before" else None)
        if crash == "committed":
            os._exit(92)
        if not old:
            self.history[day] = dict(raw=message.value, result=result)
            committed = monotonic()
            emit(dict(run=self.run, day=day, committed_at=committed, commit_lock_ms=lock_ms,
                      proof_ms=(verified - acquired) * 1000, model_ms=(calculated - verified) * 1000,
                      storage_ms=(committed - calculated) * 1000))
        if old:
            if publisher is None:
                await self.flush(producer, crash)
            return
        timing = dict(run=self.run, day=day, offered_at=committed)
        if publisher is None:
            timing.update(queued=0, oldest_ms=0, offer_wait_ms=0, queue_wait_ms=0,
                          admitted_at=committed, started_at=committed)
            await self.flush(producer, crash, timing=timing)
            emit(dict(publication=timing))
        else:
            await publisher.enqueue(self, timing, emit)


class OutboxPublisher:
    """A bounded queue of wakeups. The durable outbox owns the payloads."""
    def __init__(self, producer, crash):
        self.producer, self.crash = producer, crash
        self.queue = asyncio.Queue(maxsize=4)
        self.waiting = {}
        self.stats = dict(capacity=self.queue.maxsize, peak=0, published=0, blocked=0, blocked_ms=0.0)

    async def enqueue(self, writer, timing=None, emit=None):
        item = writer, timing, emit
        if self.queue.full():
            start = monotonic()
            self.stats["blocked"] += 1
            await self.queue.put(item)
            self.stats["blocked_ms"] += (monotonic() - start) * 1000
        else:
            self.queue.put_nowait(item)
        if timing is not None:
            now = monotonic()
            self.waiting[id(timing)] = now
            timing.update(admitted_at=now, queued=self.queue.qsize(),
                          offer_wait_ms=(now - timing["offered_at"]) * 1000,
                          oldest_ms=(now - min(self.waiting.values())) * 1000)
        self.stats["peak"] = max(self.stats["peak"], self.queue.qsize())
        await asyncio.sleep(0)

    async def publish(self):
        while (item := await self.queue.get()) is not None:
            writer, timing, emit = item
            if timing is not None:
                started = monotonic()
                timing.update(started_at=started, queue_wait_ms=(started - self.waiting.pop(id(timing))) * 1000)
            async with asyncio.timeout(15):
                await writer.flush(self.producer, self.crash, first_only=True, timing=timing)
            if timing is not None:
                emit(dict(publication=timing))
            self.stats["published"] += 1

    async def drain(self, task):
        started = monotonic()
        await self.queue.put(None)
        await task
        self.stats["drain_ms"] = (monotonic() - started) * 1000


async def _heartbeat(stores, writers):
    while True:
        await asyncio.sleep(1)
        async with asyncio.TaskGroup() as pulses:
            for writer in writers.values():
                pulses.create_task(_db_call(stores[writer.run], "renew", *writer.fence))


async def run_service(root, crash, snapshot, emit, *, private=None, compact=False, merge_only=False,
                      partitioned=False, single_writer=False, sharded=False, owned=False):
    plans = load_runs(root, allow_journal=private is not None)
    config = json.loads(Path("/app/server/config.example.json").read_text(encoding="utf-8"))
    if private is not None:
        bound, engines = private
    elif snapshot is None:
        repo = AssetRepository(Path("/data/competition"))
        catalog = ReplayDataCatalog([repo.load(m) for m in repo.catalog()])
        snapshot = prewarm(catalog, config, plans)
    contract = (root / "contract.txt").read_text(encoding="ascii")
    if private is None:
        engines = checked_engines(snapshot, config, plans, contract)
    elif bound != contract or set(engines) != set(plans):
        raise ValueError("unbound private engines")
    async with AsyncExitStack() as stack:
        if owned:
            if not (sharded and partitioned and compact) or single_writer or merge_only:
                raise ValueError("journal owners require sharded publishers")
            stores = {run: await stack.enter_async_context(JournalOwner(root, plans, contract, run))
                      for run in plans}
        else:
            if sharded:
                from .shard_store import ShardGroup
                store = ShardGroup(root, plans, contract)
                stores = store
            else:
                store = Authority(root / "authority.sqlite", plans, contract)
                stores = dict.fromkeys(plans, store)
            stack.callback(store.close)
        owner = uuid4().hex
        consumer = AIOKafkaConsumer(bootstrap_servers="kafka:9092", group_id=None, enable_auto_commit=False,
                                    isolation_level="read_committed", auto_offset_reset="none", fetch_max_wait_ms=25)
        producer = AIOKafkaProducer(bootstrap_servers="kafka:9092", acks="all", enable_idempotence=True)
        for client in (consumer, producer):
            stack.push_async_callback(client.stop)
            await client.start()
        writers = {}
        if compact:
            # A lost fence cancels recovery, consumption and publication together.
            leases = await stack.enter_async_context(asyncio.TaskGroup())
            heartbeat = leases.create_task(_heartbeat(stores, writers))
        for run, days in plans.items():
            async with asyncio.timeout(12):
                while True:
                    try:
                        epoch, _ = await _db_call(stores[run], "acquire", run, owner)
                        break
                    except LeaseBusy:
                        await asyncio.sleep(0.1)
            writer = Writer(run, days, contract, engines[run], stores[run], owner, epoch)
            writers[writer.candidate] = writer
        positions = {w.source: 0 for w in writers.values()}
        for writer in writers.values():
            positions[writer.candidate], _ = await _db_call(stores[writer.run], "position", writer.run)
        starts = await consumer.beginning_offsets(list(positions))
        ends = await consumer.end_offsets(list(positions))
        consumer.assign(list(positions))
        for part, pos in positions.items():
            if not starts[part] <= pos <= ends[part]:
                raise ValueError("checkpoint outside retained input")
            consumer.seek(part, pos)
        for writer in writers.values():
            async with asyncio.timeout(15):
                await writer.restore(consumer, cooperative=compact)
                await writer.flush(producer, crash)
        emit(dict(ready=True, epochs={w.run: w.fence[-1] for w in writers.values()}))
        async with asyncio.TaskGroup() as group:
            publisher = OutboxPublisher(producer, crash) if compact and not merge_only else None
            if partitioned:
                from .partitioned_delivery import PartitionedPublisher
                publisher = PartitionedPublisher(root, plans, contract, crash, owner_store=store if single_writer else None,
                                                 sharded=sharded, owners=stores if owned else None)
            if publisher:
                task = group.create_task(publisher.publish())
                if partitioned:
                    await publisher.ready.wait()
            renewed = monotonic()
            while True:
                if not compact and monotonic() - renewed >= 1:
                    for writer in writers.values():
                        store.renew(*writer.fence)
                    renewed = monotonic()
                batches = await consumer.getmany(*writers, timeout_ms=100)
                for partition, records in batches.items():
                    for msg in records:
                        async with asyncio.timeout(15):
                            if merge_only:
                                await writers[partition].accept(msg, consumer, producer, crash, emit, merge_only=True)
                            else:
                                await writers[partition].accept(msg, consumer, producer, crash, emit, publisher)
                if all(len(w.history) == len(w.days) for w in writers.values()):
                    break
            if publisher:
                await publisher.drain(task)
                for writer in writers.values():
                    pending, _ = await _db_call(stores[writer.run], "pending", *writer.fence)
                    if pending:
                        raise RuntimeError("outbox not drained")
                emit(dict(publisher=publisher.stats))
            if compact:
                heartbeat.cancel()


def spawn_writer(root, crash, snapshot, pipe):
    with pipe:
        asyncio.run(run_service(root, crash, snapshot, lambda record: pipe.send_bytes(json.dumps(record).encode())))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--crash", choices=("before", "committed", "published"))
    args = parser.parse_args()
    asyncio.run(run_service(args.directory, args.crash, None, lambda record: print(json.dumps(record), flush=True)))
