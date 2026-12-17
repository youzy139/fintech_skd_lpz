"""Two ordered publication lanes, sharing a dedicated Kafka I/O loop."""
from __future__ import annotations

import asyncio
from contextlib import AsyncExitStack
from time import monotonic

from aiokafka import AIOKafkaProducer

from .authority_store import Authority
from .authority_worker import Writer


class _Sender:
    # No model is shared. All SQLite calls execute on the connection's owning loop.
    flush = Writer.flush

    def __init__(self, fence, store):
        self.fence, self.store = fence, store
        self.run = fence[0]


class PartitionedPublisher:
    """Bound waiting work before scheduling on the other loop, including loop callbacks."""
    def __init__(self, root, plans, contract, crash, *, owner_store=None, sharded=False, owners=None):
        if owners is not None and (not sharded or owners.keys() != plans.keys()):
            raise ValueError("unexpected publisher ownership")
        self.owners = owners
        if sharded and owner_store is not None:
            raise ValueError("sharded publishing needs independent connections")
        self.sharded = sharded
        if len(plans) != 2:
            raise ValueError("expected two independent runs")
        self.root, self.plans, self.contract, self.crash = root, plans, contract, crash
        self.owner = asyncio.get_running_loop()
        self.owner_store = owner_store
        self.ready = asyncio.Event()
        self.slots = {run: asyncio.BoundedSemaphore(2) for run in plans}
        self.stats = dict(capacity=4, per_run=2, peak=0, published=0, blocked=0, blocked_ms=0.0)
        self.io = None
        self.closing = False

    async def publish(self):
        job = asyncio.create_task(asyncio.to_thread(asyncio.run, self._run()))
        try:
            await asyncio.shield(job)
        except asyncio.CancelledError:
            self.closing = True
            if self.io is not None and not self.io.is_closed():
                try:
                    self.io.call_soon_threadsafe(self.worker.cancel)
                except RuntimeError:
                    pass  # the other loop finished during cancellation
            await asyncio.gather(job, return_exceptions=True)
            raise

    async def _run(self):
        self.worker = asyncio.current_task()
        self.io = asyncio.get_running_loop()
        if self.closing:
            return
        self.queues = {run: asyncio.Queue(maxsize=2) for run in self.plans}
        self.waiting = {}
        async with AsyncExitStack() as stack:
            store = self.owner_store
            if self.owners is not None:
                store = self.owners
            elif self.sharded:
                from .shard_store import ShardGroup
                store = ShardGroup(self.root, self.plans, self.contract)
                stack.callback(store.close)
            elif store is None:
                store = Authority(self.root / "authority.sqlite", self.plans, self.contract)
                stack.callback(store.close)
            producer = AIOKafkaProducer(bootstrap_servers="kafka:9092", acks="all", enable_idempotence=True)
            stack.push_async_callback(producer.stop)
            async with asyncio.timeout(15):
                await producer.start()
            async with asyncio.TaskGroup() as group:
                for run in self.plans:
                    group.create_task(self._lane(run, store[run] if self.sharded else store, producer))
                self.owner.call_soon_threadsafe(self.ready.set)

    async def _lane(self, run, store, producer):
        queue = self.queues[run]
        while (item := await queue.get()) is not None:
            fence, timing, emit = item
            started = monotonic()
            self.owner.call_soon_threadsafe(self.slots[run].release)
            timing.update(started_at=started, queue_wait_ms=(started - self.waiting.pop(id(timing))) * 1000)
            async with asyncio.timeout(15):
                await _Sender(fence, store).flush(producer, self.crash, first_only=True, timing=timing,
                                                 owner_loop=self.owner if self.owner_store is not None else None)
            self.stats["published"] += 1
            self.owner.call_soon_threadsafe(emit, dict(publication=timing))

    def _offer(self, fence, timing, emit):
        now = monotonic()
        self.waiting[id(timing)] = now
        timing.update(admitted_at=now, queued=len(self.waiting),
                      offer_wait_ms=(now - timing["offered_at"]) * 1000,
                      oldest_ms=(now - min(self.waiting.values())) * 1000)
        self.stats["peak"] = max(self.stats["peak"], len(self.waiting))
        self.queues[fence[0]].put_nowait((fence, timing, emit))

    async def enqueue(self, writer, timing, emit):
        slot = self.slots[writer.run]
        blocked = slot.locked()
        start = monotonic()
        await slot.acquire()
        if blocked:
            self.stats["blocked"] += 1
            self.stats["blocked_ms"] += (monotonic() - start) * 1000
        self.io.call_soon_threadsafe(self._offer, writer.fence, timing, emit)
        await asyncio.sleep(0)

    async def drain(self, task):
        started = monotonic()
        for run, slot in self.slots.items():
            await slot.acquire()
            self.io.call_soon_threadsafe(self.queues[run].put_nowait, None)
        await task
        self.stats["drain_ms"] = (monotonic() - started) * 1000
