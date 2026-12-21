"""Matched P4 ingress clocks, with optional one-batch WebSocket read-ahead."""
from __future__ import annotations

import asyncio
from time import perf_counter as clock

from .p4_kafka_batch import MAX_BATCH, _claim, _deliver, _prepare


class DeliveryClock:
    """Bounded by the paired subscription credits. Only the event loop writes samples."""

    def __init__(self, samples):
        self.samples = samples
        self.times = [None] * 128

    def publish(self, first, last):
        # Under the direct delivery publisher's lock, before advancing the cursor.
        at = clock()
        for seq in range(first, last + 1):
            self.times[(seq - 1) % 128] = seq, at

    def sending(self, seq):
        now = clock()
        stamp = self.times[(seq - 1) % 128]
        if stamp is None or stamp[0] != seq or stamp[1] > now:
            raise ValueError("missing or overwritten publication clock")
        self.samples[seq - 1].update(published_at=stamp[1], ws_begin_at=now)


class _Receipts:
    """Time the actual delivery callbacks without touching the spool from a late callback."""

    def __init__(self, count):
        self.remaining = count
        self.complete = asyncio.Event()
        self.stamps = []

    def track(self, started, receipt):
        stamps = [started, clock()]
        self.stamps.append(stamps)

        def delivered(_):
            stamps.append(clock())
            self.remaining -= 1
            if not self.remaining:
                self.complete.set()

        receipt.add_done_callback(delivered)


async def _double_buffer(prepare, produce):
    ready = asyncio.Queue(1)
    free = asyncio.BoundedSemaphore(1)

    async def read():
        try:
            while True:
                # Queue.put alone would allow reading a third batch while
                # blocked on a full queue. Reserve *before* the first recv.
                await free.acquire()
                item = await prepare()
                ready.put_nowait(item)
                if item is None:
                    return
        except asyncio.CancelledError as exc:
            if not asyncio.current_task().cancelling():
                raise RuntimeError("input frame cancelled") from exc
            raise

    async with asyncio.TaskGroup() as tasks:
        tasks.create_task(read())
        while (item := await ready.get()) is not None:
            free.release()
            await produce(*item)


async def receive_batches(client, batches, acknowledge, samples, *, buffered, timeout_s=30.0):
    """Keep one Kafka group in flight in both modes, including partial recovery groups."""
    _claim(client, timeout_s)
    try:
        # Only the reader can see these predicted offsets. Never let lookahead
        # mutate the published positions, input audit, seal or model inbox.
        targets = client.targets.copy()
        first = len(client.positions) + 1
        previous_ack = 0.

        async def prepare():
            nonlocal first
            quotes = await anext(batches, None)
            if quotes is None:
                return None
            if not isinstance(quotes, list) or not 1 <= len(quotes) <= MAX_BATCH:
                raise ValueError("expected 1..32 received quotes")
            records = _prepare(client, quotes, first, targets)
            for _, p, offset, _, _ in records:
                targets[p] = offset + 1
            first += len(records)
            return records, clock()

        async def produce(records, ready):
            nonlocal previous_ack
            taken = clock()
            start = records[0][0] - 1
            stop = start + len(records)
            if start != len(client.positions):
                raise ValueError("noncontiguous input batch")
            trace = _Receipts(len(records))
            await _deliver(client, records, timeout_s, trace=trace)
            published = await acknowledge(start, stop)
            dispatched = clock()
            last = max(stamps[2] for stamps in trace.stamps)
            for row, (send, queued, receipt) in zip(samples[start:stop], trace.stamps, strict=True):
                sent = row["sent"]
                # In B, a frame may arrive before the preceding batch ACKs.
                # Only count the intersection with its actual send-to-recv span.
                row.update(prior_ack_overlap_ms=min(row["ingress_ms"], max(0., (previous_ack - sent) * 1000)),
                           batch_ready_ms=(ready - sent) * 1000, batch_taken_ms=(taken - sent) * 1000,
                           produce_ms=(send - sent) * 1000, produce_queued_ms=(queued - sent) * 1000,
                           receipt_ms=(receipt - sent) * 1000, last_receipt_ms=(last - sent) * 1000,
                           ack_dispatched_ms=(dispatched - sent) * 1000)
            previous_ack = published

        if buffered:
            await _double_buffer(prepare, produce)
        else:
            while (item := await prepare()) is not None:
                await produce(*item)
    except BaseException:
        client._batch_state = "failed"
        raise
    client._batch_state = None
