"""Bounded quote sends for one isolated P4 input stream."""
from __future__ import annotations

import asyncio
from math import isfinite
from time import perf_counter as clock, time_ns

from .asset_ticks import partition_for
from .preview_stream import _encode


MAX_BATCH = 32


def _prepare(client, quotes, first, targets):
    # Physical offsets include seeds and replayed duplicates. Logical sequence
    # numbers count only previously acknowledged unique quotes.
    offsets = {}
    records = []
    for seq, quote in enumerate(quotes, first):
        if (not isinstance(quote, dict) or quote.get("kind") != "quote"
                or quote.get("run_id") != client.run or quote.get("day") != client.day
                or type(quote.get("seq")) is not int or quote["seq"] != seq
                or not isinstance(quote.get("code"), str) or not quote["code"]):
            raise ValueError("invalid or out-of-order input quote")
        code = quote["code"]
        p = partition_for(code, len(client.parts))
        offset = offsets.get(p, targets[p])
        if offset < 1:
            raise ValueError("missing partition seed")
        records.append((seq, p, offset, code.encode(), _encode(quote)))
        offsets[p] = offset + 1
    return records


async def _enqueue(client, records, pending, trace=None):
    samples = getattr(client, "source_samples", None)
    for seq, p, _, key, raw in records:
        row = samples[seq - 1] if samples is not None and seq <= 2048 else None
        if row is not None:
            row["producer_wall_ns"] = time_ns()
        if trace is not None:
            started = clock()
        pending.append(await client.producer.send(client.topics["in"], raw, key=key, partition=p))
        if trace is not None:
            trace.track(started, pending[-1])
        if row is not None:
            row["enqueued_wall_ns"] = time_ns()
            # Keep per-record completion separate from publishing the whole ACK group.
            pending[-1].add_done_callback(lambda _, row=row: row.update(ack_wall_ns=time_ns()))


def _publish(client, records, receipts):
    for (_, p, offset, _, _), ack in zip(records, receipts, strict=True):
        if (ack is None or ack.topic != client.topics["in"] or type(ack.partition) is not int
                or type(ack.offset) is not int or (ack.partition, ack.offset) != (p, offset)):
            raise ValueError("unexpected Kafka input receipt")
    # No await until every position in the validated group is published.
    for seq, p, offset, key, raw in records:
        client.audit[p].append((key, raw))
        client.positions[seq] = (p, offset)
        client.targets[p] = offset + 1
        client.counts[p] += 1
        client.tails[p] = offset
        client.hashes[p].update(raw)


def _discard(pending):
    # Cancelling a receipt cannot retract an enqueued Kafka record.
    for receipt in pending:
        if not receipt.cancel() and not receipt.cancelled():
            receipt.exception()


def _claim(client, timeout_s):
    if type(timeout_s) not in (float, int) or not isfinite(timeout_s) or timeout_s <= 0:
        raise ValueError("expected a finite positive Kafka batch timeout")
    if getattr(client, "_batch_state", None) is not None:
        raise RuntimeError(f"Kafka batch {client._batch_state}")
    client._batch_state = "in progress"


async def send_batch(client, quotes: list[dict], *, timeout_s: float = 30.0, speculate=None) -> None:
    """Publish metadata only after all received quotes have valid broker ACKs.

    The caller owns ingress exclusively. This is not a Kafka transaction: an
    interrupted send may already be on the broker. Abort this run on failure,
    never retry its batch or switch the same client back to individual sends.
    """
    if not isinstance(quotes, list) or not 1 <= len(quotes) <= MAX_BATCH:
        raise ValueError("expected 1..32 received quotes")
    _claim(client, timeout_s)
    try:
        records = _prepare(client, quotes, len(client.positions) + 1, client.targets)
        await _deliver(client, records, timeout_s, speculate=speculate)
    except BaseException:
        client._batch_state = "failed"
        raise
    client._batch_state = None


async def _deliver(client, records, timeout_s, *, speculate=None, trace=None):
    """One claimed producer. Only publish after the entire prepared group has ACKed."""
    pending = []
    try:
        async with asyncio.timeout(timeout_s):
            if speculate is not None:
                # The model receives the very same immutable Kafka buffers.
                # Bounded model admission can backpressure the next produce.
                await speculate(tuple(records))
            # Await admission in source order, not delivery. The existing
            # idempotent producer keeps its acks=all and per-partition FIFO.
            await _enqueue(client, records, pending, trace)
            receipts = await asyncio.gather(*pending)
            if trace is not None:
                # gather can return eagerly for already completed futures.
                await trace.complete.wait()
        _publish(client, records, receipts)
    except BaseException as exc:
        _discard(pending)
        if isinstance(exc, asyncio.CancelledError) and not asyncio.current_task().cancelling():
            raise RuntimeError("broker receipt cancelled") from exc
        raise


async def send_pipeline(client, batches, acknowledge, depth: int, *, timeout_s: float = 30.0) -> int:
    """One ordered producer and one ordered ACK consumer. Return peak unpublished batches."""
    if type(depth) is not int or depth not in (2, 4):
        raise ValueError("expected a pipeline depth of 2 or 4")
    slots = asyncio.BoundedSemaphore(depth)
    queue = asyncio.Queue(depth)
    clock = asyncio.get_running_loop().time
    outstanding = {}
    peak = 0
    _claim(client, timeout_s)

    async def enqueue():
        nonlocal peak
        # Reserve offsets privately. A later group can reach Kafka before the
        # preceding ACK, but neither source audit nor sealing sees reservations.
        targets = client.targets.copy()
        first = len(client.positions) + 1
        while True:
            await slots.acquire()
            quotes = await anext(batches, None)
            if quotes is None:
                await queue.put(None)
                return
            if not isinstance(quotes, list) or not 1 <= len(quotes) <= MAX_BATCH:
                raise ValueError("expected 1..32 received quotes")
            records = _prepare(client, quotes, first, targets)
            pending = outstanding[first] = []
            deadline = clock() + timeout_s
            async with asyncio.timeout_at(deadline):
                await _enqueue(client, records, pending)
            peak = max(peak, len(outstanding))
            for _, p, offset, _, _ in records:
                targets[p] = offset + 1
            queue.put_nowait((first, records, deadline))
            first += len(records)

    async def confirm():
        while (item := await queue.get()) is not None:
            first, records, deadline = item
            if clock() >= deadline:
                raise TimeoutError("Kafka pipeline deadline elapsed")
            async with asyncio.timeout_at(deadline):
                receipts = await asyncio.gather(*outstanding[first])
            _publish(client, records, receipts)
            del outstanding[first]
            await acknowledge(first - 1, first - 1 + len(records))
            slots.release()

    async def guarded(work):
        # A cancelled broker future must fail the group, not silently let its
        # sibling wait forever for a slot or a receipt.
        try:
            await work()
        except asyncio.CancelledError as exc:
            if not asyncio.current_task().cancelling():
                raise RuntimeError("broker receipt cancelled") from exc
            raise

    try:
        async with asyncio.TaskGroup() as tasks:
            writer = tasks.create_task(guarded(enqueue))
            reader = tasks.create_task(guarded(confirm))
        writer.result()
        reader.result()
    except BaseException:
        client._batch_state = "failed"
        for pending in outstanding.values():
            _discard(pending)
        raise
    client._batch_state = None
    return peak
