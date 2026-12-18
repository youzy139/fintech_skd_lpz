"""Bounded quote sends for one isolated P4 input stream."""
from __future__ import annotations

import asyncio
from math import isfinite

from .asset_ticks import partition_for
from .preview_stream import _encode


MAX_BATCH = 32


def _prepare(client, quotes):
    # Physical offsets include seeds and replayed duplicates. Logical sequence
    # numbers count only previously acknowledged unique quotes.
    first = len(client.positions) + 1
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
        offset = offsets.get(p, client.targets[p])
        if offset < 1:
            raise ValueError("missing partition seed")
        records.append((seq, p, offset, code.encode(), _encode(quote)))
        offsets[p] = offset + 1
    return records


async def send_batch(client, quotes: list[dict], *, timeout_s: float = 30.0) -> None:
    """Publish metadata only after all received quotes have valid broker ACKs.

    The caller owns ingress exclusively. This is not a Kafka transaction: an
    interrupted send may already be on the broker. Abort this run on failure,
    never retry its batch or switch the same client back to individual sends.
    """
    if not isinstance(quotes, list) or not 1 <= len(quotes) <= MAX_BATCH:
        raise ValueError("expected 1..32 received quotes")
    if type(timeout_s) not in (float, int) or not isfinite(timeout_s) or timeout_s <= 0:
        raise ValueError("expected a finite positive Kafka batch timeout")
    if getattr(client, "_batch_state", None) is not None:
        raise RuntimeError(f"Kafka batch {client._batch_state}")
    client._batch_state = "in progress"
    pending = []
    try:
        records = _prepare(client, quotes)
        topic = client.topics["in"]
        async with asyncio.timeout(timeout_s):
            # Await admission in source order, not delivery. The existing
            # idempotent producer keeps its acks=all and per-partition FIFO.
            for _, p, _, key, raw in records:
                pending.append(await client.producer.send(topic, raw, key=key, partition=p))
            receipts = await asyncio.gather(*pending)
        for (_, p, offset, _, _), ack in zip(records, receipts, strict=True):
            if (ack is None or ack.topic != topic or type(ack.partition) is not int
                    or type(ack.offset) is not int or (ack.partition, ack.offset) != (p, offset)):
                raise ValueError("unexpected Kafka input receipt")

        # No await in this section. Keep the same append/index interface as
        # Partitioned.send so audit and positions can be disk-backed.
        for seq, p, offset, key, raw in records:
            client.audit[p].append((key, raw))
            client.positions[seq] = (p, offset)
            client.targets[p] = offset + 1
            client.counts[p] += 1
            client.tails[p] = offset
            client.hashes[p].update(raw)
    except BaseException as exc:
        client._batch_state = "failed"
        # Dropping a delivery future does not retract an enqueued record.
        # Consume failures even if a later admission failed before gather.
        for receipt in pending:
            if not receipt.cancel() and not receipt.cancelled():
                receipt.exception()
        if isinstance(exc, asyncio.CancelledError) and not asyncio.current_task().cancelling():
            raise RuntimeError("broker receipt cancelled") from exc
        raise
    client._batch_state = None
