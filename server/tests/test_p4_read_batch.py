from __future__ import annotations

import asyncio
from contextlib import nullcontext
from hashlib import sha256

import pytest

from benchmarks.p4_kafka_batch import send_batch
from benchmarks.p4_partitioned import Partitioned
from benchmarks.p4_spool import Spool
from benchmarks.preview_stream import _encode
from test_p4_kafka_batch import Broker, QUOTES, SEED as BASE_SEED


SEED = dict(BASE_SEED, seq=0)


class Consumer:
    """A single consumer shared with the output readers, just like the driver."""

    def __init__(self, client):
        self.log = client.producer.log
        self.cursors = dict.fromkeys(client.parts, 0)
        self.calls = []
        self.parts = client.inputs
        self.blocked = asyncio.Event()
        self.block = False

    async def getmany(self, *parts, timeout_ms, max_records):
        self.calls.append((parts, max_records))
        if self.block:
            self.blocked.set()
            await asyncio.Event().wait()
        fetched = {}
        for part in parts or reversed(self.parts):
            p = part.partition
            start = self.cursors[p]
            records = self.log[p][start:start + max_records]
            if records:
                fetched[part] = records
                self.cursors[p] += len(records)
                max_records -= len(records)
                if not max_records:
                    break
        if not fetched:
            await asyncio.Event().wait()
        return fetched

    async def getone(self, part):
        return (await self.getmany(part, timeout_ms=100, max_records=1))[part][0]


async def seeded(spool=None):
    client = Partitioned(SEED, 5)
    if spool is not None:
        client.audit, client.positions = spool.audit, spool.positions
    client.producer = Broker()
    client.consumer = Consumer(client)
    await client.initialize(SEED)
    return client


async def send(client, quotes):
    task = asyncio.create_task(send_batch(client, quotes))
    pending = [await client.producer.pending.get() for _ in quotes]
    for future, ack in reversed(pending):
        future.set_result(ack)
    await task


@pytest.mark.parametrize("mode", ["ordered", "drain"])
@pytest.mark.parametrize("prime", [False, True])
@pytest.mark.parametrize("disk", [False, True])
def test_batches_match_original_bytes_across_partitions_and_savepoint(mode, prime, disk):
    async def run():
        with Spool(SEED["partitions"]) if disk else nullcontext() as spool:
            client = await seeded(spool)
            if prime:
                await client.prime({})
            await send(client, QUOTES[:32])
            assert any(not n for n in client.counts.values())
            observed = []
            async with client.fetching(mode):
                observed += await client.read_batch(0, 8, QUOTES[:8])
                assert sum(client.read.values()) == 8 + (7 if prime else len(set(p for p, *_ in observed)))
                observed += await client.read_batch(8, 32, QUOTES[8:32])
                await client.verify_source()
            if mode == "ordered":
                assert any(size > 1 for _, size in client.consumer.calls)
            else:
                assert client.consumer.calls.count(((), 128)) == 2
            p = client.positions[1][0]
            await client.send(QUOTES[0], p)
            await client.verify_source()
            duplicate = client.read[p] - 1
            await send(client, QUOTES[32:])
            async with client.fetching(mode):
                observed += await client.read_batch(32, 35, QUOTES[32:])
                await client.verify_source()
            assert observed == [(*client.positions[q["seq"]], _encode(q)) for q in QUOTES]
            assert all((p1, offset) != (p, duplicate) for p1, offset, _ in observed)
            assert client.read == client.targets == client.consumer.cursors
            assert sum(client.read.values()) == 7 + len(QUOTES) + 1
            assert sum(client.counts.values()) == len(QUOTES)
            for p in client.parts:
                assert client.hashes[p].digest() == sha256(b"".join(raw for i, _, raw in observed if i == p)).digest()
            await client.seal({}, None)
            await client.verify_source()
            assert sum(client.read.values()) == 7 * 2 + len(QUOTES) + 1

    asyncio.run(asyncio.wait_for(run(), 3))


@pytest.mark.parametrize("fault", ["key", "topic", "partition", "offset", "value", "seed", "swap", "gap"])
def test_wrong_batch_poisons_reader_without_advancing_any_cursor(fault):
    async def run():
        client = await seeded()
        await send(client, QUOTES[:8])
        p, offset = client.positions[8]
        if fault == "seed":
            client.producer.log[p][0].value = b"other seed"
        elif fault == "swap":
            first = client.positions[1]
            other = next(i for i, pair in client.positions.items() if pair[0] != first[0])
            client.positions[1], client.positions[other] = client.positions[other], first
        elif fault == "gap":
            client.positions[8] = p, offset - 1
        else:
            row = client.producer.log[p][offset]
            setattr(row, fault, b"wrong" if fault in ("key", "value") else -1)
        with pytest.raises(ValueError):
            await client.read_batch(0, 8, QUOTES[:8])
        assert not sum(client.read.values())
        with pytest.raises(RuntimeError, match="failed"):
            await client.read_batch(0, 8, QUOTES[:8])
        with pytest.raises(RuntimeError, match="failed"):
            await client.read_through(p, offset)

    asyncio.run(asyncio.wait_for(run(), 3))


@pytest.mark.parametrize("start,stop", [(0, 0), (0, 33), (0, 9), (0, True), (False, 3), (1, 5), (-1, 1)])
def test_unpublished_or_out_of_sequence_ranges_never_fetch(start, stop):
    async def run():
        client = await seeded()
        await send(client, QUOTES[:8])
        with pytest.raises(ValueError):
            await client.read_batch(start, stop, QUOTES[start:stop])
        assert not client.consumer.calls

    asyncio.run(asyncio.wait_for(run(), 3))


def test_blocked_read_is_exclusive_and_cancellation_cannot_fall_back():
    async def run():
        client = await seeded()
        await send(client, QUOTES[:8])
        client.consumer.block = True
        task = asyncio.create_task(client.read_batch(0, 8, QUOTES[:8]))
        await client.consumer.blocked.wait()
        with pytest.raises(RuntimeError, match="in progress"):
            await client.read_batch(0, 8, QUOTES[:8])
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        with pytest.raises(RuntimeError, match="failed"):
            await client.read_batch(0, 8, QUOTES[:8])
        assert not sum(client.read.values())

    asyncio.run(asyncio.wait_for(run(), 3))


@pytest.mark.parametrize("fault", ["size", "day", "run", "seq", "price", "code", "key", "body"])
def test_plan_mismatch_even_if_ack_and_broker_agree(fault):
    async def run():
        client = await seeded()
        await send(client, QUOTES[:8])
        planned = [dict(q) for q in QUOTES[:8]]
        p, offset = client.positions[8]
        if fault in ("key", "body"):
            row = client.producer.log[p][offset]
            if fault == "key":
                row.key = b"other key"
            else:
                row.value = _encode(dict(planned[-1], value=0))
            client.audit[p][offset] = row.key, row.value
        elif fault == "size":
            planned.pop()
        else:
            name = {"run": "run_id", "price": "value"}.get(fault, fault)
            planned[-1][name] = 99
        with pytest.raises(ValueError):
            await client.read_batch(0, 8, planned)
        assert not sum(client.read.values())

    asyncio.run(asyncio.wait_for(run(), 3))


def test_broker_records_are_not_authoritative_until_acknowledged():
    async def run():
        client = await seeded()
        task = asyncio.create_task(send_batch(client, QUOTES[:8]))
        pending = [await client.producer.pending.get() for _ in range(8)]
        for receipt, ack in pending[1:]:
            receipt.set_result(ack)
        assert sum(map(len, client.producer.log.values())) == len(SEED["partitions"]) + 8
        with pytest.raises(ValueError, match="ACK"):
            await client.read_batch(0, 8, QUOTES[:8])
        assert not client.consumer.calls and not client.positions
        pending[0][0].set_result(pending[0][1])
        await task
        with pytest.raises(RuntimeError, match="failed"):
            await client.read_batch(0, 8, QUOTES[:8])

    asyncio.run(asyncio.wait_for(run(), 3))


def test_unchecked_business_rows_cannot_be_swallowed_by_the_tail_check():
    async def run():
        client = await seeded()
        await send(client, QUOTES[:32])
        await client.read_batch(0, 31, QUOTES[:31])
        with pytest.raises(ValueError, match="incomplete Kafka batch audit"):
            await client.verify_source()
        with pytest.raises(RuntimeError, match="failed"):
            await client.read_batch(31, 32, QUOTES[31:32])

    asyncio.run(asyncio.wait_for(run(), 3))
