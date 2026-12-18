from __future__ import annotations

import asyncio
from contextlib import AsyncExitStack
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from benchmarks import p4_partitioned as transport
from benchmarks.p4_partitioned import Partitioned
from test_p4_read_batch import QUOTES, SEED, seeded, send


class Reader:
    def __init__(self, **kwargs):
        self.config = kwargs
        self.batches = asyncio.Queue()
        self.seeks = 0
        self.stopped = False

    async def start(self):
        pass

    async def stop(self):
        self.stopped = True

    def assign(self, parts):
        self.parts = parts

    async def seek_to_beginning(self):
        self.seeks += 1

    async def getmany(self, *, timeout_ms, max_records):
        assert (timeout_ms, max_records) == (100, 128)
        return await self.batches.get()

    async def getone(self, part):
        assert part in self.parts
        return self


@pytest.mark.parametrize("split", [False, True])
def test_assign_once_and_check_every_tail_across_two_phases(monkeypatch, split):
    async def run():
        client = Partitioned(SEED, 5)
        admin = SimpleNamespace(start=AsyncMock(), close=AsyncMock(),
                                create_topics=AsyncMock(return_value=SimpleNamespace(topic_errors=[])))
        monkeypatch.setattr(transport, "AIOKafkaAdminClient", lambda **kw: admin)
        monkeypatch.setattr(transport, "AIOKafkaProducer", Reader)
        monkeypatch.setattr(transport, "AIOKafkaConsumer", Reader)
        client.manager = SimpleNamespace(start=AsyncMock(return_value="job"), stop=AsyncMock(return_value="saved"),
                                         _request_sync=lambda _: {"vertices": [dict(name="source", parallelism=2)]})

        async def drain(reader, parts):
            assert reader.parts == parts
            return {part: 1 for part in parts}

        async def barrier(stage):
            stage["checkpoints"] = dict(restored=1, failed=0)

        client.barrier = barrier
        monkeypatch.setattr(transport, "check_drained", drain)
        async with AsyncExitStack() as stack:
            await client.open(stack, split=split)
            readers = [client.consumer]
            if split:
                readers.append(client.source_consumer)
                assert client.source_consumer.parts == client.inputs
                assert client.consumer.parts == client.outputs
            else:
                assert client.source_consumer is None
                assert client.consumer.parts == client.inputs + client.outputs
            for reader in readers:
                assert reader.config["group_id"] is None and not reader.config["enable_auto_commit"]
                assert reader.config["isolation_level"] == "read_committed"
            for previous in (None, "saved"):
                stage = {}
                async with client.phase(stage, previous):
                    assert await client.next_record(client.inputs[0]) is readers[-1]
                    assert await client.next_record(client.outputs[1]) is readers[0]
                assert set(stage["tails"]) == set(client.inputs + client.outputs)
                assert all(r.seeks == 1 and not r.stopped for r in readers)
        assert all(r.stopped for r in readers)

    asyncio.run(asyncio.wait_for(run(), 3))


@pytest.mark.parametrize("split", [False, True])
def test_wait_counts_only_missing_partition_queue_and_resets_per_batch(monkeypatch, split):
    async def run():
        client = await seeded()
        await send(client, QUOTES[:8])
        if split:
            client.source_consumer, client.consumer = client.consumer, Reader()
        ticks = iter([10.0, 10.012])
        monkeypatch.setattr(transport, "clock", lambda: next(ticks))
        async with client.fetching("drain"):
            assert len(await client.read_batch(0, 4, QUOTES[:4])) == 4
            assert client.last_fetch_wait_ms == pytest.approx(12.0)
            assert len(await client.read_batch(4, 8, QUOTES[4:8])) == 4
            assert client.last_fetch_wait_ms == 0
            await client.verify_source()

    asyncio.run(asyncio.wait_for(run(), 3))


def test_full_output_pump_does_not_block_input_and_cannot_silently_drop_suffix():
    async def run():
        client = Partitioned(SEED, 5)
        client.consumer, client.source_consumer = Reader(), Reader()
        out, part = client.outputs[1], client.inputs[0]
        client.consumer.batches.put_nowait({out: list(range(128))})
        client.consumer.batches.put_nowait({out: list(range(128, 256))})
        with pytest.raises(ExceptionGroup) as exc:
            async with client.fetching("drain"):
                client.source_consumer.batches.put_nowait({part: ["quote"]})
                assert await client.next_record(part) == "quote"
                assert client.queues[out].full()
                # Empty the queue before shutdown. The pump still owns a suffix.
                for i in range(160):
                    assert client.queues[out].get_nowait() == i
        assert any("unread prefetched batch" in str(e) for e in exc.value.exceptions)

    asyncio.run(asyncio.wait_for(run(), 3))


def test_split_rejects_records_returned_by_the_wrong_reader():
    async def run():
        client = Partitioned(SEED, 5)
        client.consumer, client.source_consumer = Reader(), Reader()
        client.source_consumer.batches.put_nowait({client.outputs[0]: ["wrong"]})
        with pytest.raises(ExceptionGroup) as exc:
            async with client.fetching("drain"):
                await client.next_record(client.inputs[0])
        assert any("unexpected prefetched partition" in str(e) for e in exc.value.exceptions)

    asyncio.run(asyncio.wait_for(run(), 3))
