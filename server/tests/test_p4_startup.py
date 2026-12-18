from __future__ import annotations

import asyncio
from contextlib import nullcontext
from hashlib import sha256
from types import SimpleNamespace

import pytest

from benchmarks import p4_partitioned
from benchmarks.p4_gateway import Stream
from benchmarks.p4_partitioned import Partitioned
from benchmarks.p4_realtime import options
from benchmarks.p4_samples import SampleStore
from benchmarks.p4_spool import Spool
from benchmarks.preview_stream import _encode


SEED = dict(day="2020-04-16", run_id="a" * 32, partitions=list(range(7)), seq=0, kind="seed")
QUOTE = dict(day=SEED["day"], run_id=SEED["run_id"], code="A", seq=1, kind="quote")


def test_prime_is_explicit_and_never_changes_recovery():
    assert options([]).prime is False
    assert options(["--prime"]).prime is True
    with pytest.raises(SystemExit):
        options(["--prime", "--restore"])


async def seeded(client, fault=None):
    pending = {part: asyncio.Queue() for part in client.inputs}
    ready = asyncio.Queue()

    async def produce(topic, raw, key, partition):
        offset = client.targets[partition]
        record = SimpleNamespace(offset=offset, key=key, value=raw)
        if fault and partition == 5:
            setattr(record, fault, 91 if fault == "offset" else b"wrong")
        part = client.inputs[partition]
        pending[part].put_nowait(record)
        ready.put_nowait(part)
        return SimpleNamespace(partition=partition, offset=offset)

    async def getmany(**kwargs):
        part = await ready.get()
        return {part: [pending[part].get_nowait()]}

    async def getone(part):
        return await pending[part].get()

    client.producer = SimpleNamespace(send_and_wait=produce)
    client.consumer = SimpleNamespace(getone=getone, getmany=getmany)
    await client.initialize(SEED)


@pytest.mark.parametrize("mode", ["ordered", "drain"])
@pytest.mark.parametrize("disk", [False, True])
def test_seed_audit_preserves_first_quote_and_empty_partitions(mode, disk, monkeypatch):
    async def run():
        client = Partitioned(SEED, 5)
        with Spool(client.parts) if disk else nullcontext() as spool:
            if spool is not None:
                client.audit, client.positions = spool.audit, spool.positions
            await seeded(client)
            stage = {}
            times = iter([4.0, 4.025])
            monkeypatch.setattr(p4_partitioned, "clock", lambda: next(times))
            async with client.fetching(mode):
                await client.prime(stage)
                assert client.read == client.targets == dict.fromkeys(client.parts, 1)
                assert not client.positions and sum(client.counts.values()) == 0
                assert stage["seed_prime_ms"] == pytest.approx(25)
                assert stage["seed_prime_at"] == 4.025
                await client.offer(QUOTE)
                part, offset = client.positions[1]
                assert offset == 1 and client.counts[part] == 1
                assert client.hashes[part].digest() == sha256(_encode(QUOTE)).digest()
                await client.verify_source()
                assert sum(client.read.values()) == 8
                assert stage["seed_prime_offsets"] == dict.fromkeys(client.parts, 1)

    asyncio.run(asyncio.wait_for(run(), 3))


@pytest.mark.parametrize("fault", ["value", "offset", "key"])
def test_bad_seed_cannot_enable_burst(fault):
    async def run():
        client = Partitioned(SEED, 5)
        await seeded(client, fault)
        stage = {}
        with pytest.raises(ValueError, match="input audit"):
            await client.prime(stage)
        assert not stage and not client.positions and client.read[5] == 0

    asyncio.run(run())


@pytest.mark.parametrize("case", ["before", "repeated", "quote", "changed"])
def test_prime_only_accepts_a_fresh_seed_group(case):
    async def run():
        client = Partitioned(SEED, 5)
        if case != "before":
            await seeded(client)
        if case == "repeated":
            await client.prime({})
        if case == "quote":
            await client.offer(QUOTE)
        if case == "changed":
            client.audit[0][0] = (None, _encode(dict(SEED, run_id="b" * 32)))
        stage = {}
        with pytest.raises(ValueError, match="seed"):
            await client.prime(stage)
        assert not stage

    asyncio.run(asyncio.wait_for(run(), 3))


def test_cancellation_before_last_partition_does_not_publish_readiness():
    async def run():
        client = Partitioned(SEED, 5)
        await seeded(client)
        getone = client.consumer.getone
        blocked = asyncio.Event()

        async def stall(part):
            if part == client.inputs[-1]:
                blocked.set()
                await asyncio.Event().wait()
            return await getone(part)

        client.consumer.getone = stall
        stage = {}
        task = asyncio.create_task(client.prime(stage))
        await blocked.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert not stage and client.read[6] == 0

    asyncio.run(asyncio.wait_for(run(), 3))


def test_first_burst_reports_visible_and_submission_clocks_including_first_slow_sample():
    with SampleStore(4, capacity=1) as samples:
        for i, source in enumerate((180, 10, 31, 550)):
            samples[i].update(ack_ms=4, source_ms=source, preview_ms=6, queue_ms=2, model_ms=20,
                              input_to_visible_ms=source + 25, sent=5, visible=5 + (source + 25) / 1000)
        stage = dict(phase_start=2.0)
        stream = Stream(SimpleNamespace(run=SEED["run_id"]), None, None, None, None, samples, 0, 4,
                        ({}, b""), None, SimpleNamespace(stagger=False, seconds=61, burst=3))
        stream.record_startup(stage)
        assert stage["first_visible_ms"] == pytest.approx(3205)
        first = stage["first_burst"]
        assert first["rows"] == 3 and first["input_to_visible_ms"]["max"] == 205
        assert first["source_after_ack_ms"]["p50"] == 27
        assert samples[0]["input_to_visible_ms"] == 205 and samples[3]["source_ms"] == 550
