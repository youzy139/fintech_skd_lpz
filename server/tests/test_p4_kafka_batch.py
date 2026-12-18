import asyncio
from contextlib import closing
import sqlite3
from types import SimpleNamespace

import pytest

from benchmarks.p4_kafka_batch import send_batch
from benchmarks.p4_partitioned import Partitioned, workload


SEED = dict(day="2020-04-16", run_id="b" * 32, partitions=list(range(7)), kind="seed")
BASE = [dict(run_id=SEED["run_id"], day=SEED["day"], kind="quote", schema_version=1,
             code=code, value=10.0 + i) for i, code in enumerate(("A", "B", "C"))]
QUOTES = list(workload(BASE, 35))


class Broker:
    """Admit in order, let the test complete deliveries in any order."""

    def __init__(self):
        self.log = {p: [] for p in SEED["partitions"]}
        self.pending = asyncio.Queue()

    async def send_and_wait(self, topic, raw, *, key, partition):
        entries = self.log[partition]
        entry = SimpleNamespace(topic=topic, partition=partition, offset=len(entries), key=key, value=raw)
        entries.append(entry)
        return entry

    async def send(self, *args, **kwargs):
        entry = await self.send_and_wait(*args, **kwargs)
        future = asyncio.get_running_loop().create_future()
        self.pending.put_nowait((future, entry))
        return future


async def initialized():
    client = Partitioned(SEED, 5)
    client.producer = Broker()
    await client.initialize(SEED)
    return client


def snapshot(client):
    return (dict(client.targets), dict(client.counts), dict(client.tails), dict(client.positions),
            {p: list(items) for p, items in client.audit.items()}, [h.digest() for h in client.hashes])


async def submit(client, quotes):
    task = asyncio.create_task(send_batch(client, quotes))
    async with asyncio.timeout(3):
        pending = [await client.producer.pending.get() for _ in quotes]
    return task, pending


def test_reverse_ack_order_and_restore_match_serial_bytes_offsets_and_seals():
    async def exercise():
        client, serial = await initialized(), await initialized()
        for group in (QUOTES[:2], QUOTES[2:34], QUOTES[34:]):
            before = snapshot(client)
            task, pending = await submit(client, group)
            for future, ack in reversed(pending[1:]):
                future.set_result(ack)
            with pytest.raises(RuntimeError, match="in progress"):
                await send_batch(client, group)
            assert not task.done() and snapshot(client) == before
            pending[0][0].set_result(pending[0][1])
            await task
            for quote in group:
                await serial.offer(quote)
            assert snapshot(client) == snapshot(serial)
            if len(client.positions) == 2:
                # A duplicate before the Savepoint takes a physical offset only.
                for lane in (client, serial):
                    await lane.send(QUOTES[0], lane.positions[1][0])
        for lane in (client, serial):
            await lane.seal({}, None)
        assert snapshot(client) == snapshot(serial)
        assert client.producer.log == serial.producer.log
        assert sum(client.counts.values()) == 35 and 0 in client.counts.values()
        assert client.positions[4][1] > client.positions[1][1] + 1

    asyncio.run(exercise())


def test_positions_and_partition_logs_can_live_on_disk(tmp_path):
    with closing(sqlite3.connect(tmp_path / "offsets.sqlite")) as db:
        db.executescript("""
            CREATE TABLE positions(seq INTEGER PRIMARY KEY, partition INTEGER, offset INTEGER);
            CREATE TABLE audit(partition INTEGER, key BLOB, raw BLOB);
        """)

        class Positions:
            def __len__(self):
                return db.execute("SELECT count(*) FROM positions").fetchone()[0]

            def __setitem__(self, seq, pair):
                db.execute("INSERT INTO positions VALUES(?,?,?)", (seq, *pair))

        class Audit:
            def __init__(self, p):
                self.p = p

            def append(self, pair):
                db.execute("INSERT INTO audit VALUES(?,?,?)", (self.p, *pair))

        async def exercise():
            client = Partitioned(SEED, 5)
            client.producer = Broker()
            client.positions = Positions()
            client.audit = {p: Audit(p) for p in client.parts}
            await client.initialize(SEED)
            serial = await initialized()
            for quotes in (QUOTES[:8], QUOTES[8:16]):
                task, pending = await submit(client, quotes)
                for receipt, ack in pending:
                    receipt.set_result(ack)
                await task
                for quote in quotes:
                    await serial.offer(quote)
            assert db.execute("SELECT * FROM positions ORDER BY seq").fetchall() == [
                (seq, *pair) for seq, pair in serial.positions.items()]
            for p, expected in serial.audit.items():
                assert db.execute("SELECT key,raw FROM audit WHERE partition=? ORDER BY rowid", (p,)).fetchall() == expected

        asyncio.run(exercise())


@pytest.mark.parametrize("fault", ["topic", "partition", "offset", "none", "delivery", "cancelled", "caller"])
def test_failed_or_interrupted_delivery_never_publishes_or_retries(fault):
    async def exercise():
        client = await initialized()
        before = snapshot(client)
        task, pending = await submit(client, QUOTES[:8])
        last, ack = pending[-1]
        error = ValueError
        if fault == "caller":
            task.cancel()
            error = asyncio.CancelledError
        elif fault == "cancelled":
            last.cancel()
            error = RuntimeError
        elif fault == "delivery":
            last.set_exception(OSError("not confirmed"))
            error = OSError
        else:
            for future, item in pending[:-1]:
                future.set_result(item)
            if fault != "none":
                setattr(ack, fault, "wrong" if fault == "topic" else 99)
            last.set_result(None if fault == "none" else ack)
        async with asyncio.timeout(3):
            with pytest.raises(error):
                await task
        assert all(future.done() for future, _ in pending)
        assert snapshot(client) == before
        with pytest.raises(RuntimeError, match="failed"):
            await send_batch(client, QUOTES[:1])
        assert client.producer.pending.empty()

    asyncio.run(exercise())


@pytest.mark.parametrize("fault", ["enqueue", "enqueue_timeout", "ack_timeout", "cancel"])
def test_partial_admission_cleanup_and_whole_batch_deadline(fault):
    async def exercise():
        client = await initialized()
        before = snapshot(client)
        send = client.producer.send
        entered = asyncio.Event()

        async def interrupt(*args, **kwargs):
            if client.producer.pending.empty():
                return await send(*args, **kwargs)
            entered.set()
            if fault == "enqueue":
                raise OSError("queue unavailable")
            if fault == "ack_timeout":
                return await send(*args, **kwargs)
            await asyncio.Event().wait()

        client.producer.send = interrupt
        async with asyncio.timeout(3):
            task = asyncio.create_task(send_batch(client, QUOTES[:2], timeout_s=.03 if "timeout" in fault else 1))
            await entered.wait()
            first, _ = client.producer.pending.get_nowait()
            if fault == "cancel":
                task.cancel()
            error = {"cancel": asyncio.CancelledError, "enqueue": OSError}.get(fault, TimeoutError)
            with pytest.raises(error):
                await task
        assert first.cancelled()
        assert snapshot(client) == before
        with pytest.raises(RuntimeError, match="failed"):
            await send_batch(client, QUOTES[:2])

    asyncio.run(exercise())


@pytest.mark.parametrize("bad", [[], QUOTES[:33], QUOTES[1:2], [QUOTES[0], QUOTES[0]],
                               [dict(QUOTES[0], seq=True)], [dict(QUOTES[0], run_id="other")],
                               [dict(QUOTES[0], day="2020-04-15")], [dict(QUOTES[0], kind="seal")],
                               [QUOTES[0], dict(QUOTES[1], value=float("nan"))]])
def test_reject_whole_invalid_batch_before_admission(bad):
    async def exercise():
        client = await initialized()
        with pytest.raises(ValueError):
            await send_batch(client, bad)
        assert client.producer.pending.empty()

    asyncio.run(exercise())
