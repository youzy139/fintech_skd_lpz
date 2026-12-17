import asyncio
from contextlib import closing
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from server.benchmarks import authority_worker as worker
from server.benchmarks.authority_store import Authority, LeaseLost


@pytest.mark.parametrize("lose_lease", [False, True])
def test_compact_heartbeat_during_restore_full_queue_and_drain(tmp_path, monkeypatch, lose_lease):
    days = [f"2020-04-{i:02d}" for i in range(12, 18)]
    plans = {"run": days}
    (tmp_path / "contract.txt").write_text("contract", encoding="ascii")
    monkeypatch.setattr(worker, "load_runs", lambda *args, **kwargs: plans)
    monkeypatch.setattr(worker, "Path", lambda _: SimpleNamespace(read_text=lambda **kwargs: "{}"))
    now = 100
    monkeypatch.setattr(Authority, "_now", lambda self: now)
    ticks = asyncio.Queue()

    async def sleep(delay):
        nonlocal now
        if delay != 1:
            await asyncio.sleep(delay)
            return
        elapsed, resumed = await ticks.get()
        now += elapsed
        resumed.set()

    # Only advance the lease clock when the real heartbeat has yielded.
    monkeypatch.setattr(worker, "asyncio", SimpleNamespace(**(vars(asyncio) | {"sleep": sleep})))

    async def stall():
        for _ in range(6):
            resumed = asyncio.Event()
            ticks.put_nowait((1000, resumed))
            await resumed.wait()

    backlog, draining = asyncio.Event(), asyncio.Event()
    published = []

    class TestWriter(worker.Writer):
        def __init__(self, run, days, contract, engine, store, owner, epoch):
            self.run, self.days, self.store = run, days, store
            self.fence = run, owner, epoch
            self.source, self.candidate = "source", "candidate"
            self.history = {}

        async def restore(self, consumer, *, cooperative):
            assert cooperative
            await stall()

        async def accept(self, index, consumer, producer, crash, emit, publisher):
            day = self.days[index]
            self.history[day] = self.store.commit(*self.fence, day, index, b"candidate",
                                                  {"business_digest": day}, {}, renew_ms=5000)
            if index == 5:
                assert publisher.queue.full()
                backlog.set()
            await publisher.enqueue(self)
            if index == 5:
                draining.set()

    async def send(topic, payload, **kwargs):
        if not published:
            await backlog.wait()
            await stall()
        if len(published) == 5:
            await draining.wait()
            if lose_lease:
                ticks.put_nowait((5000, asyncio.Event()))
                await asyncio.Event().wait()
            await stall()
        published.append(payload)

    consumer = SimpleNamespace(start=AsyncMock(), stop=AsyncMock(), assign=lambda parts: None,
                               seek=lambda part, pos: None, getmany=AsyncMock(return_value={"candidate": range(6)}),
                               beginning_offsets=AsyncMock(return_value={"source": 0, "candidate": 0}),
                               end_offsets=AsyncMock(return_value={"source": 6, "candidate": 6}))
    producer = SimpleNamespace(start=AsyncMock(), stop=AsyncMock(), send_and_wait=send)
    monkeypatch.setattr(worker, "Writer", TestWriter)
    monkeypatch.setattr(worker, "AIOKafkaConsumer", lambda **kwargs: consumer)
    monkeypatch.setattr(worker, "AIOKafkaProducer", lambda **kwargs: producer)

    async def run():
        async with asyncio.timeout(3):
            await worker.run_service(tmp_path, None, None, lambda record: None,
                                     private=("contract", {"run": None}), compact=True)

    if lose_lease:
        with pytest.raises(ExceptionGroup) as error:
            asyncio.run(run())
        assert error.value.subgroup(LeaseLost)
    else:
        asyncio.run(run())
    consumer.stop.assert_awaited_once()
    producer.stop.assert_awaited_once()
    assert len(published) == (5 if lose_lease else 6)
    with closing(Authority(tmp_path / "authority.sqlite", plans, "contract")) as db:
        assert len(db.history("run")) == 6
        now += 5000
        epoch = db.acquire("run", "replacement")
        assert len(db.pending("run", "replacement", epoch)) == int(lose_lease)
