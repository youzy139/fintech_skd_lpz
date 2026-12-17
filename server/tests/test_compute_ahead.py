from __future__ import annotations

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from aiokafka import TopicPartition

from server.benchmarks import compute_ahead


FIRST = b'{"day":1}'
SECOND = b'{"day":2}'


def messages(*rows):
    return [(SimpleNamespace(value=raw, offset=i), float(i)) for i, raw in enumerate(rows)]


async def read_after(signal, captured):
    await signal.wait()
    return captured


@pytest.fixture
def lane(monkeypatch):
    def calculate(engine, shadow, raw, expected):
        engine.history.append(raw)
        shadow.history.append(raw)
        if raw != expected:
            raise ValueError("wrong day")
        return SimpleNamespace(event_time=str(len(engine.history)), alerts=()), {"source": "flink"}

    monkeypatch.setattr(compute_ahead, "calculate", calculate)
    return SimpleNamespace(candidate="candidate", run="run", report={"days": 1},
                           events=[b"prefix", FIRST, SECOND],
                           engine=SimpleNamespace(history=[b"prefix"]), shadow=SimpleNamespace(history=[b"prefix"]))


def candidate(*rows):
    return SimpleNamespace(getone=AsyncMock(side_effect=[message for message, _ in messages(*rows)]))


def assert_untouched(lane, original):
    engine, shadow = original
    assert lane.engine is engine and lane.shadow is shadow
    assert engine.history == shadow.history == [b"prefix"]


def test_prepare_is_isolated_and_promotes_the_exact_capture_once(lane):
    async def run():
        original = lane.engine, lane.shadow
        consumer = candidate(FIRST, SECOND)
        captured = messages(FIRST, SECOND)
        ready = asyncio.Event()
        committed = asyncio.create_task(read_after(ready, captured))
        prepared = await asyncio.wait_for(compute_ahead.prepare(lane, consumer, 3, committed), timeout=2)
        assert not committed.done()
        assert_untouched(lane, original)
        assert [call.args for call in consumer.getone.await_args_list] == [(TopicPartition(lane.candidate, 0),)] * 2
        ready.set()
        assert await committed is captured
        assert prepared.promote(lane, captured) is True
        assert lane.engine is not original[0] and lane.shadow is not original[1]
        assert original[0].history == original[1].history == [b"prefix"]
        assert lane.engine.history == lane.shadow.history == [b"prefix", FIRST, SECOND]
        assert prepared.promote(lane, captured) is False
        assert lane.engine.history == lane.shadow.history == [b"prefix", FIRST, SECOND]

    asyncio.run(run())


@pytest.mark.parametrize("case", ["pending", "cancelled", "failed", "substituted", "cursor", "engine", "shadow", "run"])
def test_unconfirmed_or_stale_capture_never_promotes(lane, case):
    async def run():
        captured = messages(FIRST, SECOND)
        ready = asyncio.Event()

        async def read():
            await ready.wait()
            if case == "failed":
                raise RuntimeError("transactional read failed")
            return captured

        committed = asyncio.create_task(read())
        prepared = await asyncio.wait_for(compute_ahead.prepare(lane, candidate(FIRST, SECOND), 3, committed), timeout=2)
        if case == "cancelled":
            committed.cancel()
        if case != "pending":
            ready.set()
            await asyncio.gather(committed, return_exceptions=True)
        if case == "cursor":
            lane.report["days"] += 1
        elif case == "run":
            lane.run = "another-run"
        elif case in ("engine", "shadow"):
            setattr(lane, case, SimpleNamespace(history=[b"prefix"]))
        original = lane.engine, lane.shadow
        assert prepared.promote(lane, list(captured) if case == "substituted" else captured) is False
        assert_untouched(lane, original)
        if case == "pending":
            assert not committed.done()
            ready.set()
            await committed

    asyncio.run(run())


def test_unavailable_candidate_topic_leaves_official_reader_alive(lane):
    async def run():
        original = lane.engine, lane.shadow
        ready = asyncio.Event()
        committed = asyncio.create_task(read_after(ready, messages(FIRST, SECOND)))
        consumer = SimpleNamespace(getone=AsyncMock(side_effect=TimeoutError("candidate unavailable")))
        prepared = await asyncio.wait_for(compute_ahead.prepare(lane, consumer, 3, committed), timeout=2)
        assert not committed.done()
        ready.set()
        assert prepared.promote(lane, await committed) is False
        assert_untouched(lane, original)

    asyncio.run(run())


@pytest.mark.parametrize("rows", [(FIRST,), (FIRST, SECOND, SECOND), (SECOND, FIRST), (FIRST, b'{"day": 2}')])
def test_transactional_capture_must_match_in_length_order_and_raw_bytes(lane, rows):
    async def run():
        original = lane.engine, lane.shadow
        ready = asyncio.Event()
        committed = asyncio.create_task(read_after(ready, messages(*rows)))
        prepared = await asyncio.wait_for(compute_ahead.prepare(lane, candidate(FIRST, SECOND), 3, committed), timeout=2)
        ready.set()
        assert prepared.promote(lane, await committed) is False
        assert_untouched(lane, original)

    asyncio.run(run())


@pytest.mark.parametrize("bad_row", [FIRST, b'{"day":99}'])
def test_bad_candidate_after_one_good_row_cannot_publish_partial_state(lane, bad_row):
    async def run():
        original = lane.engine, lane.shadow
        ready = asyncio.Event()
        committed = asyncio.create_task(read_after(ready, messages(FIRST, SECOND)))
        prepared = await asyncio.wait_for(compute_ahead.prepare(lane, candidate(FIRST, bad_row), 3, committed), timeout=2)
        assert not committed.done()
        ready.set()
        assert prepared.promote(lane, await committed) is False
        assert_untouched(lane, original)

    asyncio.run(run())


@pytest.mark.parametrize("cancel_prepare", [False, True])
def test_slow_candidate_cannot_hold_up_or_cancel_the_committed_reader(lane, cancel_prepare):
    async def run():
        original = lane.engine, lane.shadow
        waiting = asyncio.Event()
        released = asyncio.Event()
        ready = asyncio.Event()

        async def getone(partition):
            waiting.set()
            try:
                await asyncio.Event().wait()
            finally:
                released.set()

        consumer = SimpleNamespace(getone=getone)
        committed = asyncio.create_task(read_after(ready, messages(FIRST, SECOND)))
        pending = asyncio.create_task(compute_ahead.prepare(lane, consumer, 3, committed))
        await asyncio.wait_for(waiting.wait(), timeout=2)
        if cancel_prepare:
            pending.cancel()
            with pytest.raises(asyncio.CancelledError):
                await pending
            assert not committed.done()
        ready.set()
        captured = await asyncio.wait_for(committed, timeout=2)
        if not cancel_prepare:
            prepared = await asyncio.wait_for(pending, timeout=2)
            assert prepared.promote(lane, captured) is False
        await asyncio.wait_for(released.wait(), timeout=2)
        assert_untouched(lane, original)

    asyncio.run(run())
