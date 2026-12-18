import asyncio

import pytest

from benchmarks.p4_merge import merged
from benchmarks.p4_samples import SampleStore
from test_preview_result_service import quote, service


def batch(first, size=1):
    return first, [quote(i + 1) for i in range(first, first + size)], float(first)


def queued(*items):
    queue = asyncio.Queue(4)
    for item in items:
        queue.put_nowait(item)
    return queue


@pytest.mark.parametrize("limit,wait", [
    (7, 0), (65, 0), (8.0, 0), (True, 0), (8, True), (8, -1), (8, float("inf")), (8, float("nan")),
])
def test_bad_limits_rejected_before_dequeue(limit, wait):
    queue = queued(None)
    with pytest.raises(ValueError):
        asyncio.run(anext(merged(queue, limit, wait)))
    assert queue.qsize() == 1


@pytest.mark.parametrize("bad", [
    (), batch(0), batch(2), batch(1, 0), batch(1, 9), (True, [{}], 0), (1, [{}], float("nan")),
])
def test_malformed_or_discontinuous_batch_aborts_the_open_group(bad):
    queue = queued(batch(0), bad, None)
    with pytest.raises(ValueError):
        asyncio.run(anext(merged(queue, 16, 0)))
    assert queue.get_nowait() is None


def test_zero_wait_drains_only_available_batches_then_stops_at_sentinel():
    async def exercise():
        a, b, c = batch(12), batch(13, 2), batch(15)
        queue = queued(a, b)
        groups = merged(queue, 16, 0, samples=[])  # Zero wait never reads timestamps.
        asyncio.get_running_loop().call_soon(queue.put_nowait, c)
        first = await anext(groups)
        assert len(first) == 2 and first[0] is a and first[1] is b
        assert await anext(groups) == [c]
        queue.put_nowait(None)
        queue.put_nowait(batch(0))
        assert await anext(groups, None) is None
        assert queue.qsize() == 1
        assert [g async for g in merged(queued(None), 8, 0)] == []

    asyncio.run(asyncio.wait_for(exercise(), 2))


def test_overflow_preserves_whole_batches_and_flushes_tail_without_waiting():
    async def exercise():
        a, b, c = batch(0, 7), batch(7, 2), batch(9, 7)
        groups = merged(queued(a, b, c, None), 9, 60_000)
        assert [g async for g in groups] == [[a, b], [c]]
        groups = merged(queued(a, b, c, None), 8, 60_000)
        assert [g async for g in groups] == [[a], [b], [c]]

    asyncio.run(asyncio.wait_for(exercise(), 2))


def test_budget_starts_at_dequeue_even_for_lookahead_and_never_resets(monkeypatch):
    async def exercise():
        loop = asyncio.get_running_loop()
        deadlines = []
        timeout_at = asyncio.timeout_at
        a, b, c = batch(0, 7), batch(7, 2), batch(9, 1)
        queue = queued(a, b)
        groups = merged(queue, 8, 60_000)
        assert await anext(groups) == [a]
        latest = loop.time() + 60
        arrivals = iter([c, None])

        def observe(deadline):
            deadlines.append(deadline)
            loop.call_soon(queue.put_nowait, next(arrivals))
            return timeout_at(deadline)

        monkeypatch.setattr(asyncio, "timeout_at", observe)
        assert [g async for g in groups] == [[b, c]]
        assert len(deadlines) == 2 and deadlines[0] == deadlines[1] <= latest

    asyncio.run(asyncio.wait_for(exercise(), 2))


def test_queued_time_consumes_budget_without_splitting_ready_batches(monkeypatch):
    async def exercise():
        a, b, c = batch(0), batch(1), batch(2)
        queue = queued(a, b)
        with SampleStore(3, capacity=1) as samples:
            samples[0]["checked"] = 99.990
            samples[1]["checked"] = 100.0  # Evict the first timestamp.
            samples[2]["checked"] = 100.0
            groups = merged(queue, 16, 5, samples)
            asyncio.get_running_loop().call_soon(queue.put_nowait, c)
            assert await anext(groups) == [a, b]
            await groups.aclose()

    monkeypatch.setattr("benchmarks.p4_merge.perf_counter", lambda: 100.0)
    asyncio.run(asyncio.wait_for(exercise(), 2))


def test_lookahead_uses_remaining_verification_budget_without_reset(monkeypatch):
    async def exercise():
        loop = asyncio.get_running_loop()
        now = 100.0
        monkeypatch.setattr("benchmarks.p4_merge.perf_counter", lambda: now)
        a, b, c = batch(0, 7), batch(7, 2), batch(9)
        samples = [{"checked": 95.0}] * 9 + [{"checked": 110.0}]
        queue = queued(a, b)
        groups = merged(queue, 8, 60_000, samples)
        assert await anext(groups) == [a]
        now += 10  # Time spent committing the previous group.
        deadlines = []
        arrivals = iter([c, None])
        timeout_at = asyncio.timeout_at

        def observe(deadline):
            deadlines.append(deadline)
            loop.call_soon(queue.put_nowait, next(arrivals))
            return timeout_at(deadline)

        monkeypatch.setattr(asyncio, "timeout_at", observe)
        start = loop.time()
        assert [g async for g in groups] == [[b, c]]
        assert len(deadlines) == 2 and deadlines[0] == deadlines[1]
        assert start + 45 <= deadlines[0] <= loop.time() + 45

    asyncio.run(asyncio.wait_for(exercise(), 2))


@pytest.mark.parametrize("checked", [True, float("inf"), float("nan"), 101])
def test_invalid_verification_time_aborts_before_commit(monkeypatch, checked):
    monkeypatch.setattr("benchmarks.p4_merge.perf_counter", lambda: 100.0)
    with pytest.raises(ValueError, match="verification time"):
        asyncio.run(anext(merged(queued(batch(0), None), 16, 5, [{"checked": checked}])))


def test_timeout_flushes_single_and_preserves_next_arrival():
    async def exercise():
        queue = queued(batch(0))
        groups = merged(queue, 64, 5)
        assert await anext(groups) == [batch(0)]
        queue.put_nowait(batch(1))
        queue.put_nowait(None)
        assert [g async for g in groups] == [[batch(1)]]

    asyncio.run(asyncio.wait_for(exercise(), 2))


def test_full_group_stops_draining_while_writer_is_busy():
    async def exercise():
        queue = queued(*(batch(i, 8) for i in range(0, 32, 8)))
        filled = asyncio.Event()

        async def produce():
            for i in range(32, 96, 8):
                await queue.put(batch(i, 8))
            filled.set()
            await queue.put(None)

        producer = asyncio.create_task(produce())
        groups = merged(queue, 64, 60_000)
        assert await anext(groups) == [batch(i, 8) for i in range(0, 64, 8)]
        await filled.wait()
        assert queue.full() and not producer.done()
        assert [g async for g in groups] == [[batch(i, 8) for i in range(64, 96, 8)]]
        await producer

    asyncio.run(asyncio.wait_for(exercise(), 2))


def test_cancel_during_collection_does_not_yield_or_leave_a_reader():
    async def exercise():
        queue = asyncio.Queue(1)
        queue.put_nowait(batch(0))
        groups = merged(queue, 8, 60_000)
        reader = asyncio.create_task(anext(groups))
        asyncio.get_running_loop().call_soon(reader.cancel)
        with pytest.raises(asyncio.CancelledError):
            await reader
        assert queue.empty()
        queue.put_nowait(batch(1))
        assert await anext(groups, None) is None and queue.qsize() == 1

    asyncio.run(asyncio.wait_for(exercise(), 2))


def test_journal_failure_rolls_back_both_batches_and_retry_is_idempotent(tmp_path):
    async def collect():
        groups = merged(queued(batch(0, 8), batch(8), None), 16, 0)
        [group] = [g async for g in groups]
        return [row for _, facts, _ in group for row in facts]

    rows = asyncio.run(collect())
    journal, result = service(tmp_path)
    try:
        lease = result.acquire("writer", now_ms=100)

        def commit(items):
            return result.append_preview("writer", lease.epoch, items, now_ms=101)

        assert journal._db.execute("PRAGMA synchronous").fetchone() == (2,)
        with pytest.raises(ValueError, match="offset"):
            commit([*rows[:-1], dict(rows[-1], input_offset=1)])
        assert journal.read() == [] and result.read().items == []
        assert commit(rows) == 9 and commit(rows) == 0
        assert journal.read() == rows and result.read_final().items == []
    finally:
        result.close()
        journal.close()
