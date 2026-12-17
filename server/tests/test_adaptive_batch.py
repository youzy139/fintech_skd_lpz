import asyncio
from time import perf_counter

import pytest

from benchmarks.adaptive_batch import AdaptiveBatchPolicy, adaptive_group, choose_batch_size


@pytest.mark.parametrize(
    ("queued", "expected"),
    [(0, (1, "direct")), (1, (1, "direct")), (2, (2, "burst")), (5, (5, "burst")), (20, (8, "burst"))],
)
def test_idle_queue_is_direct_and_burst_is_capped(queued, expected):
    assert choose_batch_size(queued, AdaptiveBatchPolicy(8, 2)) == expected


def test_single_item_limit_never_waits_or_batches():
    policy = AdaptiveBatchPolicy(1, 100)
    assert choose_batch_size(0, policy) == (1, "direct")
    assert choose_batch_size(12, policy) == (1, "direct")


@pytest.mark.parametrize("kwargs", [
    {"max_batch_size": 0}, {"max_batch_size": 16}, {"max_batch_size": 8.0}, {"max_batch_size": True},
    {"max_wait_ms": -1}, {"max_wait_ms": True}, {"max_wait_ms": float("nan")}, {"max_wait_ms": float("inf")},
])
def test_policy_rejects_unsafe_bounds(kwargs):
    with pytest.raises(ValueError):
        AdaptiveBatchPolicy(**kwargs)


@pytest.mark.parametrize("queued", [-1, True, 1.5])
def test_queue_depth_is_strictly_integer(queued):
    with pytest.raises(ValueError):
        choose_batch_size(queued, AdaptiveBatchPolicy())


def test_missing_follower_proof_keeps_it_queued_and_head_proof_is_mandatory():
    async def exercise():
        queue = asyncio.Queue(maxsize=3)
        proof = [asyncio.Event() for _ in range(3)]
        for i in range(3):
            queue.put_nowait((i, perf_counter()))
        proof[0].set()
        proof[2].set()
        policy = AdaptiveBatchPolicy(8, 60000)
        async with asyncio.timeout(2):
            group, waited, strategy = await adaptive_group(queue, proof, 0, 3, policy)
            assert ([i for i, _ in group], waited, strategy) == ([0], 0, "direct")
            next_group = asyncio.create_task(adaptive_group(queue, proof, 1, 3, policy))
            await asyncio.sleep(0)  # Let the reader encounter the mandatory proof barrier.
            assert queue.qsize() == 2 and not next_group.done()
            proof[1].set()
            group, waited, strategy = await next_group
            assert ([i for i, _ in group], waited, strategy) == ([1, 2], 0, "burst")
            assert queue.empty()

    asyncio.run(exercise())


def test_short_queue_never_waits_and_overloaded_backlog_pays_no_extra_delay():
    async def exercise():
        queue = asyncio.Queue(maxsize=17)
        policy = AdaptiveBatchPolicy(8, 5000)
        async with asyncio.timeout(2):
            queue.put_nowait((0, perf_counter()))
            batch, waited, strategy = await adaptive_group(queue, None, 0, 19, policy)
            assert ([i for i, _ in batch], waited, strategy) == ([0], 0, "direct")
            for i in range(1, 17):
                queue.put_nowait((i, perf_counter()))
            for i in (1, 9):
                batch, waited, strategy = await adaptive_group(queue, None, i, 19, policy)
                assert [j for j, _ in batch] == list(range(i, i + 8))
                assert waited == 0 and strategy == "burst"
            # Two followers remain but no more producer work is available.
            queue.put_nowait((17, perf_counter() - 10))
            queue.put_nowait((18, perf_counter()))
            batch, waited, strategy = await adaptive_group(queue, None, 17, 20, policy)
            assert ([i for i, _ in batch], waited, strategy) == ([17, 18], 0, "burst")

    asyncio.run(exercise())


def test_burst_can_grow_during_budget_and_timeout_preserves_later_arrivals():
    async def exercise():
        queue = asyncio.Queue(maxsize=3)
        async with asyncio.timeout(2):
            for i in range(2):
                queue.put_nowait((i, perf_counter()))
            # Arrives only once the scheduler gives up the loop to wait.
            asyncio.get_running_loop().call_soon(queue.put_nowait, (2, perf_counter()))
            batch, waited, strategy = await adaptive_group(queue, None, 0, 3, AdaptiveBatchPolicy(8, 1000))
            assert [i for i, _ in batch] == [0, 1, 2]
            assert waited > 0 and strategy == "burst"
            for i in range(2):
                queue.put_nowait((i, perf_counter()))
            batch, waited, strategy = await adaptive_group(queue, None, 0, 3, AdaptiveBatchPolicy(8, 20))
            assert [i for i, _ in batch] == [0, 1]
            assert waited > 0 and strategy == "burst"
            queue.put_nowait((2, perf_counter()))
            batch, waited, strategy = await adaptive_group(queue, None, 2, 3, AdaptiveBatchPolicy())
            assert ([i for i, _ in batch], waited, strategy) == ([2], 0, "direct")

    asyncio.run(exercise())


def test_zero_budget_drains_and_terminal_group_does_not_steal_next_run():
    async def exercise():
        queue = asyncio.Queue(maxsize=4)
        for i in range(4):
            queue.put_nowait((i, perf_counter()))
        with pytest.raises(ValueError):
            await adaptive_group(queue, [], 0, 4, AdaptiveBatchPolicy())
        assert AdaptiveBatchPolicy() == AdaptiveBatchPolicy(8, 0)
        batch, waited, strategy = await adaptive_group(queue, None, 0, 2, AdaptiveBatchPolicy())
        assert ([i for i, _ in batch], waited, strategy) == ([0, 1], 0, "burst")
        batch, waited, strategy = await adaptive_group(queue, None, 0, 3, AdaptiveBatchPolicy(1, 0))
        assert ([i for i, _ in batch], waited, strategy) == ([2], 0, "direct")
        assert queue.get_nowait()[0] == 3

    asyncio.run(exercise())
