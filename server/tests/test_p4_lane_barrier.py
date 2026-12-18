from __future__ import annotations

import asyncio
from copy import copy
import multiprocessing as mp
import os
from time import monotonic

import pytest

from benchmarks.p4_lane_barrier import make_barriers


CTX = mp.get_context("spawn")


def _rounds(barriers, lane, count, rounds, announced):
    async def run():
        async with asyncio.timeout(15):
            for phase, barrier in enumerate(barriers):
                barrier.bind(lane)
                for turn in range(rounds):
                    if turn % count == lane:
                        await asyncio.sleep(0)
                    start = (phase * rounds + turn) * count
                    announced[start + lane] = 1
                    result = await barrier.wait()
                    assert result == lane and all(announced[start:start + count])
                    if turn == rounds // 2:
                        # Each phase has its own one-shot clock, independent
                        # of arrival order and ordinary waits before and after.
                        origin = phase * 1000.0
                        local = origin + ((lane + phase) % count) / 8
                        assert await barrier.start_time(local) == origin + (count - 1) / 8

    asyncio.run(run())


def _join(processes, timeout=25):
    deadline = monotonic() + timeout
    try:
        for child in processes:
            child.join(max(0, deadline - monotonic()))
        return [child.exitcode for child in processes]
    finally:
        for child in processes:
            if child.is_alive():
                child.kill()
                child.join(5)
            child.close()


def test_spawned_lanes_reuse_both_phases_even_if_a_peer_is_already_next():
    count, rounds = 3, 18
    barriers = make_barriers(CTX, count)
    announced = CTX.RawArray("B", 2 * rounds * count)
    children = [CTX.Process(target=_rounds, args=(barriers, lane, count, rounds, announced))
                for lane in range(count)]
    for child in children:
        child.start()
    assert _join(children) == [0] * count
    assert all(announced) and not any(b.aborted for b in barriers)


def _depart(barriers, crash, waiting):
    barriers[0].bind(1)

    async def run():
        await barriers[0].wait()
        while not waiting.value:
            await asyncio.sleep(0.001)

    asyncio.run(asyncio.wait_for(run(), 10))
    if crash:
        os._exit(45)
    barriers[0].abort()


@pytest.mark.parametrize("crash", [True, False])
def test_parent_or_child_can_abort_a_blocked_wait_after_peer_failure(crash):
    barriers = make_barriers(CTX, 2)
    started = CTX.RawValue("B", 0)
    child = CTX.Process(target=_depart, args=(barriers, crash, started))
    child.start()

    async def run():
        initial, restored = (b.bind(0) for b in barriers)
        async with asyncio.timeout(15):
            await initial.wait()
            waiting = asyncio.create_task(restored.wait())
            await asyncio.sleep(0)
            started.value = 1
            while child.exitcode is None:
                await asyncio.sleep(0.001)
            if crash:
                assert not waiting.done()
                initial.abort()
            with pytest.raises(asyncio.BrokenBarrierError):
                await waiting
            assert initial.aborted and restored.aborted

    try:
        asyncio.run(run())
    finally:
        assert _join([child]) == [45 if crash else 0]


def test_cancellation_wakes_peers_and_leaves_both_phases_broken():
    async def run():
        first, second = make_barriers(CTX, 3)
        a, b = copy(first).bind(0), copy(first).bind(1)
        tasks = [asyncio.create_task(x.wait()) for x in (a, b)]
        await asyncio.sleep(0)
        assert not any(task.done() for task in tasks)
        tasks[0].cancel()
        with pytest.raises(asyncio.CancelledError):
            await tasks[0]
        with pytest.raises(asyncio.BrokenBarrierError):
            await tasks[1]
        second.abort()
        for barrier in (first, second):
            assert barrier.aborted
            with pytest.raises(asyncio.BrokenBarrierError):
                await barrier.bind(2).wait()

    asyncio.run(asyncio.wait_for(run(), 3))


def test_single_lane_binding_and_no_overlapping_waiters():
    async def run():
        for invalid in (True, 0, -1, 1.5):
            with pytest.raises(ValueError):
                make_barriers(CTX, invalid)
        first, _ = make_barriers(CTX, 1)
        with pytest.raises(RuntimeError, match="bind"):
            await first.wait()
        for invalid in (True, -1, 1):
            with pytest.raises(ValueError):
                first.bind(invalid)
        first.bind(0)
        with pytest.raises(RuntimeError, match="already"):
            first.bind(0)
        for _ in range(300):
            assert await first.wait() == 0
        first, _ = make_barriers(CTX, 2)
        task = asyncio.create_task(first.bind(0).wait())
        await asyncio.sleep(0)
        with pytest.raises(RuntimeError, match="concurrent"):
            await first.wait()
        with pytest.raises(asyncio.BrokenBarrierError):
            await task

    asyncio.run(asyncio.wait_for(run(), 3))


@pytest.mark.parametrize("invalid", [-1, True, "1", None, float("inf"), float("nan")])
def test_bad_phase_time_aborts_waiting_peers_and_restore(invalid):
    async def run():
        first, second = make_barriers(CTX, 2)
        a, b = copy(first).bind(0), copy(first).bind(1)
        waiting = asyncio.create_task(a.start_time(1.0))
        await asyncio.sleep(0)
        with pytest.raises(ValueError, match="invalid"):
            await b.start_time(invalid)
        with pytest.raises(asyncio.BrokenBarrierError):
            await waiting
        with pytest.raises(asyncio.BrokenBarrierError):
            await second.bind(0).start_time(2.0)

    asyncio.run(asyncio.wait_for(run(), 3))


def test_phase_time_is_bound_once_and_cannot_be_reentered():
    async def run():
        first, second = make_barriers(CTX, 1)
        with pytest.raises(RuntimeError, match="bind"):
            await first.start_time(1.0)
        assert await first.bind(0).start_time(0.0) == 0.0
        assert await first.wait() == 0
        assert await second.bind(0).start_time(1.25) == 1.25
        with pytest.raises(RuntimeError, match="already"):
            await first.start_time(2.0)
        assert second.aborted

        first, second = make_barriers(CTX, 2)
        waiting = asyncio.create_task(first.bind(0).start_time(1.0))
        await asyncio.sleep(0)
        with pytest.raises(RuntimeError, match="concurrent"):
            await first.start_time(2.0)
        with pytest.raises(asyncio.BrokenBarrierError):
            await waiting
        assert second.aborted

    asyncio.run(asyncio.wait_for(run(), 3))


def test_a_missing_phase_timestamp_cannot_silently_shift_the_origin():
    async def run():
        first, second = make_barriers(CTX, 2)
        a, b = copy(first).bind(0), copy(first).bind(1)
        started = asyncio.create_task(a.start_time(1.0))
        await asyncio.sleep(0)
        assert await b.wait() == 1
        with pytest.raises(RuntimeError, match="missing"):
            await started
        assert second.aborted

    asyncio.run(asyncio.wait_for(run(), 3))
