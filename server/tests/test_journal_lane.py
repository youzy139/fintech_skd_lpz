from __future__ import annotations

import asyncio
from threading import Event, current_thread
from time import perf_counter

import pytest

from benchmarks.journal_lane import JournalLane
from benchmarks.preview_journal import Journal
from test_preview_journal import CONTRACT, RUN, quote


@pytest.mark.parametrize("enabled", [True, False])
def test_timed_identity_exception_recovery_and_shutdown(enabled):
    async def exercise():
        lane = JournalLane(enabled)
        with pytest.raises(RuntimeError, match="open"):
            await lane.call(current_thread)
        async with lane:
            before = perf_counter()
            worker, begin, end = await lane.timed(current_thread)
            assert before <= begin <= end <= perf_counter()
            assert (worker is not current_thread()) == enabled
            assert await lane.call(current_thread) is worker
            token = object()
            assert await lane.call(lambda *args, **kw: (args, kw), 3, fn=token) == ((3,), {"fn": token})
            with pytest.raises(ZeroDivisionError):
                await lane.call(lambda: 1 / 0)
            assert await lane.call(lambda: token) is token
            with pytest.raises(RuntimeError, match="reused"):
                async with lane:
                    pass
        if enabled:
            assert not worker.is_alive()
        with pytest.raises(RuntimeError, match="open"):
            await lane.timed(current_thread)

    asyncio.run(exercise())


def test_bounded_admission_fifo_and_cancelled_waiter_is_never_submitted():
    async def exercise():
        loop = asyncio.get_running_loop()
        started, release = asyncio.Event(), Event()
        order = []

        def hold():
            loop.call_soon_threadsafe(started.set)
            assert release.wait(5)
            order.append(0)

        async with asyncio.timeout(8), JournalLane(True) as lane:
            first = asyncio.create_task(lane.call(hold))
            try:
                await started.wait()
                queue = [asyncio.create_task(lane.call(order.append, i)) for i in range(1, lane.capacity)]
                await asyncio.sleep(0)  # Let each task reach the admission gate.
                with pytest.raises(asyncio.QueueFull):
                    await lane.call(order.append, -1)
                queue[0].cancel()
                with pytest.raises(asyncio.CancelledError):
                    await queue[0]
                assert not order
                queue.append(asyncio.create_task(lane.call(order.append, lane.capacity)))
            finally:
                release.set()
            await asyncio.gather(first, *queue[1:])
            assert order == [0, *range(2, lane.capacity + 1)]

    asyncio.run(exercise())


def test_inflight_cancellation_finishes_durable_commit_before_caller_cleanup(tmp_path):
    async def exercise():
        loop = asyncio.get_running_loop()
        started, release = asyncio.Event(), Event()
        path = tmp_path / "test.sqlite"
        journal = Journal(path, RUN, CONTRACT, create=True)
        order = []

        def commit():
            loop.call_soon_threadsafe(started.set)
            assert release.wait(5)
            journal.commit([quote(1)])
            order.append("committed")

        async with asyncio.timeout(8), JournalLane(True) as lane:
            async def write_then_close():
                try:
                    await lane.timed(commit)
                finally:
                    journal.close()
                    order.append("closed")

            task = asyncio.create_task(write_then_close())
            try:
                await started.wait()
                for _ in range(2):
                    task.cancel()
                    await asyncio.sleep(0)
                    assert not task.done() and not order
            finally:
                release.set()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert order == ["committed", "closed"]
            assert await lane.call(lambda: True)
        reopened = Journal(path, RUN, CONTRACT, create=False)
        try:
            assert reopened.read() == [quote(1)]
        finally:
            reopened.close()

    asyncio.run(exercise())


def test_cancelled_exit_waits_for_active_call_and_rejects_queued_work():
    async def exercise():
        loop = asyncio.get_running_loop()
        started, release = asyncio.Event(), Event()
        tasks = []

        def hold():
            loop.call_soon_threadsafe(started.set)
            assert release.wait(5)
            return current_thread()

        async def owner():
            async with JournalLane(True) as lane:
                tasks.append(asyncio.create_task(lane.call(hold)))
                tasks.append(asyncio.create_task(lane.call(pytest.fail, "late invocation")))
                await started.wait()

        async with asyncio.timeout(8):
            task = asyncio.create_task(owner())
            try:
                await started.wait()
                await asyncio.sleep(0)
                task.cancel()
                await asyncio.sleep(0)
                assert not task.done()
            finally:
                release.set()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert not (await tasks[0]).is_alive()
            with pytest.raises(RuntimeError, match="closing"):
                await tasks[1]

    asyncio.run(exercise())


@pytest.mark.parametrize("enabled", [False, True])
def test_close_runs_once_on_same_thread_even_on_body_failure(enabled):
    async def exercise():
        closed = []
        with pytest.raises(ValueError, match="body"):
            async with JournalLane(enabled, on_close=lambda: closed.append(current_thread())) as lane:
                worker = await lane.read(current_thread)
                assert await lane.read(dict, fn=3) == {"fn": 3}
                raise ValueError("body")
        assert closed == [worker]
        if enabled:
            assert not worker.is_alive()

    asyncio.run(exercise())


def test_read_quota_includes_active_and_cancelled_read_releases_slot():
    async def exercise():
        loop = asyncio.get_running_loop()
        started, release = asyncio.Event(), Event()

        def hold():
            loop.call_soon_threadsafe(started.set)
            assert release.wait(5)

        async with asyncio.timeout(8), JournalLane(True) as lane:
            worker = asyncio.create_task(lane.read(hold))
            try:
                await started.wait()
                readers = [asyncio.create_task(lane.read(int, i)) for i in range(27)]
                await asyncio.sleep(0)
                with pytest.raises(asyncio.QueueFull):
                    await lane.read(int, -1)
                readers[0].cancel()
                with pytest.raises(asyncio.CancelledError):
                    await readers[0]
                readers[0] = asyncio.create_task(lane.read(int, 0))
                writers = [asyncio.create_task(lane.call(int, i)) for i in range(4)]
                await asyncio.sleep(0)
                with pytest.raises(asyncio.QueueFull):
                    await lane.call(int, -1)
            finally:
                release.set()
            await worker
            assert await asyncio.gather(*readers) == list(range(27))
            assert await asyncio.gather(*writers) == list(range(4))

    asyncio.run(exercise())


def test_full_lane_rejects_waiters_immediately_and_cannot_cancel_cleanup():
    async def exercise():
        loop = asyncio.get_running_loop()
        started, closing = asyncio.Event(), asyncio.Event()
        release, finish = Event(), Event()
        full, exit_now = asyncio.Event(), asyncio.Event()
        tasks, closed, lanes = [], [], []

        def hold():
            loop.call_soon_threadsafe(started.set)
            assert release.wait(5)
            return current_thread()

        def close():
            loop.call_soon_threadsafe(closing.set)
            assert finish.wait(5)
            closed.append(current_thread())

        async def owner():
            async with JournalLane(True, on_close=close) as lane:
                lanes.append(lane)
                tasks.append(asyncio.create_task(lane.call(hold)))
                await started.wait()
                for i in range(31):
                    call = lane.read if i < 28 else lane.call
                    tasks.append(asyncio.create_task(call(pytest.fail, "late invocation")))
                await asyncio.sleep(0)
                full.set()
                await exit_now.wait()

        async with asyncio.timeout(8):
            task = asyncio.create_task(owner())
            try:
                await full.wait()
                exit_now.set()
                errors = await asyncio.gather(*tasks[1:], return_exceptions=True)
                assert all(isinstance(e, RuntimeError) and "closing" in str(e) for e in errors)
                assert not tasks[0].done()
                with pytest.raises(RuntimeError, match="open"):
                    await lanes[0].read(current_thread)
                task.cancel()
                await asyncio.sleep(0)
                assert not closing.is_set()
                release.set()
                await closing.wait()
                for _ in range(2):
                    task.cancel()
                    await asyncio.sleep(0)
                    assert not task.done()
            finally:
                release.set()
                finish.set()
            with pytest.raises(asyncio.CancelledError):
                await task
            worker = await tasks[0]
            assert closed == [worker] and not worker.is_alive()

    asyncio.run(exercise())


def test_close_failure_is_propagated_and_worker_stops():
    def fail():
        raise RuntimeError("close failed")

    async def exercise():
        with pytest.raises(RuntimeError, match="close failed"):
            async with JournalLane(True, on_close=fail) as lane:
                worker = await lane.call(current_thread)
        assert not worker.is_alive()

    asyncio.run(exercise())
