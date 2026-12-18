import asyncio
from unittest.mock import AsyncMock, Mock

import pytest

from benchmarks.p4_partitioned import Partitioned


def client():
    return Partitioned(dict(run_id="c" * 32, day="2020-04-16", partitions=[0, 1]), 5)


@pytest.mark.parametrize("during", ["start", "stop", "both"])
def test_phase_cancellation_waits_for_known_job_and_stop_receipt(during):
    async def exercise():
        lane = client()
        stage, events = {}, []
        starting, started = asyncio.Event(), asyncio.Event()
        stopping, stopped = asyncio.Event(), asyncio.Event()

        async def start(*args):
            starting.set()
            await started.wait()
            return "new-job"

        async def stop(job):
            events.append(("stop", job))
            stopping.set()
            await stopped.wait()
            return "saved"

        async def barrier(report):
            events.append("barrier")

        lane.manager.start, lane.manager.stop = start, stop
        lane.manager._request_sync = Mock(return_value={"vertices": [dict(name="source", parallelism=2)]})
        lane.barrier = barrier

        async def operation():
            async with lane.phase(stage):
                events.append("input")

        async with asyncio.timeout(5):
            task = asyncio.create_task(operation())
            await starting.wait()
            if during != "stop":
                task.cancel()
                await asyncio.sleep(0)
                assert not task.done() and not events
            started.set()
            await stopping.wait()
            if during != "start":
                for _ in range(2):
                    task.cancel()
                    await asyncio.sleep(0)
                    assert not task.done() and "savepoint" not in stage
            stopped.set()
            with pytest.raises(asyncio.CancelledError):
                await task
        assert stage["job"] == "new-job" and stage["savepoint"] == "saved"
        assert "tails" not in stage
        assert events == (["input", "barrier"] if during == "stop" else []) + [("stop", "new-job")]
        assert lane.manager._request_sync.call_count == int(during == "stop")

    asyncio.run(exercise())


def test_failed_restore_start_does_not_stop_previous_job():
    async def exercise():
        lane = client()
        lane.job = "previous-job"
        lane.manager.start = AsyncMock(side_effect=RuntimeError("start failed"))
        lane.manager.stop = AsyncMock()
        with pytest.raises(RuntimeError, match="start failed"):
            async with lane.phase({}, "previous-savepoint"):
                pytest.fail("failed start cannot accept inputs")
        lane.manager.stop.assert_not_awaited()

    asyncio.run(exercise())
