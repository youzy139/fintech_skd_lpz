from __future__ import annotations

import asyncio
from contextlib import aclosing
from threading import Event, get_ident

import httpx
import pytest

from benchmarks.p4_realtime import options, writer
from benchmarks.preview_result_service import create_app, final_digest
from test_preview_result_service import CONTRACT, RUN, quote


def test_inline_remains_default_and_worker_is_explicit():
    assert options([]).journal == "inline"
    assert options(["--journal", "worker"]).journal == "worker"
    with pytest.raises(SystemExit):
        options(["--journal", "unbounded"])


@pytest.mark.parametrize("worker", [True, False])
def test_writer_reopen_and_final_cursor_on_same_lane(tmp_path, worker):
    async def exercise():
        path = tmp_path / "test.sqlite"
        services = {}
        rows = [quote(1), quote(2)]
        async with writer(path, RUN, CONTRACT, services, True, worker=worker) as (service, lease):
            lane = service.lane
            assert (await lane.call(get_ident) != get_ident()) is worker
            assert await lane.call(service.append_preview, lease.owner, lease.epoch, rows) == 2
        assert not services
        async with writer(path, RUN, CONTRACT, services, False, worker=worker) as (service, lease):
            assert lease.epoch == 2
            assert await service.lane.call(service.append_preview, lease.owner, lease.epoch, rows) == 0
            assert await service.lane.call(service.journal.read) == rows
            assert not (await service.lane.call(service.read_final)).items
            await service.lane.call(service.finalize, lease.owner, lease.epoch, final_digest(rows), count=2)
            preview = [item async for item in service.subscribe(after=1)]
            final = [item async for item in service.subscribe(kind="FINAL")]
            assert [item["seq"] for item in preview] == [2]
            assert [(item["seq"], item["source_seq"]) for item in final] == [(1, 2)]

    asyncio.run(exercise())


def test_blocked_sql_does_not_hold_loop_or_other_run_and_notifies_after_commit(tmp_path):
    async def exercise():
        services = {}
        app = create_app(services)
        other = "b" * 32
        loop = asyncio.get_running_loop()
        entered, release = asyncio.Event(), Event()
        async with (
            asyncio.timeout(10),
            writer(tmp_path / "one", RUN, CONTRACT, services, True, worker=True) as (first, lease),
            writer(tmp_path / "two", other, CONTRACT, services, True, worker=True) as (second, lease2),
            httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client,
            aclosing(first.subscribe()) as stream,
        ):
            append = first.journal._append

            def hold_before_commit(*args, **kwargs):
                result = append(*args, **kwargs)
                loop.call_soon_threadsafe(entered.set)
                assert release.wait(5), "event loop was blocked behind the SQL lock"
                return result

            first.journal._append = hold_before_commit
            write = asyncio.create_task(first.lane.timed(first.append_preview, lease.owner, lease.epoch, [quote(1)]))
            try:
                await entered.wait()
                next_row = asyncio.create_task(anext(stream))
                page = asyncio.create_task(client.get(f"/results/{RUN}"))
                renewed = await second.lane.call(second.renew, lease2.owner, lease2.epoch)
                assert renewed.epoch == lease2.epoch
                assert (await client.get(f"/results/{other}")).json()["items"] == []
                assert not write.done() and not next_row.done() and not page.done()
            finally:
                release.set()
            assert (await write)[0] == 1
            assert (await page).json()["items"] == [await next_row]
        assert not first._waiters and not services

    asyncio.run(exercise())


def test_full_reader_queue_cannot_prevent_lease_release_and_reopen(tmp_path):
    async def exercise():
        path = tmp_path / "full.db"
        loop = asyncio.get_running_loop()
        entered, release, filled = asyncio.Event(), Event(), asyncio.Event()
        services, readers = {}, []

        def hold():
            loop.call_soon_threadsafe(entered.set)
            assert release.wait(5)

        async def owner():
            async with writer(path, RUN, CONTRACT, services, True, worker=True) as (service, _):
                lane = service.lane
                readers.append(asyncio.create_task(lane.read(hold)))
                await entered.wait()
                for _ in range(lane.read_capacity - 1):
                    readers.append(asyncio.create_task(lane.read(service.read)))
                await asyncio.sleep(0)
                async with httpx.AsyncClient(transport=httpx.ASGITransport(app=create_app(services)),
                                             base_url="http://test") as client:
                    assert (await client.get(f"/results/{RUN}")).status_code == 503
                filled.set()

        async with asyncio.timeout(10):
            task = asyncio.create_task(owner())
            try:
                await filled.wait()
                await asyncio.sleep(0)
                task.cancel()
            finally:
                release.set()
            with pytest.raises(asyncio.CancelledError):
                await task
            results = await asyncio.gather(*readers, return_exceptions=True)
            assert results[0] is None and all(isinstance(x, RuntimeError) for x in results[1:])
            assert not services
            async with writer(path, RUN, CONTRACT, services, False, worker=True) as (_, lease):
                assert lease.epoch == 2

    asyncio.run(exercise())
