import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from server.benchmarks.authority_client import AuthorityClient
from server.benchmarks.authority_store import Authority
from server.benchmarks.authority_worker import OutboxPublisher, Writer
from server.benchmarks import authority_worker
from server.benchmarks.resident_replay import main


def setup_writer(root):
    days = [f"2020-04-{i:02d}" for i in range(12, 20)]
    plans = {"test": days}
    store = Authority(root / "authority.sqlite", plans, "contract")
    writer = object.__new__(Writer)
    writer.run = "test"
    writer.fence = ("test", "owner", store.acquire("test", "owner"))
    writer.store = store
    return writer, days


def commit(writer, days, index):
    return writer.store.commit(*writer.fence, days[index], index, b"window",
                               {"business_digest": str(index)}, {"status": index}, renew_ms=5000)


def test_merge_only_skips_standalone_renew_and_still_waits_for_ack(tmp_path, monkeypatch):
    async def run():
        writer, days = setup_writer(tmp_path)
        writer.days, writer.history = days, {}
        writer.proof = SimpleNamespace(prove=lambda _: dict(day=days[0], business_digest="a"))
        writer.engine = writer.shadow = None
        monkeypatch.setattr(authority_worker, "compute", lambda *args: {"status": 1})
        monkeypatch.setattr(writer.store, "renew", lambda *args: pytest.fail("separate lease write"))
        publishing, confirmed = asyncio.Event(), asyncio.Event()

        async def send(*args, **kwargs):
            publishing.set()
            await confirmed.wait()

        try:
            async with asyncio.timeout(2), asyncio.TaskGroup() as group:
                task = group.create_task(writer.accept(SimpleNamespace(offset=0, value=b"window"), None,
                                                       SimpleNamespace(send_and_wait=send), None,
                                                       lambda event: None, merge_only=True))
                await publishing.wait()
                assert not task.done()
                assert len(writer.store.pending(*writer.fence)) == 1
                confirmed.set()
            assert writer.store.pending(*writer.fence) == []
        finally:
            writer.store.close()

    asyncio.run(run())


def test_stalled_kafka_bounds_publication_and_preserves_order(tmp_path):
    async def run():
        writer, days = setup_writer(tmp_path)
        paused = asyncio.Event()
        started = asyncio.Event()
        sent = []

        async def send(topic, data, **kwargs):
            started.set()
            await paused.wait()
            sent.append(json.loads(data)["day"])

        publisher = OutboxPublisher(SimpleNamespace(send_and_wait=send), None)
        try:
            async with asyncio.timeout(3), asyncio.TaskGroup() as group:
                task = group.create_task(publisher.publish())
                for i in range(5):
                    commit(writer, days, i)
                    await publisher.enqueue(writer)
                    await started.wait()
                commit(writer, days, 5)
                backlog = group.create_task(publisher.enqueue(writer))
                await asyncio.sleep(0)
                assert not backlog.done() and publisher.queue.full()
                assert len(writer.store.pending(*writer.fence)) == 6
                paused.set()
                await backlog
                await publisher.drain(task)
            assert sent == days[:6]
            assert publisher.stats["blocked"] == 1 and publisher.stats["published"] == 6
            assert not writer.store.pending(*writer.fence)
        finally:
            writer.store.close()

    asyncio.run(run())


def test_publish_error_fails_the_group_without_clearing_durable_message(tmp_path):
    async def run():
        writer, days = setup_writer(tmp_path)
        commit(writer, days, 0)
        try:
            producer = SimpleNamespace(send_and_wait=AsyncMock(side_effect=OSError("broker unavailable")))
            publisher = OutboxPublisher(producer, None)
            with pytest.raises(ExceptionGroup) as caught:
                async with asyncio.TaskGroup() as group:
                    task = group.create_task(publisher.publish())
                    await publisher.enqueue(writer)
                    await publisher.drain(task)
            assert isinstance(caught.value.exceptions[0], OSError)
            assert len(writer.store.pending(*writer.fence)) == 1
            healthy = SimpleNamespace(send_and_wait=AsyncMock())
            await writer.flush(healthy, None)
            healthy.send_and_wait.assert_awaited_once()
            assert writer.store.pending(*writer.fence) == []
        finally:
            writer.store.close()

    asyncio.run(run())


def test_subscription_recovers_without_notification_and_before_publication(tmp_path):
    async def run():
        writer, days = setup_writer(tmp_path)
        lane = SimpleNamespace(run="test", events=[{"event_time": d} for d in days])
        client = AuthorityClient(tmp_path, [lane], "contract", {}, None, subscribe=True)
        client.monitor = asyncio.get_running_loop().create_future()
        try:
            client.subscription = asyncio.create_task(client._subscribe())
            await asyncio.sleep(0)
            assert not client.direct
            expected = [commit(writer, days, i) for i in range(len(days))]
            # No wakeup from the writer and no Kafka send.
            await asyncio.wait_for(client.subscription, 2)
            assert [client.direct[writer.run, d][1] for d in days] == expected
            assert len(writer.store.pending(*writer.fence)) == len(days)
        finally:
            await client.close()
            writer.store.close()

    asyncio.run(run())


@pytest.mark.parametrize("stop_writer", [True, False])
def test_subscription_closes_on_disconnect_or_incomplete_writer(tmp_path, stop_writer):
    async def run():
        writer, days = setup_writer(tmp_path)
        lane = SimpleNamespace(run="test", events=[{"event_time": d} for d in days])
        client = AuthorityClient(tmp_path, [lane], "contract", {}, None, subscribe=True)
        client.monitor = asyncio.get_running_loop().create_future()
        try:
            commit(writer, days, 0)
            client.subscription = asyncio.create_task(client._subscribe())
            async with asyncio.timeout(3):
                while not client.direct:
                    await asyncio.sleep(0.01)
                if stop_writer:
                    client.monitor.set_result(None)
                    with pytest.raises(RuntimeError, match="before all decisions"):
                        await client.subscription
                await client.close()
                assert client.subscription.done()
                assert len(client.direct) == 1
                commit(writer, days, 1)
        finally:
            await client.close()
            writer.store.close()

    asyncio.run(run())


@pytest.mark.parametrize("opts", [{"compact": True}, {"subscribe": True}, {"compact": True, "pipeline": True}])
def test_compact_delivery_requires_explicit_isolated_pool(opts):
    with pytest.raises(ValueError, match="pipeline pool"):
        asyncio.run(main(False, **opts))
