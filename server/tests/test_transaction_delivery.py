from __future__ import annotations

import asyncio
from threading import Event
from time import monotonic
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from aiokafka import TopicPartition

from server.benchmarks.transaction_delivery import DeliveryCoordinator


def make_probe():
    manager = SimpleNamespace(_request_sync=Mock(side_effect=lambda *args: (
        {"request-id": "a"} if args[-1] == "POST" else {"status": {"id": "COMPLETED"}})))
    consumer = SimpleNamespace(highwater=Mock(return_value=15), last_stable_offset=Mock(return_value=4))
    return manager, consumer, DeliveryCoordinator(manager, "job", {})


def test_double_tail_single_request_and_confirmation_does_not_credit_readers():
    manager, consumer, probe = make_probe()

    async def run():
        a, b = (asyncio.get_running_loop().create_future() for _ in range(2))
        parts = {TopicPartition("a", 0): (a, 11), TopicPartition("b", 0): (b, 11)}
        consumer.highwater.side_effect = [15, 14, 15, 15]
        await asyncio.gather(probe.observe(consumer, "tail", parts), probe.observe(consumer, "tail", parts))
        await probe.observe(consumer, "tail", parts)
        await probe.drain()
        assert manager._request_sync.call_count == 2
        assert probe.stats["attempts"] == 1
        assert probe.stats["batches"][0]["signals"] == {"a": [15, 4], "b": [15, 4]}
        assert not a.done() and not b.done()
        a.cancel()
        b.cancel()

    asyncio.run(run())


@pytest.mark.parametrize("failure", [RuntimeError(), TimeoutError(), {}, {"request-id": "a"}])
def test_unknown_trigger_state_disables_further_requests_for_the_job(failure):
    manager, consumer, probe = make_probe()
    manager._request_sync.side_effect = [failure, {"status": "FAILED"}]

    async def run():
        reader = asyncio.get_running_loop().create_future()
        for key in ("burst1", "burst2"):
            await probe.observe(consumer, key, {TopicPartition("out", 0): (reader, 1)})
            await probe.drain()
        assert not reader.done() and probe.stats["disabled"] and probe.stats["attempts"] == 1
        assert [b["outcome"] for b in probe.stats["batches"]] == ["unconfirmed", "periodic"]
        reader.cancel()

    asyncio.run(run())


@pytest.mark.parametrize("high,stable", [(0, 0), (None, 1), (4, None), (8, -1), (4, 2), (3, 3)])
def test_no_request_when_metadata_missing_or_incomplete(high, stable):
    manager, consumer, probe = make_probe()
    consumer.highwater.return_value = high
    consumer.last_stable_offset.return_value = stable

    async def run():
        reader = asyncio.get_running_loop().create_future()
        asyncio.get_running_loop().call_soon(reader.set_result, True)
        await probe.observe(consumer, "tail", {TopicPartition("out", 0): (reader, 3)})
        assert reader.result()
        manager._request_sync.assert_not_called()

    asyncio.run(run())


def test_budget_and_minimum_interval_are_job_wide():
    manager, consumer, probe = make_probe()

    async def run():
        reader = asyncio.get_running_loop().create_future()
        parts = {TopicPartition("out", 0): (reader, 1)}
        await probe.observe(consumer, "first", parts)
        assert probe.next_request > monotonic()
        await probe.drain()
        for i in range(8):
            probe.next_request = 0.0
            await probe.observe(consumer, str(i), parts)
            await probe.drain()
        assert probe.stats["attempts"] == 4
        assert manager._request_sync.call_count == 8
        reader.cancel()

    asyncio.run(run())


@pytest.mark.parametrize("first_only", [False, True])
@pytest.mark.parametrize("cancel_drain", [False, True])
def test_slow_post_does_not_hold_reader_but_must_finish_before_shutdown(first_only, cancel_drain):
    manager, consumer, probe = make_probe()
    probe.first_only = first_only
    probe.SOFT_TIMEOUT = 0.01
    release = Event()
    order = []

    def request(*args):
        if args[-1] == "POST":
            assert release.wait(timeout=3)
            order.append("post")
            return {"request-id": "late"}
        order.append("confirmed")
        return {"status": "COMPLETED"}

    manager._request_sync.side_effect = request

    async def run():
        reader = asyncio.get_running_loop().create_future()
        parts = {TopicPartition("out", 0): (reader, 1)}
        await probe.observe(consumer, "first-test", parts)
        reader.set_result("committed")
        order.append(await reader)
        await asyncio.sleep(0.05)
        assert probe.stats["disabled"] and probe.stats["batches"][0]["soft_timeout"]
        await probe.observe(consumer, "first-other", parts)
        drain = asyncio.create_task(probe.drain())
        await asyncio.sleep(0)
        if cancel_drain:
            drain.cancel()
            await asyncio.sleep(0)
        assert not drain.done()
        release.set()
        if cancel_drain:
            with pytest.raises(asyncio.CancelledError):
                await drain
        else:
            await drain
        order.append("stop")
        assert probe.active is None
        assert order == ["committed", "post", "confirmed", "stop"]

    asyncio.run(run())


def test_metadata_error_cannot_abort_valid_reader():
    manager, consumer, probe = make_probe()
    consumer.highwater.side_effect = RuntimeError()

    async def run():
        reader = asyncio.get_running_loop().create_future()
        await probe.observe(consumer, "tail", {TopicPartition("out", 0): (reader, 1)})
        reader.set_result("committed")
        assert await reader == "committed"
        assert probe.stats["batches"][0]["outcome"] == "periodic"
        manager._request_sync.assert_not_called()

    asyncio.run(run())
