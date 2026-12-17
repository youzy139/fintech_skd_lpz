import asyncio
from contextlib import closing
import json
import threading
from time import monotonic
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from server.benchmarks import partitioned_delivery as delivery
from server.benchmarks.authority_store import Authority
from server.benchmarks.resident_replay import main


@pytest.mark.parametrize("failure", [False, True])
@pytest.mark.parametrize("single_writer", [False, True])
def test_two_fifos_isolate_stalled_ack_and_keep_failed_message(tmp_path, monkeypatch, failure, single_writer):
    plans = {"a": ["2020-04-12", "2020-04-13", "2020-04-14", "2020-04-15"], "b": ["2020-04-12"]}
    released = threading.Event()
    sent, emitted = [], []

    async def run():
        owner = asyncio.get_running_loop()
        pending, progress = asyncio.Event(), asyncio.Event()

        async def send(topic, data, **kwargs):
            assert asyncio.get_running_loop() is not owner
            item = json.loads(data)
            if item["run"] == "a":
                owner.call_soon_threadsafe(pending.set)
                assert await asyncio.to_thread(released.wait, 3)
                if failure:
                    raise OSError("ack failed")
            sent.append((item["run"], item["day"]))

        def emit(event):
            assert asyncio.get_running_loop() is owner
            row = event["publication"]
            assert row["offered_at"] <= row["admitted_at"] <= row["started_at"] <= row["finished_at"]
            emitted.append(row)
            if row["run"] == "b":
                progress.set()

        producer = SimpleNamespace(start=AsyncMock(), stop=AsyncMock(), send_and_wait=send)
        monkeypatch.setattr(delivery, "AIOKafkaProducer", lambda **options: producer)
        with closing(Authority(tmp_path / "authority.sqlite", plans, "contract")) as store:
            writers = {}
            for run_id, dates in plans.items():
                fence = run_id, "owner", store.acquire(run_id, "owner")
                writers[run_id] = SimpleNamespace(run=run_id, fence=fence)
                for index, day in enumerate(dates):
                    store.commit(*fence, day, index, b"window", {"business_digest": day}, {})
            pub = delivery.PartitionedPublisher(tmp_path, plans, "contract", None,
                                                owner_store=store if single_writer else None)

            async def enqueue(key, index):
                await pub.enqueue(writers[key], dict(run=key, day=plans[key][index], offered_at=monotonic()), emit)

            async def exercise():
                async with asyncio.timeout(5), asyncio.TaskGroup() as group:
                    task = group.create_task(pub.publish())
                    await pub.ready.wait()
                    await enqueue("a", 0)
                    await pending.wait()
                    await enqueue("a", 1)
                    await enqueue("a", 2)
                    blocked = group.create_task(enqueue("a", 3))
                    await enqueue("b", 0)
                    await progress.wait()
                    assert not blocked.done()
                    assert not store.pending(*writers["b"].fence)
                    released.set()
                    await blocked
                    await pub.drain(task)

            if failure:
                with pytest.raises(ExceptionGroup) as error:
                    await exercise()
                assert error.value.subgroup(OSError)
                assert len(store.pending(*writers["a"].fence)) == 4
            else:
                await exercise()
                assert not store.pending(*writers["a"].fence)
                assert pub.stats["peak"] <= 4 and pub.stats["blocked"] == 1
                assert pub.stats["published"] == len(emitted) == 5
                assert sent == [("b", plans["b"][0])] + [("a", day) for day in plans["a"]]
            producer.stop.assert_awaited_once()

    asyncio.run(run())


def test_partitioned_is_isolated():
    with pytest.raises(ValueError, match="partitioned"):
        asyncio.run(main(False, partitioned=True))
