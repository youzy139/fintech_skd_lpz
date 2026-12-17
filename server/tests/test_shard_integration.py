from contextlib import closing
import asyncio
import json
import threading
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from server.benchmarks import partitioned_delivery as publish
from server.benchmarks.authority_store import LeaseLost
from server.benchmarks.resident_replay import archive_journal, main
from server.benchmarks.shard_store import initialize_shards, JournalOwner, ShardGroup

RUNS = ("a" * 32, "b" * 32)
PLANS = {run: ["2020-04-12"] for run in RUNS}


@pytest.mark.parametrize("options", [
    {}, {"partitioned": True}, {"partitioned": True, "single_writer": True, "subscribe": True},
])
def test_shards_require_independent_connections_and_archival(options):
    with pytest.raises(ValueError, match="per-run storage"):
        asyncio.run(main(False, sharded=True, **options))


def test_separate_fences_do_not_allow_a_stale_publisher_in_either_run(tmp_path, monkeypatch):
    now = 1000
    initialize_shards(tmp_path, PLANS, "contract")
    with closing(ShardGroup(tmp_path, PLANS, "contract")) as group:
        a, b = RUNS
        for run in RUNS:
            monkeypatch.setattr(group[run], "_now", lambda: now)
            group[run].acquire(run, "p", ttl_ms=10 if run == a else 5000)
            item = group[run].commit(run, "p", 1, PLANS[run][0], 0, b"data", {"business_digest": run}, {})
        now += 11
        assert group[a].acquire(a, "q") == 2
        new = json.loads(group[a].pending(a, "q", 2)[0])
        with pytest.raises(LeaseLost):
            group[a].mark_sent(a, "p", 1, new["id"])
        with pytest.raises(LeaseLost):
            group[b].mark_sent(b, "q", 2, item["id"])
        group[b].mark_sent(b, "p", 1, item["id"])
        assert not group[b].pending(b, "p", 1)
        assert len(group[a].pending(a, "q", 2)) == 1


def test_sharded_emission_and_archive_preserve_run_ownership(tmp_path, monkeypatch):
    root, archive = tmp_path / "worker", tmp_path / "evidence"
    root.mkdir()
    archive.mkdir()
    initialize_shards(root, PLANS, "contract")
    for name in ("inbox.sqlite", "contract.txt", "runs.json"):
        (root / name).write_bytes(name.encode())
    producer = SimpleNamespace(start=AsyncMock(), stop=AsyncMock(), send_and_wait=AsyncMock())
    monkeypatch.setattr(publish, "AIOKafkaProducer", lambda **kwargs: producer)

    async def run():
        with closing(ShardGroup(root, PLANS, "contract")) as group:
            publisher = publish.PartitionedPublisher(root, PLANS, "contract", None, sharded=True)
            async with asyncio.timeout(5), asyncio.TaskGroup() as tasks:
                task = tasks.create_task(publisher.publish())
                await publisher.ready.wait()
                for run, days in PLANS.items():
                    fence = run, "p", group[run].acquire(run, "p")
                    group[run].commit(*fence, days[0], 0, b"source", {"business_digest": run}, {})
                    await publisher.enqueue(SimpleNamespace(run=run, fence=fence),
                                            dict(offered_at=0, run=run, day=days[0]), lambda event: None)
                await publisher.drain(task)
            assert publisher.stats["published"] == 2

    asyncio.run(run())
    assert producer.send_and_wait.await_count == 2
    hashes = archive_journal(root, archive, RUNS)
    assert len(hashes) == 6
    with (closing(ShardGroup(archive, PLANS, "contract", readonly=True)) as reader,
          closing(ShardGroup(archive, PLANS, "contract")) as store):
        for run in RUNS:
            assert store.position(run) == 1
            assert not store[run].pending(run, "p", 1)
            assert reader.read(run)[0]["proof"]["business_digest"] == run


def test_owned_connections_progress_independently_and_serialize_each_run(tmp_path):
    initialize_shards(tmp_path, PLANS, "contract")
    release = threading.Event()
    a, b = RUNS

    async def exercise():
        loop = asyncio.get_running_loop()
        held = asyncio.Event()

        def hold():
            loop.call_soon_threadsafe(held.set)
            assert release.wait(4)

        async with (asyncio.timeout(5), JournalOwner(tmp_path, PLANS, "contract", a) as first,
                    JournalOwner(tmp_path, PLANS, "contract", b) as second):
            await first.call("acquire", a, "owner")
            await second.call("acquire", b, "owner")
            with pytest.raises(ValueError, match="mismatch"):
                await second.call("position", a)
            async with asyncio.TaskGroup() as group:
                commit = group.create_task(first.call("commit", a, "owner", 1, PLANS[a][0], 0, b"row",
                                                       {"business_digest": a}, {}, before_commit=hold))
                try:
                    await held.wait()
                    read = group.create_task(first.call("pending", a, "owner", 1))
                    await second.call("commit", b, "owner", 1, PLANS[b][0], 0, b"row", {"business_digest": b}, {})
                    assert (await second.call("position", b))[0] == 1
                    assert not read.done() and not commit.done()
                finally:
                    release.set()
                assert json.loads((await read)[0][0]) == (await commit)[0]

    asyncio.run(exercise())
    with closing(ShardGroup(tmp_path, PLANS, "contract", readonly=True)) as reader:
        for run in RUNS:
            assert len(reader.read(run)) == 1


def test_owned_cannot_run_with_shared_journal():
    with pytest.raises(ValueError, match="per-run storage"):
        asyncio.run(main(False, owned=True))
