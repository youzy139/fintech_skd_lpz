from __future__ import annotations

import asyncio
from hashlib import sha256
from time import monotonic
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from server.benchmarks import resident_replay as replay
from server.benchmarks import confirmation_worker
from server.benchmarks.authority_client import AuthorityClient, DAY, delivery_times


def _client(watermark=3 * DAY - 1):
    lanes = [SimpleNamespace(run=run, events=[dict(event_time=str(i)) for i in range(3)]) for run in ("a", "b")]
    client = AuthorityClient(None, lanes, "contract", {}, None)
    client.reader = asyncio.get_running_loop().create_future()
    client.monitor = asyncio.get_running_loop().create_future()
    client.inbox = SimpleNamespace(history=lambda run: [
        {"proof": {"window_end": DAY}}, {}, {"proof": {"day": "2", "watermark_ms": watermark}}
    ])
    return client


def test_cleanup_waits_for_both_durable_third_days_not_writer_notifications():
    async def run():
        client = _client()
        client.delivery["a", "2"] = 0
        client.commits["b", "2"] = 0
        task = asyncio.create_task(client.wait_for_cleanup(timeout=1))
        await asyncio.sleep(0)
        assert not task.done()
        client.delivery["b", "2"] = 1
        client.delivered.set()
        evidence = await task
        assert set(evidence) == {"a", "b"}
        assert evidence["b"]["cleanup_ms"] == 3 * DAY - 1

    asyncio.run(run())


@pytest.mark.parametrize("failure", ["reader", "monitor", "timeout", "watermark", "exit"])
def test_cleanup_never_succeeds_on_failure(failure):
    async def run():
        client = _client(3 * DAY - 2)
        task = asyncio.create_task(client.wait_for_cleanup(timeout=0.01 if failure == "timeout" else 2))
        await asyncio.sleep(0)
        if failure in ("reader", "monitor"):
            getattr(client, failure).set_exception(RuntimeError("stopped"))
        elif failure == "exit":
            client.monitor.set_result(None)
        elif failure == "watermark":
            client.delivery = {("a", "2"): 1, ("b", "2"): 1}
            client.delivered.set()
        expected = {"timeout": TimeoutError, "watermark": ValueError}.get(failure, RuntimeError)
        with pytest.raises(expected):
            await task
        assert not client.reader.cancelled() and not client.monitor.cancelled()

    asyncio.run(run())


def test_send_clock_split_includes_end_control():
    lane = SimpleNamespace(events=range(6), sent_at={0: 0, 1: 1, 3: 2, 2: 3, 4: 4, 5: 5, 6: 10})
    assert delivery_times(lane, 0, 12) == dict(input_wait_ms=2000, ready_to_applied_ms=10000, applied_ms=12000)
    for i in (3, 4, 5):
        row = delivery_times(lane, i, 12)
        assert row["ready_to_applied_ms"] == 2000
        assert row["input_wait_ms"] + 2000 == row["applied_ms"]
    with pytest.raises(ValueError, match="clocks"):
        delivery_times(lane, 5, 9)


def test_pipeline_needs_independent_authority():
    with pytest.raises(ValueError, match="requires"):
        asyncio.run(replay.main(False, pipeline=True))


def test_storage_comparison_cannot_fall_back_to_container_filesystem(tmp_path):
    with pytest.raises(ValueError, match="mount"):
        asyncio.run(replay.main(False, pipeline=True, authority=True, journal=tmp_path))


def test_worker_journal_needs_both_pool_opt_in_and_mount(tmp_path, monkeypatch):
    directory = tmp_path.resolve() / ("txn-" + "a" * 32)
    directory.mkdir()
    with pytest.raises(ValueError, match="isolated"):
        confirmation_worker.load_runs(directory, allow_journal=True)
    monkeypatch.setattr(confirmation_worker, "Path", lambda path: directory.parent if path == "/journal" else None)
    monkeypatch.setattr(type(directory), "is_mount", lambda p: False)
    with pytest.raises(ValueError, match="isolated"):
        confirmation_worker.load_runs(directory, allow_journal=True)
    monkeypatch.setattr(type(directory), "is_mount", lambda p: True)
    with pytest.raises(ValueError, match="isolated"):
        confirmation_worker.load_runs(directory)
    with pytest.raises(FileNotFoundError, match="runs.json"):
        confirmation_worker.load_runs(directory, allow_journal=True)


def test_journal_archive_verified_and_never_replaced(tmp_path):
    journal, results = tmp_path / "journal", tmp_path / "results"
    journal.mkdir()
    results.mkdir()
    expected = {}
    for name in ("authority.sqlite", "inbox.sqlite", "runs.json", "contract.txt"):
        data = name.encode()
        (journal / name).write_bytes(data)
        expected[name] = sha256(data).hexdigest()
    assert replay.archive_journal(journal, results) == expected
    (journal / "contract.txt").write_bytes(b"changed")
    with pytest.raises(FileExistsError):
        replay.archive_journal(journal, results)
    assert (results / "contract.txt").read_bytes() == b"contract.txt"


@pytest.mark.parametrize("phase", ["continuous", "prefix", "suffix"])
def test_pipeline_order_and_restore_boundary(monkeypatch, phase):
    async def run():
        reads, sent = [], {"a": [], "b": []}
        ready = asyncio.Event()
        prefix = [0, 1, 3, 2, 4, 4, 5, 6, 7]
        suffix = [*range(8, 16), "end"]
        lanes = []
        for run in sent:
            lane = object.__new__(replay.Lane)
            lane.run = lane.source = run
            lane.messages = [bytes([i]) for i in range(16)]
            lane.control = b"end"
            lane.report = {"sent_bytes": 0}
            lane.sent_at, lane.sent_ms = {}, {}
            lanes.append(lane)

        async def send(topic, message, partition):
            assert reads and partition == 0
            await asyncio.sleep(0)
            sent[topic].append("end" if message == b"end" else message[0])
            if len(sent["a"]) + len(sent["b"]) == {"continuous": 39, "prefix": 21, "suffix": 18}[phase]:
                ready.set()
            return SimpleNamespace(offset=len(sent[topic]) - 1)

        async def capture(consumer, paired, count, *args):
            assert paired == lanes
            reads.append(count)
            await ready.wait()

        async def gate():
            assert sent == {"a": prefix, "b": ["end", *prefix]}
            return {"ok": True}

        async def late(*args):
            await ready.wait()
            return monotonic()

        monkeypatch.setattr(replay, "receive_batches", capture)
        monkeypatch.setattr(replay, "receive_late", late)
        stats = {}
        authority = SimpleNamespace(wait_for_cleanup=AsyncMock(side_effect=gate))
        async with asyncio.timeout(2):
            tail = await replay.pipeline_phase(phase, lanes, SimpleNamespace(send_and_wait=send),
                                               None, None, None, None, None, authority, stats)
        assert reads == [5 if phase == "prefix" else 16]
        assert (tail is None) == (phase == "prefix")
        assert authority.wait_for_cleanup.await_count == int(phase != "suffix")
        for lane in lanes:
            expected = [] if phase == "suffix" else (["end"] if lane.run == "b" else []) + prefix + [0]
            if phase != "prefix":
                expected += suffix
            assert sent[lane.run] == expected
            assert lane.report["input_target"] == len(expected)

    asyncio.run(run())
