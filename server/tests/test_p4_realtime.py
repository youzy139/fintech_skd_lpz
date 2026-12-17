import asyncio
from hashlib import sha256
from types import SimpleNamespace

import pytest

from benchmarks.p4_gateway import check_item, require_entry
from benchmarks.p4_partitioned import Partitioned, verify_quote, workload
from benchmarks.p4_realtime import options, STAGES, summary
from benchmarks.preview_stream import _encode

RUN = "a" * 32
SEED = dict(day="2020-04-16", run_id=RUN, partitions=[0, 1, 2])
QUOTE = dict(schema_version=1, run_id=RUN, day=SEED["day"], code="A", revision=1, value=30.25, seq=1, kind="quote")


@pytest.mark.parametrize("args", [
    ["--seconds", "59"], ["--base-url", "http://127.0.0.1:5174"], ["--base-url", "http://driver:8001"],
    ["--max-wait-ms", "nan"], ["--limit", "16"], ["--interval-ms", "0"], ["--buffer-ms", "0"],
])
def test_constraints(args):
    with pytest.raises(SystemExit):
        options(args)


def test_traffic_identity_and_final_panel():
    quotes = list(workload([QUOTE, dict(QUOTE, code="B")], 41))
    assert quotes[0]["event_time"] > quotes[1]["event_time"]
    assert [q["seq"] for q in quotes] == list(range(1, 42))
    assert [q["revision"] for q in quotes if q["code"] == "B"] == list(range(1, 21))
    assert [q["value"] for q in quotes[-2:]] == [30.25, 30.25]
    assert any(q["value"] != 30.25 for q in quotes)
    assert quotes[0]["value"] == QUOTE["value"]


def test_reject_short_overlap_and_non_monotonic_facts():
    def sample(t):
        return {**dict.fromkeys(STAGES, 10), "sent": t, "durable": t + 0.009, "visible": t + 0.01, "batch": 1}

    left = [sample(0), sample(61)]
    right = [sample(1), sample(62)]
    stats = summary([left, right])
    assert stats["sustained"] and stats["samples"] == 4
    assert stats["verified_previews_per_s"] == pytest.approx(4 / 62.01)
    assert not summary([left, right], True)["sustained"]
    right[0] = sample(2)
    assert not summary([left, right])["sustained"]
    left[0]["visible"] = 0
    with pytest.raises(ValueError):
        summary([left, right])


def test_only_gateway_can_measure_and_wrong_stream_is_rejected():
    require_entry({"X-MarketLens-Entry": "p4-nginx-v1"})
    with pytest.raises(RuntimeError):
        require_entry({})
    item = dict(seq=1, source_seq=13, payload=dict(seq=13), kind="FINAL", contract="c", run_id=RUN)
    check_item(item, RUN, "c", 1, "FINAL", 13)
    for changes in (dict(kind="PREVIEW"), dict(run_id="x"), dict(source_seq=12), dict(payload={"seq": 14})):
        with pytest.raises(ValueError):
            check_item({**item, **changes}, RUN, "c", 1, "FINAL", 13)


def test_modified_position_and_missing_seal_are_not_accepted():
    q = next(workload([QUOTE], 1))
    item = {k: v for k, v in q.items() if k != "kind"}
    raw = _encode(dict(item, complete=False, offset=7, partition=1, features={"sample_count": 1}, compute_ns=1))
    assert verify_quote(raw, q, (1, 7))["offset"] == 7
    with pytest.raises(ValueError):
        verify_quote(raw, q, (0, 7))
    client = Partitioned(SEED, 5)
    client.positions[1] = (1, 7)
    marker = dict(schema_version=1, run_id=RUN, day=SEED["day"], kind="final", complete=True,
                  accepted_quotes=1, partition_count=3, duplicates=1, late=1, features={"sample_count": 1})
    assert client.marker(_encode(marker), marker["features"], True)["late"] == 1
    for changes in (dict(partition_count=2), dict(duplicates=2), dict(complete=False)):
        with pytest.raises(ValueError):
            client.marker(_encode(dict(marker, **changes)), marker["features"], True)


def test_drain_preserves_partition_order_and_requires_empty_tail():
    client = Partitioned(SEED, 100)
    a, b = client.inputs[:2]

    async def run():
        pending = asyncio.Queue()
        pending.put_nowait({a: [1, 2], b: [3]})

        async def getmany(**kwargs):
            return await pending.get()

        client.consumer = SimpleNamespace(getmany=getmany)
        async with client.fetching("drain"):
            assert await client.next_record(b) == 3
            assert await client.next_record(a) == 1
            assert await client.next_record(a) == 2
        pending.put_nowait({b: [3, 4]})
        with pytest.raises(ValueError, match="unread"):
            async with client.fetching("drain"):
                assert await client.next_record(b) == 3
    asyncio.run(run())


def test_ignored_retries_do_not_change_partition_proof():
    client = Partitioned(SEED, 5)

    async def produce(topic, raw, key, partition):
        return SimpleNamespace(partition=partition, offset=client.targets[partition])

    client.producer = SimpleNamespace(send_and_wait=produce)

    async def run():
        await client.initialize(SEED)
        await client.offer(QUOTE)
        part, offset = client.positions[1]
        await client.send(QUOTE, part)
        assert client.targets[part] == 3 and client.tails[part] == offset == 1
        assert client.counts[part] == 1 and client.hashes[part].digest() == sha256(_encode(QUOTE)).digest()
    asyncio.run(run())


def test_prefetch_audits_seed_of_partitions_without_quotes():
    client = Partitioned(SEED, 5)

    async def run():
        batch = asyncio.Queue()
        async def produce(topic, raw, key, partition):
            return SimpleNamespace(partition=partition, offset=client.targets[partition])

        async def getmany(**kwargs):
            return await batch.get()

        client.producer = SimpleNamespace(send_and_wait=produce)
        client.consumer = SimpleNamespace(getmany=getmany)
        await client.initialize(SEED)
        await client.offer(QUOTE)
        batch.put_nowait({
            part: [SimpleNamespace(offset=i, key=key, value=raw)
                   for i, (key, raw) in enumerate(client.audit[p])]
            for p, part in enumerate(client.inputs)
        })
        async with client.fetching("drain"):
            await client.read_through(*client.positions[1])
            assert sum(client.read.values()) == 2
            await client.verify_source()
            assert sorted(client.read.values()) == [1, 1, 2]
    asyncio.run(run())


def test_savepoint_path_alone_is_not_proof_of_state_restoration():
    client = Partitioned(SEED, 5)
    stopped = []

    async def start(*args):
        return "job"

    async def stop(job):
        stopped.append(job)
        return "saved"

    async def barrier(stage):
        stage["checkpoints"] = dict(restored=0, completed=1)

    client.manager = SimpleNamespace(start=start, stop=stop, _request_sync=lambda path: {
        "vertices": [dict(name="Source", parallelism=2)]})
    client.barrier = barrier

    async def run():
        with pytest.raises(RuntimeError, match="restoring"):
            async with client.phase({}, "previous"):
                pass
        assert stopped == ["job"]

    asyncio.run(run())
