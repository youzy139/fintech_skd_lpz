from __future__ import annotations

import asyncio
from hashlib import sha256
from threading import Event
from types import SimpleNamespace

import pytest

from benchmarks.p4_gateway import Stream
from benchmarks.p4_ladder import step, summarize
from benchmarks.p4_realtime import options, writer
from benchmarks.preview_result_service import InvalidCursor, final_digest
from benchmarks.preview_stream import _encode
from test_p4_decision import CONTRACT, evidence
from test_p4_ladder_audit import _archived, _isolated
from test_p4_commit_metrics import business


@pytest.mark.parametrize("args", [["--source-batch", "0"], ["--source-batch", "33"], ["--source-batch", "2"],
                                  ["--split-delivery"], ["--audit-cache"]])
def test_experiments_require_isolation_and_dependencies(args):
    with pytest.raises(SystemExit):
        options(args)


def test_cached_scalar_receipts_and_legacy_pairing(tmp_path):
    report = _isolated()
    report["config"]["audit_cache"] = True
    for lane in report["lanes"]:
        lane["phases"][0]["audit_worker"].update(cached=True, cached_rows=480, fallback_rows=4)
    path = _archived(tmp_path / "trial", report)
    original = _archived(tmp_path / "base", _isolated())
    assert summarize([original, path])["audit_cache_compared_groups"] == 2
    report["lanes"][0]["phases"][0]["audit_worker"]["cached_rows"] = 481
    assert step(report, path)["status"] == "incomplete"


def test_source_counts_and_delivery_policy_must_be_proven(tmp_path):
    r, path = business(tmp_path / "source")
    r["config"].update(source_batch=8, split_delivery=True)
    for lane in r["lanes"]:
        phase = lane["phases"][0]
        phase.update(source_groups=484, source_peak=1)
        phase["decision_worker"]["split_delivery"] = True
    assert step(r, path)["status"] == "following"
    phase["decision_worker"]["split_delivery"] = False
    assert step(r, path)["status"] == "incomplete"
    phase["decision_worker"]["split_delivery"] = True
    phase["source_groups"] = 400
    assert step(r, path)["status"] == "incomplete"


def test_batched_source_publishes_only_complete_acked_ranges():
    async def run():
        stream = object.__new__(Stream)
        stream.start, stream.end = 0, 5
        stream.config = SimpleNamespace(source_batch=3)
        stream.source_groups = stream.source_peak = 0
        stream.acknowledged, stream.pending = asyncio.Queue(), asyncio.Queue()
        stream.quotes = [{"seq": i + 1} for i in range(5)]
        stream.samples = [dict(sent=0) for _ in stream.quotes]
        stream.digest = bytes(32)
        calls = []

        async def read(start, stop, quotes):
            calls.append((start, stop))
            return [(0, q["seq"], _encode(q)) for q in quotes]

        stream.client = SimpleNamespace(read_batch=read)
        for i in range(5):
            stream.acknowledged.put_nowait(i)
        await stream.source()
        assert calls == [(0, 3), (3, 5)]
        digest = bytes(32)
        for i, q in enumerate(stream.quotes):
            digest = sha256(digest + _encode(q)).digest()
            assert stream.pending.get_nowait()[0] == (q, digest.hex())
            assert stream.samples[i]["offset"] == i + 1
        assert stream.digest == digest and stream.source_peak == 3
        stream.acknowledged.put_nowait(1)
        with pytest.raises(ValueError, match="ACK order"):
            await stream.source()

    asyncio.run(run())


def test_read_lanes_overlap_rpcs_but_never_publish_ahead_of_receipts(tmp_path):
    async def run():
        seed, quotes, facts, windows = evidence()
        stage = {}
        decision = dict(seed=seed, plan=quotes, start=0, end=8, stage=stage, duplicate_at=None)
        async with writer(tmp_path / "ledger", seed["run_id"], CONTRACT, {}, True,
                          worker=True, decision=decision, split_delivery=True) as (service, lease):
            async def write(lo, hi):
                return await service.lane.call(service.append_verified, lease.owner, lease.epoch,
                                               facts[lo:hi], windows[lo:hi])

            await write(0, 4)
            committed, resume = Event(), Event()
            original = service._call

            def hold_reply(operation, *args):
                result = original(operation, *args)
                if operation == "decide":
                    committed.set()
                    assert resume.wait(10)
                return result

            service._call = hold_reply
            pending = asyncio.create_task(write(4, 8))
            try:
                assert await asyncio.to_thread(committed.wait, 5)
                for kind in ("PREVIEW", "COMMITTED"):
                    page = await asyncio.wait_for(service.lane.read(service.read, kind=kind), 2)
                    assert page.done and [v["payload"] for v in page.items] == facts[:4]
                    with pytest.raises(InvalidCursor):
                        await service.lane.read(service.read, kind=kind, after=5)
                    assert not (await service.lane.read(service.read, kind=kind, after=4)).items
            finally:
                resume.set()
                await pending
            assert len((await service.lane.read(service.read, kind="COMMITTED", after=4)).items) == 4
            assert not (await service.lane.read(service.read_final)).items
            await service.lane.call(service.finalize, lease.owner, lease.epoch, final_digest(facts), count=8)
            assert (await service.lane.read(service.read_final)).items[0]["payload"] == facts[-1]
        assert stage["decision_worker"]["split_delivery"] and stage["decision_worker"]["exitcode"] == 0

    asyncio.run(run())
