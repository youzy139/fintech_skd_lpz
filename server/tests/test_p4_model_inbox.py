from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pytest

from benchmarks.adaptive_batch import AdaptiveBatchPolicy, adaptive_group
from benchmarks.p4_gateway import Stream
from benchmarks.p4_model_inbox import ModelInbox
from benchmarks.p4_realtime import options
from benchmarks.p4_samples import SampleStore, read_samples
from benchmarks.p4_stream_ladder import _source_groups


def test_group_handoff_bounds_rows_and_never_exposes_a_partial_range():
    async def run():
        queue = ModelInbox()
        for size in (0, 33):
            with pytest.raises(ValueError, match="range"):
                await queue.put_group([0] * size)
        start = asyncio.Event()

        async def submit():
            start.set()
            await queue.put_group(list(range(31, 35)))

        await queue.put_group(list(range(31)))
        blocked = asyncio.create_task(submit())
        await start.wait()
        assert not blocked.done() and queue.qsize() == 31
        assert [queue.get_nowait() for _ in range(3)] == [0, 1, 2]
        await blocked
        assert queue.qsize() == queue.maxsize == 32
        assert [await queue.get() for _ in range(32)] == list(range(3, 35))
        with pytest.raises(asyncio.QueueEmpty):
            queue.get_nowait()
        pending = asyncio.create_task(queue.get())
        await queue.put_group([35])
        assert await pending == 35

    asyncio.run(asyncio.wait_for(run(), 3))


def test_handoff_adapts_to_ready_rows_and_retains_cancelled_backpressure():
    async def run():
        inbox = ModelInbox()
        await inbox.put_group([(i, 1.) for i in range(32)])
        blocked = asyncio.create_task(inbox.put_group([(32, 1.)]))
        done, _ = await asyncio.wait({blocked}, timeout=0)
        assert not done
        blocked.cancel()
        with pytest.raises(asyncio.CancelledError):
            await blocked
        policy = AdaptiveBatchPolicy()
        for i in range(0, 32, 8):
            group, waited, mode = await adaptive_group(inbox, None, i, 33, policy)
            assert [val for val, _ in group] == list(range(i, i + 8))
            assert mode == "burst" and waited == 0
        assert inbox.empty()
        await inbox.put_group([(32, 1.)])
        assert await adaptive_group(inbox, None, 32, 33, policy) == ([(32, 1.)], 0., "direct")

    asyncio.run(asyncio.wait_for(run(), 3))


def test_clock_archive_survives_cache_eviction_failure_and_restored_suffix(tmp_path):
    with SampleStore(6, capacity=1) as store:
        for i in range(6):
            store[i]["sent"] = 10 + i
        for i in range(3):
            store.transaction_received(i, 13 + i)
        assert list(store._cache) == [5]
        assert [r.get("transaction_ms") for r in store.rows()] == [3000.] * 3 + [None] * 3
        with pytest.raises(ValueError):
            store.transaction_received(1, 16)
        with pytest.raises(ValueError):
            store.transaction_received(4, 17)
        with pytest.raises(ValueError):
            store.transaction_received(3, float("nan"))
        for i in range(3, 5):
            store.transaction_received(i, 15 + i)
        assert [r["transaction_ms"] for r in store.rows(2, 4)] == [3000., 5000.]
        path = tmp_path / "partial.jsonl"
        store.archive(path, [], complete=False)
        assert [r.get("transaction_ms") for r in read_samples(path)] == [3000.] * 3 + [5000.] * 2 + [None]
        store.transaction_received(5, 14)
        with pytest.raises(ValueError, match="clock"):
            list(store.rows())
    assert store._receipts.closed


@pytest.mark.parametrize("fault", ["source_take_ms", "source_verify_ms", "source_fetch_ms", "source_put_ms"])
def test_evidence_does_not_accept_invalid_stage_timing(fault):
    row = dict(seq=1, batch=1, sent=1, durable=2, visible=3, input_to_visible_ms=2000, source_rows=1,
               source_take_ms=10., source_verify_ms=6., source_fetch_ms=2., source_put_ms=5.,
               source_ms=17., ack_ms=5., queue_ms=7.)
    phase = dict(source_pipeline=True, source_groups=1, source_peak=1)
    assert list(_source_groups([row], phase, 8)) == [row]
    row[fault] = 100.
    with pytest.raises(ValueError, match="clock"):
        list(_source_groups([row], phase, 8))


def test_transaction_capture_uses_receive_clock_and_keeps_kafka_payload(monkeypatch):
    from benchmarks import p4_gateway

    async def run():
        async def next_record(part):
            assert part == "out"
            return SimpleNamespace(value=b"raw")
        stream = object.__new__(Stream)
        stream.pipeline, stream.start, stream.end = True, 0, 2
        stream.client = SimpleNamespace(outputs=[None, "out"], next_record=next_record)
        stream.spool = SimpleNamespace(committed=[])
        monkeypatch.setattr(p4_gateway, "clock", iter([2., 4.]).__next__)
        with SampleStore(2, capacity=1) as store:
            stream.samples = store
            store[0]["sent"], store[1]["sent"] = 1., 2.
            assert await stream.capture(False) == [b"raw", b"raw"]
            assert [r["transaction_ms"] for r in store.rows()] == [1000., 2000.]

    asyncio.run(run())


@pytest.mark.parametrize("argv", [
    ["--source-pipeline"], ["--audit-delta"],
    ["--source-pipeline", "--source-batch", "8", "--fetch", "ordered"],
    ["--incremental-audit", "--audit-cache", "--audit-stride", "3", "--audit-adaptive"],
])
def test_pipeline_flags_reject_unsupported_combinations(argv):
    with pytest.raises(SystemExit):
        options(["--storage", "stream", "--model", "pipe", "--journal", "worker",
                 "--audit", "process", "--isolation", "process", *argv])

def test_source_to_commit_stages_are_disjoint_and_cover_the_same_row():
    from benchmarks.p4_capacity import _FLOW, _flow

    row = dict(ack_ms=10., source_take_ms=12., source_verify_ms=4., source_fetch_ms=3., source_ms=17.,
               source_put_ms=2., queue_ms=8., model_ms=11., join_ms=12., verified_wait_ms=7.,
               journal_queue_ms=1., journal_ms=10., durable_ms=59., committed_ms=101.)
    stages = dict(zip(_FLOW, _flow(row), strict=True))
    assert stages["partition_wait"] == 3 and stages["verify"] == 1 and stages["ack_to_take"] == 2
    assert stages["inbox_wait"] == 2 and stages["inbox_to_model"] == 6
    assert sum(stages.values()) == 101.
    for fault in (dict(source_take_ms=8.), dict(source_fetch_ms=5.), dict(source_put_ms=12.),
                  dict(verified_wait_ms=15.), dict(durable_ms=61.), dict(model_ms=float("nan"))):
        with pytest.raises(ValueError):
            _flow(dict(row, **fault))


def test_source_experiment_must_have_consumer_and_handoff_proofs(tmp_path):
    from benchmarks.p4_ladder import step, summarize
    from test_p4_ladder_audit import _archived, _isolated

    def make(enabled):
        r = _isolated()
        r["config"].update(fetch="drain", source_batch=8, source_pipeline=enabled)
        for lane in r["lanes"]:
            phase, = lane["phases"]
            phase.update(source_groups=484, source_peak=1, split_fetch=enabled, source_pipeline=enabled)
            for row in lane["samples"]:
                row.update(source_take_ms=0, source_verify_ms=0, source_fetch_ms=0, source_put_ms=0)
        return r

    base = _archived(tmp_path / "base", make(False))
    report = make(True)
    path = _archived(tmp_path / "pipe", report)
    assert summarize([base, path])["source_pipeline_compared_groups"] == 2
    report["lanes"][0]["phases"][0]["split_fetch"] = False
    assert step(report, path)["status"] == "incomplete"

def test_each_verified_batch_has_one_handoff_clock():
    phase = dict(source_pipeline=True, source_groups=1, source_peak=2)
    row = dict(seq=1, batch=2, sent=1, durable=2, visible=3, input_to_visible_ms=2000, source_rows=2,
               source_take_ms=10., source_verify_ms=6., source_fetch_ms=2., source_put_ms=5.,
               source_ms=17., ack_ms=5., queue_ms=7.)
    second = dict(row, seq=2, sent=1.001, source_take_ms=9., source_put_ms=4.)
    assert len(list(_source_groups([row, second], phase, 8))) == 2
    for wrong in (dict(source_fetch_ms=3.), dict(source_put_ms=4.1), dict(source_take_ms=9.1)):
        with pytest.raises(ValueError, match="batch clocks"):
            list(_source_groups([row, dict(second, **wrong)], phase, 8))


def test_source_pipeline_and_delta_preserve_fixed_stride():
    defaults = options([])
    assert not defaults.source_pipeline and not defaults.audit_delta
    args = options("--isolation process --model pipe --audit process --storage stream --journal worker "
                   "--source-pipeline --source-batch 8 --incremental-audit --audit-cache --audit-delta "
                   "--audit-stride 3".split())
    assert args.source_pipeline and args.audit_delta and args.audit_stride == 3


def test_delta_comparison_requires_fixed_stride_and_complete_worker_proof(tmp_path):
    from benchmarks.p4_ladder import step, summarize
    from test_p4_ladder_audit import _archived, _isolated

    def build(delta):
        report = _isolated()
        report["config"].update(audit_cache=True, audit_delta=delta, audit_stride=3)
        for lane in report["lanes"]:
            phase, = lane["phases"]
            phase["audit_worker"].update(cached=True, cached_rows=484, incremental=delta)
            phase["incremental"].update(stride=3)
        return report

    baseline = build(False)
    baseline["config"]["audit_adaptive"] = False
    a = _archived(tmp_path / "base", baseline)
    report = build(True)
    b = _archived(tmp_path / "delta", report)
    assert summarize([a, b])["audit_delta_compared_groups"] == 2
    phase = report["lanes"][0]["phases"][0]
    phase["audit_worker"]["incremental"] = False
    assert step(report, b)["status"] == "incomplete"
    phase["audit_worker"]["incremental"] = True
    phase["incremental"]["adaptive"] = True
    assert step(report, b)["status"] == "incomplete"
    report["config"]["audit_adaptive"] = True
    with pytest.raises(ValueError, match="pacing"):
        step(report, b)
