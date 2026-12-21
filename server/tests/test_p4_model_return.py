from __future__ import annotations

import asyncio
from copy import deepcopy
import multiprocessing as mp
import os
from pathlib import Path
from types import SimpleNamespace

import pytest

from benchmarks.adaptive_batch import P4BatchPolicy
from benchmarks.p4_model_return import Dispatch, direct, seal_trace
from benchmarks.preview_commit import _verify_prefix
from benchmarks.preview_model_process import resident
from test_preview_model_process import RUN, example


def make_stream(model, items):
    n = len(items)
    return SimpleNamespace(model=model, start=0, end=n, pending=Dispatch(), predictions=asyncio.Queue(1),
                           samples=[{} for _ in range(n)], policy=P4BatchPolicy(1, 0),
                           run=RUN, service=SimpleNamespace(contract="a"*64))


def session(engine, items, stage):
    return resident("pipe", engine, {}, RUN, 1, stage, trace="direct",
                    last_sequence=len(items), contract="a"*64)


async def fill(stream, items):
    await stream.pending.put_group([((q, digest), ready) for q, digest, ready in items])


def test_one_pending_reply_and_one_active_inference():
    engine, seed, items = example()
    reference = deepcopy(engine)

    async def run():
        stage = {}
        async with session(engine, items, stage) as model:
            stream = make_stream(model, items)
            await fill(stream, items)
            pump = asyncio.create_task(asyncio.to_thread(stream.pending.pump, model, stream.policy, len(items)))
            packets = []
            for i in range(len(items)):
                packet = await asyncio.wait_for(stream.pending.receive(), 5)
                assert packet[0] == i
                packets.extend(packet[4][0])
                if not i:
                    async with asyncio.timeout(5):
                        while not model.timing[4]:
                            await asyncio.sleep(.01)
                    assert model.cursor == 2 and stream.pending.qsize() == len(items) - 2
                    with pytest.raises(RuntimeError, match="unavailable"):
                        stream.pending.deliver(packet)
                stream.pending.release()
            await pump
            assert stream.pending.peak == 1 and not stream.pending.busy
        _verify_prefix(reference, seed, [q for q, _, _ in items], packets)

    asyncio.run(run())


@pytest.mark.parametrize("fault", ["disconnect", "duplicate", "reorder", "event", "contract", "source"])
def test_invalid_frame_does_not_reach_the_flink_join(fault):
    engine, _, items = example()

    async def run():
        stage = {}
        with pytest.raises(ExceptionGroup) as failure:
            async with session(engine, items, stage) as model:
                stream = make_stream(model, items)
                original = model.channel.recv
                previous = None

                def damaged():
                    nonlocal previous
                    facts, begin, end, fallback, meta = original()
                    if fault == "duplicate":
                        if previous is not None:
                            return previous
                        previous = facts, begin, end, fallback, meta
                    elif fault == "reorder":
                        meta = meta[0], 2, meta[2]
                    elif fault == "event":
                        meta = meta[0], meta[1], ("0"*64,)
                    elif fault == "contract":
                        meta = "b"*64, meta[1], meta[2]
                    elif fault == "source":
                        facts[0]["source_digest"] = "0"*64
                    return facts, begin, end, fallback, meta

                model.channel.recv = damaged
                if fault == "disconnect":
                    send = model.channel.send

                    def interrupt(inputs):
                        size = send(inputs)
                        # Close the reader with an outstanding request. A fast
                        # worker can already have written when kill() returns.
                        model.parent.close()
                        return size

                    model.channel.send = interrupt
                await fill(stream, items)
                await direct(stream)
        failures = failure.value.exceptions
        assert any(isinstance(error, (EOFError, OSError, ValueError)) for error in failures)
        assert not model.ready
        if fault == "duplicate":
            assert stream.predictions.get_nowait()[0] == 0
        assert stream.predictions.empty()

    asyncio.run(asyncio.wait_for(run(), 25))


def _lose_parent(path):
    engine, _, items = example()

    async def run():
        async with session(engine, items, {}) as model:
            stream = make_stream(model, items)
            await fill(stream, items)
            asyncio.create_task(asyncio.to_thread(stream.pending.pump, model, stream.policy, len(items)))
            await asyncio.wait_for(stream.pending.receive(), 10)
            Path(path).write_text(str(model.process.pid))
            os._exit(42)

    asyncio.run(run())


def test_model_return_requires_isolated_serial_seal(monkeypatch):
    from benchmarks.p4_realtime import options
    from test_p4_seal_checkpoint import COMMON, LIVE

    for key in ("MODEL_RETURN", "RECEIPTS", "WRITER_GROUP", "RECEIVE_BUFFER", "SEAL_CHECKPOINT"):
        monkeypatch.delenv("MARKETLENS_P4_" + key, raising=False)
    monkeypatch.setenv("MARKETLENS_P4_AUDIT_MATH", "prefix")
    monkeypatch.setenv("MARKETLENS_P4_STREAM_PROOF", "wal")
    assert not hasattr(options(LIVE), "model_return")
    monkeypatch.setenv("MARKETLENS_P4_MODEL_RETURN", "direct")
    with pytest.raises(SystemExit):
        options(LIVE)
    monkeypatch.setenv("MARKETLENS_P4_SEAL_CHECKPOINT", "1")
    for mode in ("sync", "direct"):
        monkeypatch.setenv("MARKETLENS_P4_MODEL_RETURN", mode)
        assert options(LIVE).model_return == options(COMMON + ["--restore"]).model_return == mode
    for key, value in (("RECEIPTS", "pipeline"), ("RECEIVE_BUFFER", "1"),
                       ("WRITER_GROUP", "prepare"), ("MODEL_RETURN", "unknown")):
        with monkeypatch.context() as env:
            env.setenv("MARKETLENS_P4_" + key, value)
            with pytest.raises(SystemExit):
                options(LIVE)
    for change in ("--ack-overlap", "--limit 32", "--kafka-inflight 2", "--merge-rows 32"):
        with pytest.raises(SystemExit):
            options(LIVE + change.split())


def test_clock_review_retains_overlapping_read_and_rejects_unbound_batch():
    from collections import defaultdict

    from benchmarks.p4_decision import event_id
    from benchmarks.p4_return_review import batches

    worker = dict(model_return="direct", exitcode=0, model_contract="v", handoff_peak=1,
                  result_bytes=300, batches=1)
    lane = dict(phases=[dict(model_worker=worker)], contract="v", run=RUN)
    row = dict(batch_id=1, model_version="v", batch=1, event_ids=[event_id(RUN, "v", 1)],
               batch_wait_ms=0, sent=0., source_ms=500., queue_ms=500., response_ms=600.,
               model_begin=1., model_end=2., encoded=2.1, written=2.3, result_read=2.2,
               decoded=2.4, reply_checked=2.45, resumed=2.5, matched=2.6, distributed=2.7,
               checked=3., result_bytes=300)
    groups = defaultdict(list)
    batches([row], lane, "direct", groups)
    assert groups["read_signed"] == pytest.approx([-100.])
    assert groups["read"] == [0.]
    assert groups["total"] == pytest.approx([700.])
    for change in (dict(batch_id=2), dict(event_ids=[]), dict(model_version="other"),
                   dict(encoded=2.31), dict(reply_checked=2.6), dict(result_bytes=1)):
        with pytest.raises(ValueError):
            batches([row | change], lane, "direct", defaultdict(list))


def test_restart_recomputes_same_input_from_last_verified_prefix(tmp_path):
    marker = tmp_path / "lost"
    parent = mp.get_context("spawn").Process(target=_lose_parent, args=(marker,))
    parent.start()
    parent.join(30)
    assert parent.exitcode == 42
    engine, seed, items = example()
    reference = deepcopy(engine)

    async def run():
        stage = {}
        async with session(engine, items, stage) as model:
            assert model.process.pid != int(marker.read_text())
            stream = make_stream(model, items)
            await fill(stream, items)
            task = asyncio.create_task(direct(stream))
            rows = []
            while (packet := await stream.predictions.get()) is not None:
                assert packet[0] == len(rows)
                rows.extend(packet[1])
            await task
        seal_trace(stream)
        assert [row["batch_id"] for row in stream.samples] == list(range(1, len(items)+1))
        _verify_prefix(reference, seed, [q for q, _, _ in items], rows)

    asyncio.run(asyncio.wait_for(run(), 35))


def test_inbox_backpressure_and_cancellation():
    async def run():
        q = Dispatch()
        await q.put_group([object()] * 32)
        task = asyncio.create_task(q.put_group([object()]))
        await asyncio.sleep(0)
        assert not task.done() and q.qsize() == 32
        q.interrupt(SimpleNamespace(process=SimpleNamespace(kill=lambda: None)))
        with pytest.raises(RuntimeError, match="closed"):
            await task

    asyncio.run(run())
