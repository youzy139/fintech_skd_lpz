from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from hashlib import sha256
import os
from threading import Event

import pytest

from benchmarks.incremental_engine import make_incremental
from benchmarks.p4_realtime import options
from benchmarks.preview_engine import PreviewEngine
from benchmarks.preview_model_process import _check_reply, _settled, _validate, resident
from benchmarks.preview_commit import _verify_prefix
from benchmarks.preview_stream import _encode
from test_incremental_engine import SETTINGS, _catalog
from test_replay import ALERT_SETTINGS


RUN = "b" * 32


def example():
    catalog = _catalog()
    day = catalog.dates[158]
    engine = PreviewEngine(make_incremental(catalog.build_engine(SETTINGS, ALERT_SETTINGS, day)), day)
    seed = dict(day=str(day), run_id=RUN)
    digest = sha256(_encode(seed)).digest()
    items = []
    for n, item in enumerate(catalog.read(day).observations, 1):
        quote = dict(seed, code=item.code, value=item.value, revision=1, seq=n)
        digest = sha256(digest + _encode(quote)).digest()
        items.append((quote, digest.hex(), 0))
    return engine, seed, items


@pytest.mark.parametrize("mode", ["pipe", "shm"])
def test_real_batches_keep_a_private_cursor_and_restore_only_from_verified_facts(mode):
    engine, seed, items = example()
    quotes = [q for q, _, _ in items]
    reference = deepcopy(engine)

    async def run():
        stage = {}
        async with resident(mode, engine, {}, RUN, 1, stage) as model:
            pid = model.process.pid
            assert pid != os.getpid()
            first, _, _ = await model.infer(items[:1])
            assert model.fallback_count == 1
            rest, _, _ = await model.infer(items[1:])
            assert model.process.pid == pid
        metrics = stage["model_worker"]
        assert metrics["exitcode"] == 0 and metrics["batches"] == 2
        assert metrics["input_bytes"] > 0 and metrics["result_bytes"] > 0
        assert engine._model._train is None
        _verify_prefix(reference, seed, quotes, first + rest)
        prefix, _ = _verify_prefix(reference, seed, quotes[:1], first)
        async with resident(mode, engine, prefix, RUN, 2, {}) as restored:
            again, _, _ = await restored.infer(items[1:])
            assert again == rest
        assert len(prefix) == 1

    asyncio.run(run())


def test_dead_worker_fails_closed_and_cannot_reuse_a_cursor():
    engine, _, items = example()

    async def run():
        stage = {}
        with pytest.raises((EOFError, OSError)):
            async with resident("shm", engine, {}, RUN, 1, stage) as model:
                model.process.terminate()
                await asyncio.to_thread(model.process.join, 5)
                try:
                    await model.infer(items[:1])
                finally:
                    with pytest.raises(RuntimeError, match="unavailable"):
                        await model.infer(items[:1])
        assert stage["model_worker"]["exitcode"] != 0

    asyncio.run(run())


def test_cancelled_request_discards_worker_and_does_not_hold_event_loop():
    engine, _, items = example()

    async def run():
        stage = {}
        started = asyncio.Event()
        loop = asyncio.get_running_loop()
        loop.set_default_executor(ThreadPoolExecutor(max_workers=1))

        async def owner():
            async with resident("pipe", engine, {}, RUN, 1, stage) as model:
                def blocked(inputs):
                    loop.call_soon_threadsafe(started.set)
                    # A missing reply must be interrupted by shutdown of the private peer.
                    if not model.parent.poll(6):
                        raise AssertionError("teardown queued behind blocked read")
                    return model.parent.recv_bytes()

                model._exchange = blocked
                await model.infer(items)

        async with asyncio.timeout(30):
            task = asyncio.create_task(owner())
            await started.wait()
            task.cancel()
            with pytest.raises(asyncio.CancelledError) as exc:
                await task
            assert isinstance(exc.value.__cause__, (EOFError, OSError))
        assert stage["model_worker"]["exitcode"] != 0

    asyncio.run(run())


def test_repeated_cancellation_waits_for_spawn_or_reap():
    async def exercise():
        loop = asyncio.get_running_loop()
        started, release, finished = asyncio.Event(), Event(), Event()

        def operation():
            loop.call_soon_threadsafe(started.set)
            assert release.wait(5)
            finished.set()

        task = asyncio.create_task(_settled(operation))
        try:
            await started.wait()
            for _ in range(3):
                task.cancel()
                await asyncio.sleep(0)
                assert not task.done()
        finally:
            release.set()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert finished.is_set()

    asyncio.run(exercise())


def test_reject_mixed_runs_days_gaps_oversize_and_forged_responses():
    q = dict(run_id=RUN, day="2020-04-15", seq=1, code="A", value=1, revision=1)
    item = (q, "a" * 64, 0)
    for bad in ([], [item] * 9, [item, item], [(q, "", 0)]):
        with pytest.raises(ValueError):
            _validate(bad, RUN, q["day"], 1)
    fact = dict(q, input_offset=1, source_digest=item[1])
    for key, value in [("run_id", "x"), ("day", "2020-04-16"), ("seq", 2), ("seq", True)]:
        with pytest.raises(ValueError):
            _validate([(dict(q, **{key: value}), item[1], 0)], RUN, q["day"], 1)
    for bad in [[], [fact, fact], [dict(fact, source_digest="f" * 64)], [dict(fact, code="B")]]:
        with pytest.raises(ValueError):
            _check_reply([item], bad)


def test_cli_keeps_old_defaults_and_caps_aggregate_sample_memory():
    assert (options([]).model, options([]).runs) == ("thread", 2)
    assert options(["--restore"]).runs == 1
    assert options(["--runs", "8", "--model", "shm"]).runs == 8
    for args in [["--runs", "1"], ["--model", "unknown"], ["--restore", "--runs", "4"],
                 ["--runs", "8", "--interval-ms", "20"]]:
        with pytest.raises(SystemExit):
            options(args)
