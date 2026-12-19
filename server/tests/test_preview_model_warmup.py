"""Isolated pre-ready warmup never consumes the live run or advances its cursor."""
from __future__ import annotations

import asyncio
from copy import deepcopy
import os

import pytest

from benchmarks import preview_model_process as workers
from benchmarks.preview_commit import _verify_prefix
from benchmarks.preview_stream import _encode
from benchmarks.preview_vector import VectorPreview
from test_p4_batch_limit import _revisions
from test_preview_model_process import RUN, example


@pytest.mark.parametrize("refit", [False, True])
def test_synthetic_batches_do_not_touch_live_session_or_results(monkeypatch, refit):
    engine, seed, initial = example()
    if refit:
        engine._model.refit_interval = 1
    items = _revisions(seed, initial)
    infer = workers._infer
    reference = VectorPreview(deepcopy(engine), batch_limit=16)
    expected = infer(reference, {}, items[:16])[0]
    sizes = []
    cursor = engine._base.model_session.last_index

    def checked(trial, arrived, group):
        assert trial.engine is not engine and trial.engine._base is not engine._base
        assert trial.engine._model is not engine._model
        assert all(quote["run_id"] != RUN for quote, _, _ in group)
        if not sizes:
            assert not arrived
        sizes.append(len(group))
        return infer(trial, arrived, group)

    monkeypatch.setattr(workers, "_infer", checked)
    stats = workers._warm_vector(engine)
    assert sizes == stats["warmup_batches"] == [8, 16]
    assert stats["warmup_fit_reused"] is refit
    assert engine._base.model_session.last_index == cursor
    assert engine.fit_hits == 0
    if refit:
        train = engine._model._train
        assert train.equals(engine._base.features.tail(engine._model.training_window))
        assert train.index.max().date() < engine.day
    else:
        assert engine._model._train is None
    results = infer(VectorPreview(engine, batch_limit=16), {}, items[:16])[0]
    assert _encode(results) == _encode(expected)


def test_ready_proves_warmup_and_recovery_starts_at_verified_prefix():
    engine, seed, initial = example()
    items = _revisions(seed, initial)
    quotes = [quote for quote, _, _ in items]

    async def check():
        control, restored = {}, {}
        config = dict(vector=True, batch_limit=16)
        async with workers.resident("pipe", engine, {}, RUN, 1, control, **config) as worker:
            first, _, _ = await worker.infer(items[:16])
            following, _, _ = await worker.infer(items[16:32])
        assert not control["model_worker"]["warmup_enabled"]
        assert "warmup_ms" not in control["model_worker"]
        prefix, _ = _verify_prefix(deepcopy(engine), seed, quotes[:16], first)
        original = deepcopy(prefix)
        async with workers.resident("shm", engine, prefix, RUN, 17, restored, warmup=True, **config) as worker:
            metrics = restored["model_worker"]
            assert metrics["warmup_enabled"] and metrics["pid"] != os.getpid()
            assert 0 < metrics["warmup_ms"] <= metrics["startup_ms"]
            assert metrics["warmup_cpu_s"] >= 0
            assert metrics["warmup_batches"] == [8, 16]
            assert len(metrics["warmup_gc_collections"]) == 3 and min(metrics["warmup_gc_collections"]) >= 0
            assert metrics["batches"] == worker.fallback_count == 0
            assert worker.cursor == 17
            replayed, _, _ = await worker.infer(items[16:32])
        assert metrics["batches"] == 1 and metrics["exitcode"] == 0
        assert prefix == original and _encode(replayed) == _encode(following)
        _verify_prefix(engine, seed, quotes[:32], first + replayed)

    asyncio.run(check())


@pytest.mark.parametrize("mode,vector,limit", [("pipe", False, 8), ("thread", True, 16),
                                             ("shm", True, 8), ("shm", True, 32)])
def test_only_isolated_vector_16_can_warm_up(mode, vector, limit):
    async def check():
        with pytest.raises(ValueError):
            async with workers.resident(mode, None, {}, RUN, 1, {}, vector=vector, batch_limit=limit, warmup=True):
                pytest.fail("unsupported warmup admitted")

    asyncio.run(check())
