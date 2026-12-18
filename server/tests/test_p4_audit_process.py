from __future__ import annotations

from copy import deepcopy
from hashlib import sha256
import json
import multiprocessing as mp
import os
from threading import Event

import pytest

from benchmarks import p4_audit_process as audit
from benchmarks.p4_partitioned import QuotePlan
from benchmarks.preview_batch import BatchPreview
from benchmarks.preview_commit import _infer
from benchmarks.preview_result_service import final_digest
from benchmarks.preview_stream import _encode
from test_preview_model_process import example


def workload(n):
    engine, seed, items = example()
    plan = QuotePlan([q for q, _, _ in items], n)
    chain = sha256(_encode(seed)).digest()
    model = BatchPreview(deepcopy(engine))
    arrived, facts = {}, []
    for start in range(0, n, 8):
        batch = []
        for quote in plan[start:start + 8]:
            chain = sha256(chain + _encode(quote)).digest()
            batch.append((quote, chain.hex(), 0))
        facts.extend(_infer(model, arrived, batch)[0])
    return engine, seed, list(plan), facts


def test_real_scalar_process_checks_all_pages_against_private_history():
    engine, seed, quotes, facts = workload(103)
    proof = final_digest(facts)
    with audit.ScalarAudit(engine, seed, 103, Event()) as worker:
        for quote, fact in zip(quotes, facts, strict=True):
            worker.submit(quote, fact)
        stats = worker.finish(proof)
        with pytest.raises(RuntimeError):
            worker.finish(proof)
    assert stats["pid"] != os.getpid() and stats["exitcode"] == 0
    assert stats["rows"] == 103 and stats["pages"] == 2 and stats["digest"] == proof
    assert 0 < stats["startup_ms"] < stats["elapsed_ms"] and stats["cpu_s"] >= 0
    assert "peak_rss_kib" in stats and json.dumps(stats, allow_nan=False)
    assert engine._model._train is None
    with pytest.raises(RuntimeError, match="reuse"):
        with worker:
            pass


@pytest.mark.parametrize("fault", ["source_digest", "state", "features", "seq", "proof"])
def test_reject_corruption_even_if_parent_hashes_the_corrupt_rows(fault):
    engine, seed, quotes, facts = workload(4)
    if fault == "source_digest":
        facts[-1][fault] = "e" * 64
    elif fault == "state":
        facts[-1][fault] = None
    elif fault == "features":
        facts[-1][fault]["market_return"] += 1
    elif fault == "seq":
        quotes[-1]["seq"] += 1
    proof = "a" * 64 if fault == "proof" else final_digest(facts)
    with pytest.raises(ValueError, match="scalar audit"):
        with audit.ScalarAudit(engine, seed, 4) as worker:
            pid = worker.process.pid
            for q, fact in zip(quotes, facts, strict=True):
                worker.submit(q, fact)
            worker.finish(proof)
    assert pid not in {p.pid for p in mp.active_children()}


@pytest.mark.parametrize("fault,error", [
    ("cancel", InterruptedError), ("timeout", TimeoutError), ("missing", ValueError),
    ("extra", ValueError), ("unfinished", RuntimeError), ("crash", (EOFError, OSError)),
])
def test_cancellation_short_reads_and_worker_failure_reap_child(monkeypatch, fault, error):
    engine, seed, quotes, facts = workload(4)
    stop = Event()
    with pytest.raises(error):
        with audit.ScalarAudit(engine, seed, 4, stop) as worker:
            pid = worker.process.pid
            for q, fact in zip(quotes[:-1], facts[:-1], strict=True):
                worker.submit(q, fact)
            if fault != "missing":
                worker.submit(quotes[-1], facts[-1])
            if fault == "cancel":
                stop.set()
            elif fault == "timeout":
                monkeypatch.setattr(audit, "_PAGE_TIMEOUT", 0)
            elif fault == "extra":
                worker.submit(quotes[-1], facts[-1])
            elif fault == "crash":
                worker.process.terminate()
                worker.process.join(5)
            if fault != "unfinished":
                worker.finish(final_digest(facts))
    assert pid not in {p.pid for p in mp.active_children()}


def test_future_or_cancelled_audit_never_starts_a_worker():
    engine, seed, _ = example()
    for count in (0, -1, True, 1.0):
        with pytest.raises(ValueError):
            audit.ScalarAudit(engine, seed, count)
    with pytest.raises(ValueError, match="future"):
        audit.ScalarAudit(engine, dict(seed, history=[{"date": seed["day"]}]), 1)
    event = Event()
    event.set()
    with pytest.raises(InterruptedError):
        with audit.ScalarAudit(engine, seed, 1, event):
            pytest.fail("cancelled audit started")
