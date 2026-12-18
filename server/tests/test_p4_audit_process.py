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


def test_incremental_receipts_cover_the_prefix_and_do_not_replace_finish():
    n = audit.PAGE + 3
    engine, seed, quotes, facts = workload(n)
    proof = final_digest(facts)
    with audit.ScalarAudit(engine, seed, n) as worker:
        for i, (quote, fact) in enumerate(zip(quotes, facts, strict=True), 1):
            worker.submit(quote, fact)
            if i in (audit.PAGE, n):
                assert worker.confirm_page(final_digest(facts[:i])) == i
                assert not worker.finished
        stats = worker.finish(proof)
    assert stats["pages"] == 2 and stats["rows"] == n
    assert stats["digest"] == proof and stats["exitcode"] == 0
    with pytest.raises(RuntimeError, match="unavailable"):
        worker.confirm_page(proof)


def test_incremental_receipt_rejects_digest_of_just_the_last_page():
    n = audit.PAGE + 1
    engine, seed, quotes, facts = workload(n)
    with pytest.raises(ValueError, match="page proof mismatch"):
        with audit.ScalarAudit(engine, seed, n) as worker:
            for quote, fact in zip(quotes, facts, strict=True):
                worker.submit(quote, fact)
            # The legacy path acknowledged the first page automatically.
            worker.confirm_page(final_digest(facts[-1:]))
    assert worker.checked == audit.PAGE and not worker.finished


def test_bad_last_row_never_gets_a_page_receipt():
    engine, seed, quotes, facts = workload(4)
    facts[-1]["source_digest"] = "e" * 64
    with pytest.raises(ValueError, match="failed after 3 rows"):
        with audit.ScalarAudit(engine, seed, 4) as worker:
            for quote, fact in zip(quotes, facts, strict=True):
                worker.submit(quote, fact)
            worker.confirm_page(final_digest(facts))
    assert worker.checked == 0 and not worker.finished


@pytest.mark.parametrize("reply", [
    ("checked", 1), ("checked", 1, "0" * 64, 2), ("closed", 1, "0" * 64),
    ("checked", True, "0" * 64), ("checked", 2, "0" * 64), ("checked", 0, "0" * 64),
    ("checked", 1, "z" * 64), ("checked", 1, "0" * 63), ("checked", 1, None),
])
def test_bad_page_acknowledgements_poison_the_worker(monkeypatch, reply):
    engine, seed, _ = example()
    worker = audit.ScalarAudit(engine, seed, 1)
    try:
        worker.ready = True
        monkeypatch.setattr(worker.channel, "send", lambda page: None)
        monkeypatch.setattr(worker, "_receive", lambda timeout: reply)
        worker.submit({}, {})
        with pytest.raises(ValueError, match="acknowledgement"):
            worker.confirm_page("0" * 64)
        assert worker.checked == 0 and not worker.finished
        with pytest.raises(RuntimeError, match="unavailable"):
            worker.submit({}, {})
        with pytest.raises(RuntimeError, match="unavailable"):
            worker.finish("0" * 64)
    finally:
        worker._close()


@pytest.mark.parametrize("fault", ["partial", "duplicate", "cancel", "timeout", "final"])
def test_receipt_protocol_fails_closed(monkeypatch, fault):
    engine, seed, quotes, facts = workload(4)
    proof, stop = final_digest(facts), Event()
    error = {"cancel": InterruptedError, "timeout": TimeoutError}.get(fault, ValueError)
    with pytest.raises(error):
        with audit.ScalarAudit(engine, seed, len(facts), stop) as worker:
            pid = worker.process.pid
            worker.submit(quotes[0], facts[0])
            if fault != "partial":
                for quote, fact in zip(quotes[1:], facts[1:], strict=True):
                    worker.submit(quote, fact)
            if fault == "cancel":
                stop.set()
            if fault == "timeout":
                monkeypatch.setattr(audit, "_PAGE_TIMEOUT", 0)
            worker.confirm_page(proof)
            if fault == "duplicate":
                worker.confirm_page(proof)
            if fault == "final":
                worker.finish("0" * 64)
    assert not worker.finished and pid not in {p.pid for p in mp.active_children()}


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
