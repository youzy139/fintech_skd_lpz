from __future__ import annotations

from hashlib import sha256
from threading import Event
from types import SimpleNamespace

import pytest

from benchmarks import p4_realtime as rt
from benchmarks.p4_spool import Spool
from benchmarks.preview_journal import Journal
from benchmarks.preview_result_service import PreviewResultService, final_digest
from benchmarks.preview_stream import _encode
from test_p4_audit_process import workload


def test_parallel_audit_is_explicit_and_recovery_does_not_prime():
    assert rt.options([]).audit == "thread" and not rt.options([]).prime
    assert rt.options(["--storage", "stream", "--audit", "process", "--restore"]).restore
    for args in (["--audit", "process"], ["--prime", "--restore"], ["--audit", "off"]):
        with pytest.raises(SystemExit):
            rt.options(args)


def test_scalar_process_matches_thread_on_durable_snapshot(tmp_path, monkeypatch):
    engine, seed, quotes, facts = workload(103)
    run, contract = seed["run_id"], "b" * 64
    journal = Journal(tmp_path / "trial.sqlite", run, contract, create=True)
    try:
        with PreviewResultService(journal, run, contract, lease_ttl_ms=15000) as service, Spool([0]) as spool:
            lease = service.acquire("writer")
            for seq, fact in enumerate(facts, 1):
                # Match the Flink input contract applied before Journal admission.
                count = fact["features"]["sample_count"]
                assert int(count) == count
                fact["features"] = dict(fact["features"], sample_count=int(count))
                fact.update(kafka_partition=0, kafka_offset=seq)
                spool.positions[seq] = 0, seq
                spool.visible.append(sha256(_encode(fact)).digest())
            assert service.append_preview(lease.owner, lease.epoch, facts) == 103
            pages = []

            def read(base, run_id, kind, cursor):
                assert run_id == run and kind == "PREVIEW"
                pages.append(cursor)
                result = service.read(after=cursor, limit=100)
                return dict(items=result.items, done=result.done, next_cursor=result.next_cursor)

            monkeypatch.setattr(rt, "page", read)
            args = ("test", service, spool, engine, seed, quotes, len(facts))
            expected = rt.audit_stream(*args, {})
            stage = {}
            assert rt.audit_stream(*args, stage, Event(), "process") == expected
            assert stage["audit_worker"]["digest"] == expected[0] == final_digest(facts)
            assert stage["audit_worker"]["pages"] == 2 and pages == [0, 100, 0, 100]
            assert not service.read_final().items
    finally:
        journal.close()


@pytest.mark.parametrize("fault", ["row", "digest", "exitcode", "cancel"])
def test_invalid_proof_never_returns_a_publishable_digest(monkeypatch, fault):
    cancel = Event()
    row = dict(day="2020-04-15", seq=1, code="A", features={}, state=None, alerts=[],
               kafka_partition=0, kafka_offset=1)
    service = SimpleNamespace(contract="bound", journal=SimpleNamespace(iter_verified=lambda: (x for x in [row])))
    spool = SimpleNamespace(visible=[sha256(_encode(row)).digest()], positions={1: (0, 1)})
    item = dict(run_id="r", kind="PREVIEW", seq=1, source_seq=1, contract="bound", payload=row)
    monkeypatch.setattr(rt, "page", lambda *args: dict(items=[item], next_cursor=1, done=True))

    class Faulty:
        def __init__(self, *args):
            pass

        def __enter__(self):
            return self

        def submit(self, quote, fact):
            assert fact == row

        def finish(self, digest):
            if fault == "cancel":
                cancel.set()
            return dict(pid=123456789, rows=0 if fault == "row" else 1,
                        digest="bad" if fault == "digest" else digest, exitcode=int(fault == "exitcode"))

        def __exit__(self, *exc):
            pass

    monkeypatch.setattr(rt, "ScalarAudit", Faulty)
    stage = {}
    with pytest.raises(InterruptedError if fault == "cancel" else ValueError):
        rt.audit_stream("test", service, spool, None, {"run_id": "r"}, [{}], 1, stage, cancel, "process")
    assert "audit_digest" not in stage
