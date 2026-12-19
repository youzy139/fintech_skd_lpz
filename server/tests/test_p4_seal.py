from __future__ import annotations

from contextlib import closing, contextmanager, nullcontext
from dataclasses import asdict
from hashlib import sha256
import os
import sqlite3
from threading import Event
from time import perf_counter

import pytest

from benchmarks import p4_realtime as rt, p4_seal as seal
from benchmarks.p4_commit_process import authority
from benchmarks.p4_decision import DecisionLedger, DecisionReader
from benchmarks.p4_spool import Spool
from benchmarks.preview_journal import Journal
from benchmarks.preview_result_service import LeaseLost, final_digest
from benchmarks.preview_stream import _encode
from test_p4_decision import CONTRACT, evidence


@contextmanager
def writer(path, *, create=True, n=8):
    seed, plan, facts, windows = evidence(n)
    with (closing(Journal(path, seed["run_id"], CONTRACT, create=create)) as journal,
          DecisionLedger(journal, CONTRACT, seed, plan, create=create, seal_pipeline=True) as ledger):
        lease = ledger.acquire("owner")
        yield ledger, lease, facts, windows


def test_seal_happy_path_never_rescans_bound_writer(tmp_path, monkeypatch):
    with writer(tmp_path / "j") as (ledger, lease, facts, windows):
        seal = ledger.finalize
        args = lease.owner, lease.epoch
        monkeypatch.setattr(ledger, "_audit", lambda *_: pytest.fail("second full scan"))
        assert ledger.decide(lease, facts[:4], windows[:4]) == 4
        assert ledger.decide(lease, facts[:4], windows[:4]) == 0
        ledger.renew(*args)
        assert ledger.decide(lease, facts[2:], windows[2:]) == 4
        with pytest.raises(ValueError, match="manifest"):
            seal(*args, "a" * 64, count=8)
        with pytest.raises(LeaseLost):
            seal(*args, final_digest(facts), count=8, now_ms=lease.expires_at_ms + 5000)
        assert not ledger.read_final().items
        for _ in range(2):
            assert seal(*args, final_digest(facts), count=8) == final_digest(facts)
        assert ledger.seal_mode == "incremental"
        assert ledger.read_final().items[0]["payload"] == facts[-1]


@pytest.mark.parametrize("external", [False, True])
@pytest.mark.parametrize("sql", ["DELETE FROM decision_outbox WHERE seq=3",
                                 "UPDATE service_checks SET digest=x'ff' WHERE seq=1",
                                 "UPDATE previews SET payload=x'7b7d' WHERE seq=3"])
def test_changes_before_final_force_full_check_and_reject_damage(tmp_path, external, sql):
    path = tmp_path / "j"
    with writer(path) as (ledger, lease, facts, windows):
        ledger.decide(lease, facts[:4], windows[:4])
        if external:
            with closing(sqlite3.connect(path)) as db, db:
                db.execute(sql)
        else:
            ledger.journal._db.execute(sql)
        ledger.renew(lease.owner, lease.epoch)
        ledger.decide(lease, facts[4:], windows[4:])
        with pytest.raises(ValueError):
            ledger.finalize(lease.owner, lease.epoch, final_digest(facts), count=8)
        assert not ledger.read_final().items


def test_rollback_does_not_advance_manifest(tmp_path):
    with writer(tmp_path / "j") as (ledger, lease, facts, windows):
        db = ledger.journal._db
        db.execute("""CREATE TRIGGER lost BEFORE INSERT ON decision_outbox WHEN NEW.seq=3
                   BEGIN SELECT RAISE(ABORT,'busy'); END""")
        with pytest.raises(sqlite3.IntegrityError):
            ledger.decide(lease, facts, windows)
        assert ledger.cursor.seq == ledger.manifest.count == 0
        db.execute("DROP TRIGGER lost")
        ledger.decide(lease, facts, windows)
        assert ledger.finalize(lease.owner, lease.epoch, final_digest(facts), count=8) == final_digest(facts)
        assert ledger.seal_mode == "rescan"


def test_two_leases_rebuild_snapshot_and_preserve_duplicate_partition(tmp_path):
    seed, plan, facts, windows = evidence(8, duplicate_at=4)
    for start, end in ((0, 4), (4, 8)):
        stage = {}
        with authority(tmp_path / "j", CONTRACT, seed, plan, create=not start, start=start, end=end,
                       duplicate_at=4, lane=None, stage=stage, seal_pipeline=True) as (service, lease):
            service.renew(lease.owner, lease.epoch)
            assert service.append_verified(lease.owner, lease.epoch, facts[start:end], windows[start:end])[0] == 4
            if start:
                service.finalize(lease.owner, lease.epoch, final_digest(facts), count=end)
                assert service.read_final().items[0]["payload"] == facts[-1]
        proof = stage["decision_worker"]
        assert proof["seal_mode"] == ("incremental" if start else "unsealed")
        assert proof["exitcode"] == 0
        for timing in proof["write_profile"].values():
            assert timing["n"] == 1 and 0 <= timing["mean"] == timing["p95"] == timing["max"]


def test_paired_pages_match_legacy_and_reject_stale_or_extra_evidence(tmp_path, monkeypatch):
    with writer(tmp_path / "j", n=103) as (ledger, lease, facts, windows), Spool(range(7)) as spool:
        for start in (0, 64):
            ledger.decide(lease, facts[start:start + 64], windows[start:start + 64])
        reader = DecisionReader(ledger.journal, ledger.run, CONTRACT)
        monkeypatch.setattr(seal, "page_session", lambda _: nullcontext("session"))
        requests = []

        def read(base, run, kind, after, *, fast=False, session=None):
            assert run == ledger.run and fast == (session == "session")
            requests.append((kind, after, fast))
            return asdict(reader.read(after=after, kind=kind, limit=100))

        trace = tmp_path / f"{ledger.run}.1.audit.jsonl"
        proof = dict(rows=103, pages=2, pid=os.getpid() + 1, digest=final_digest(facts), exitcode=0)
        info = dict(proof, started_at=perf_counter(), progress_file=trace.name)
        lines = []
        for after in (0, 100):
            for item in reader.read(after=after, kind="COMMITTED", limit=100).items:
                row = item["payload"]
                spool.positions[item["seq"]] = row["kafka_partition"], row["kafka_offset"]
                spool.visible.append(sha256(_encode(row)).digest())
                spool.decisions.append(sha256(_encode(item)).digest())
            stop = min(after + 100, 103)
            lines.append(_encode(dict(run=ledger.run, contract=CONTRACT, epoch=1, pid=proof["pid"],
                                      rows=stop, visible=103, digest=final_digest(facts[:stop]),
                                      checked_at=perf_counter())) + b"\n")
        trace.write_bytes(b"".join(lines))
        monkeypatch.setattr(rt, "page", read)
        monkeypatch.setattr(seal, "page", read)
        args = "base", reader, spool, None, ledger.seed, ledger.plan, 103
        stage = dict(epoch=1, incremental=info, decision_worker={})
        legacy = rt.audit_stream(*args, stage, Event(), "process", proof)
        actual = rt.audit_stream(*args, stage, Event(), "process", proof, True, tmp_path)
        assert actual == legacy and actual[0] == proof["digest"]
        assert requests[-4:] == [(kind, i, True) for i in (0, 100) for kind in ("PREVIEW", "COMMITTED")]
        assert stage["seal_pipeline"]["manifest_sha256"] == sha256(trace.read_bytes()).hexdigest()
        assert sum(stage["seal_pipeline"]["partition_counts"]) == 103
        assert stage["seal_pipeline"]["partition_offsets"] == ledger.cursor.positions
        for bad in (lines[0], lines[1] + lines[0], b"".join(lines) + b"x"):
            trace.write_bytes(bad)
            with pytest.raises(ValueError, match="receipt"):
                rt.audit_stream(*args, stage, Event(), "process", proof, True, tmp_path)
        trace.write_bytes(b"".join(lines))
        cancelled = Event()
        cancelled.set()
        with pytest.raises(InterruptedError):
            rt.audit_stream(*args, stage, cancelled, "process", proof, True, tmp_path)
        spool.decisions.append(b"extra")
        with pytest.raises(ValueError, match="unconfirmed"):
            rt.audit_stream(*args, stage, Event(), "process", proof, True, tmp_path)
