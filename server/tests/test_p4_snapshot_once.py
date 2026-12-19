from __future__ import annotations

import asyncio
from contextlib import ExitStack, closing, contextmanager
from hashlib import sha256
import json
import os
import sqlite3
from threading import Event
from time import perf_counter

import pytest

from benchmarks.asset_ticks import partition_for
from benchmarks.journal_lane import JournalLane
from benchmarks.p4_commit_process import authority
from benchmarks.p4_decision import DecisionLedger
from benchmarks.p4_realtime import audit_stream
from benchmarks.p4_spool import Spool
from benchmarks.p4_stream_proof import DeliveryProof
from benchmarks.p4_stream_trace import snapshot_root, verify_delivery
from benchmarks.preview_journal import Journal
from benchmarks.preview_result_service import LeaseLost, final_digest
from benchmarks.preview_stream import _encode
from test_p4_decision import CONTRACT, evidence
from test_p4_stream_proof import receive


@contextmanager
def fenced(root):
    seed, plan, facts, windows = evidence(4)
    run, digest = seed["run_id"], final_digest(facts)
    with (closing(Journal(root / "j", run, CONTRACT, create=True)) as journal,
          DecisionLedger(journal, CONTRACT, seed, plan, create=True) as writer):
        lease = writer.acquire("owner")
        writer.decide(lease, facts, windows)
        binding = writer.open_snapshot("owner", 1, digest, 4)
        first, second = root / f"{run}.1.delivery.jsonl", root / f"{run}.1.audit.jsonl"
        first.write_bytes(b"delivery\n")
        second.write_bytes(b"audit\n")
        token = snapshot_root(binding, sha256(first.read_bytes()).hexdigest(), sha256(second.read_bytes()).hexdigest())
        yield writer, ("owner", 1, digest, 4, root, token), first, second


def test_exact_lease_renewals_do_not_invalidate_snapshot_or_rescan(tmp_path, monkeypatch):
    with fenced(tmp_path) as (writer, args, _, _):
        monkeypatch.setattr(writer, "_audit", lambda *a, **kw: pytest.fail("unexpected second payload scan"))
        for _ in range(3):
            writer.renew("owner", 1)
        with pytest.raises(ValueError, match="receipt root"):
            writer.finalize("owner", 1, args[2], count=4)
        assert writer.finalize_snapshot(*args) == args[2]
        assert writer.read_final().items[0]["final_digest"] == args[2]
        with pytest.raises(ValueError, match="outstanding"):
            writer.finalize_snapshot(*args)


@pytest.mark.parametrize("fault", ["external", "local", "rollback", "schema", "temp", "outbox", "cursor",
                                  "digest", "epoch", "owner", "root", "audit", "delivery"])
def test_changed_snapshot_cannot_publish(tmp_path, fault):
    with fenced(tmp_path) as (writer, args, manifest, audit):
        db = writer.journal._db
        sql = "UPDATE decision_outbox SET receipt=x'22' WHERE seq=2"
        if fault == "external":
            with closing(sqlite3.connect(tmp_path / "j", isolation_level=None)) as other:
                other.execute(sql)
        elif fault == "local":
            db.execute(sql)
        elif fault == "rollback":
            db.execute("BEGIN")
            db.execute(sql)
            db.rollback()
        elif fault == "schema":
            db.execute("CREATE TABLE changed(k)")
        elif fault == "temp":
            db.execute("CREATE TEMP TABLE changed(k)")
        elif fault == "outbox":
            db.execute("DELETE FROM decision_outbox WHERE seq=1")
        elif fault == "cursor":
            writer.cursor.positions[0] += 1
        elif fault == "digest":
            args = (*args[:2], "1" * 64, *args[3:])
        elif fault == "owner":
            args = ("other", *args[1:])
        elif fault == "epoch":
            args = (args[0], 2, *args[2:])
        elif fault == "root":
            args = (*args[:-1], "0" * 64)
        else:
            with (manifest if fault == "delivery" else audit).open("ab") as stream:
                stream.write(b"extra\n")
        writer.renew("owner", 1)
        with pytest.raises(ValueError):
            writer.finalize_snapshot(*args)
        assert not writer.read_final().items and writer.snapshot_root is None


def test_expiry_inside_final_transaction_rolls_back(tmp_path, monkeypatch):
    with fenced(tmp_path) as (writer, args, _, _):
        now = iter((1, 2**62))
        monkeypatch.setattr(writer, "_now", lambda _: next(now))
        with pytest.raises(LeaseLost):
            writer.finalize_snapshot(*args)
        assert not writer.read_final().items and writer.snapshot_root is None


@pytest.mark.parametrize("restore", [False, True])
def test_verified_snapshot_is_fenced_only_in_final_epoch(tmp_path, restore):
    split = 4 if restore else None
    cuts = (0, split, 8) if restore else (0, 8)
    seed, plan, facts, windows = evidence(8, duplicate_at=split)
    run = seed["run_id"]

    async def exercise():
        with ExitStack() as stack, Spool(range(7)) as spool:
            delivery = DeliveryProof(stack, run, CONTRACT, 7, wal=True, once=True)
            for start, end in zip(cuts, cuts[1:]):
                stage = dict(savepoint="saved", checkpoints=dict(completed=1, failed=0))
                async with JournalLane(False) as lane:
                    with authority(tmp_path / "j", CONTRACT, seed, plan, create=not start,
                                   start=start, end=end, duplicate_at=split, lane=lane, stage=stage) as (service, lease):
                        assert service.prefix() == facts[:start]
                        epoch = lease.epoch
                        service.append_verified(lease.owner, epoch, facts[start:end], windows[start:end])
                        targets = dict.fromkeys(range(7), 2)
                        for row in facts[:end]:
                            targets[row["kafka_partition"]] += 1
                        if restore:
                            targets[partition_for(plan[0]["code"], 7)] += 1
                            if start:
                                targets[partition_for(plan[-1]["code"], 7)] += 1
                        for row in facts[start:end]:
                            spool.positions[row["seq"]] = row["kafka_partition"], row["kafka_offset"]
                        digest = final_digest(facts[:end])
                        proof = dict(rows=end, digest=digest, pages=1, pid=os.getpid() + 1, exitcode=0)
                        trace = tmp_path / f"{run}.{epoch}.audit.jsonl"
                        trace.write_bytes(_encode(dict(run=run, contract=CONTRACT, epoch=epoch, pid=proof["pid"],
                                                       rows=end, visible=end, digest=digest)) + b"\n")
                        stage.update(epoch=epoch, input_target=targets, input_committed=targets.copy(),
                                     incremental=dict(proof, replayed=start, progress_file=trace.name,
                                                      started_at=perf_counter()))
                        delivery.begin(stage, start, end)
                        await receive(service, delivery, spool, plan, start, end, epoch)
                        if end == len(plan):
                            stage["seal_start"] = perf_counter()
                            await delivery.fence(service, lease, stage, proof)
                            with pytest.raises(ValueError, match="incomplete"):
                                service.finalize(lease.owner, epoch, digest, count=end)
                        result, business, _ = audit_stream("base", service, spool, None, seed, plan, end,
                                                            stage, Event(), "process", proof, False, tmp_path, delivery)
                        assert result == digest
                        if end == len(plan):
                            service.renew(lease.owner, epoch)
                            service.finalize(lease.owner, epoch, digest, count=end)
                            assert service.read_final().items[0]["final_digest"] == digest
                        else:
                            assert not service.read_final().items
                summary = dict(run=run, contract=CONTRACT, planned=8, result_sha256=business, final_sha256=digest)
                assert verify_delivery(tmp_path, summary, stage, wal=True, once=True)
                if end == len(plan):
                    assert not verify_delivery(tmp_path, summary, stage, wal=True)
                    archived = json.loads(json.dumps(stage))
                    assert verify_delivery(tmp_path, summary, archived, wal=True, once=True)
                    archived["stream_proof"]["fence"]["binding"]["positions"][1] += 1
                    assert not verify_delivery(tmp_path, summary, archived, wal=True, once=True)
                else:
                    assert "snapshot_root" not in stage["decision_worker"]

    asyncio.run(exercise())


@pytest.mark.parametrize("change", ["new-outbox", "late-source", "extra-receipt"])
def test_post_scan_append_never_authorizes_final(tmp_path, change):
    with fenced(tmp_path) as (writer, args, _, audit):
        if change == "extra-receipt":
            with audit.open("ab") as f:
                f.write(b'{"rows":5}\n')
        elif change == "late-source":
            writer.cursor.positions[-1] += 1
        else:
            with closing(sqlite3.connect(tmp_path / "j", isolation_level=None)) as db:
                db.execute("INSERT INTO decision_outbox "
                           "SELECT 5,?,epoch,partition_id,source_offset+100,receipt "
                           "FROM decision_outbox WHERE seq=4", ("f"*64,))
        with pytest.raises(ValueError):
            writer.finalize_snapshot(*args)
        assert not writer.read_final().items and writer.snapshot_root is None


def test_journal_append_after_fence_blocks_final(tmp_path):
    with fenced(tmp_path) as (writer, args, _, _):
        with closing(sqlite3.connect(tmp_path / "j", isolation_level=None)) as other:
            other.execute("INSERT INTO previews SELECT 5, day, code, revision+100, payload "
                          "FROM previews WHERE seq=4")
        with pytest.raises(ValueError, match="snapshot changed"):
            writer.finalize_snapshot(*args)
        assert not writer.read_final().items


def test_reopen_rebuilds_identical_content_but_invalidates_previous_lease_proof(tmp_path):
    seed, plan, facts, windows = evidence(4)
    run, digest = seed["run_id"], final_digest(facts)
    binding = None
    for epoch in (1, 2):
        with (closing(Journal(tmp_path / "j", run, CONTRACT, create=epoch == 1)) as journal,
              DecisionLedger(journal, CONTRACT, seed, plan, create=epoch == 1) as writer):
            lease = writer.acquire("writer")
            assert lease.epoch == epoch
            assert writer.decide(lease, facts, windows) == (4 if epoch == 1 else 0)
            raw = writer.open_snapshot(lease.owner, epoch, digest, 4)
            content = json.loads(raw)
            assert content.pop("epoch") == epoch
            if epoch == 1:
                binding = content
                previous = snapshot_root(raw, "a" * 64, "b" * 64)
                writer.release(lease.owner, epoch)
                continue
            assert content == binding
            assert snapshot_root(raw, "a" * 64, "b" * 64) != previous
            with pytest.raises(LeaseLost):
                writer.finalize_snapshot("writer", 1, digest, 4, tmp_path, previous)
            assert not writer.read_final().items
