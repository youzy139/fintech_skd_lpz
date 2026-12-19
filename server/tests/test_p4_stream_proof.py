from __future__ import annotations

import asyncio
from contextlib import AsyncExitStack, ExitStack, asynccontextmanager, closing
from dataclasses import asdict
from hashlib import sha256
import json
import os
from threading import Event
from time import perf_counter
from types import SimpleNamespace

import pytest
from websockets.exceptions import ConnectionClosed
from websockets.frames import Close

from benchmarks import p4_realtime as rt, p4_stream_proof as sp
from benchmarks.p4_decision import DecisionLedger, DecisionReader
from benchmarks.p4_gateway import Stream
from benchmarks.p4_spool import Spool
from benchmarks.p4_stream_trace import verify_delivery
from benchmarks.preview_journal import Journal
from benchmarks.preview_result_service import final_digest
from benchmarks.preview_stream import _encode
from test_p4_decision import CONTRACT, evidence


FLAGS = ("--storage stream --isolation process --model pipe --audit process --journal worker "
         "--business-commit --incremental-audit --split-delivery --direct-delivery").split()


def test_independent_opt_in(monkeypatch):
    assert not getattr(rt.options(FLAGS), "stream_proof", False)
    monkeypatch.setenv("MARKETLENS_P4_STREAM_PROOF", "1")
    assert rt.options(FLAGS).stream_proof
    assert rt.options(FLAGS + ["--restore"]).stream_proof
    for flags in ([], FLAGS + ["--seal-pipeline"], FLAGS + ["--provisional"]):
        with pytest.raises(SystemExit):
            rt.options(flags)
    monkeypatch.setenv("MARKETLENS_P4_STREAM_PROOF", "wal")
    assert rt.options(FLAGS + ["--restore"]).stream_proof == "wal"
    monkeypatch.setenv("MARKETLENS_P4_STREAM_PROOF", "yes")
    with pytest.raises(SystemExit):
        rt.options(FLAGS)


def socket(items):
    async def recv():
        item = next(rows)
        if isinstance(item, Exception):
            raise item
        return _encode(item)
    rows = iter(items)
    return SimpleNamespace(recv=recv)


async def receive(reader, proof, spool, plan, start, end, epoch, *, disconnect=False):
    samples = [dict(sent=0.) for _ in plan]
    stream = Stream(reader, reader, SimpleNamespace(epoch=epoch), None, plan, samples, start, end,
                    ({}, b""), None, rt.options(FLAGS), spool=spool)
    stream.delivery_proof = proof
    messages = {}
    for kind in proof.streams:
        messages[kind] = []
        for pos in range(start, end, 100):
            messages[kind].extend(reader.read(after=pos, kind=kind, limit=100).items)
    for row in plan[start:end]:
        await stream.admission.acquire()
    preview = socket(messages["PREVIEW"])
    async with AsyncExitStack() as resources:
        if disconnect:
            preview = proof.resumable("PREVIEW", socket(messages["PREVIEW"][:2] + [ConnectionClosed(None, None)]),
                                      resources, "base")
        await stream.receive_decisions(socket(messages["COMMITTED"]))
        await stream.receive(preview)
        assert stream.released == end


def exercise(root, monkeypatch, cuts=(0, 103), *, fault=None, disconnect=False, wal=False):
    seed, plan, facts, windows = evidence(cuts[-1], duplicate_at=cuts[1] if len(cuts) > 2 else None)
    run = seed["run_id"]
    phases = []
    with ExitStack() as stack, Spool(range(7)) as spool:
        delivery = sp.DeliveryProof(stack, run, CONTRACT, 7, wal=wal)
        for epoch, (start, end) in enumerate(zip(cuts, cuts[1:]), 1):
            with (closing(Journal(root / "j", run, CONTRACT, create=not start)) as journal,
                  DecisionLedger(journal, CONTRACT, seed, plan, create=not start,
                                 duplicate_at=cuts[1] if len(cuts) > 2 else None) as ledger):
                lease = ledger.acquire("owner")
                assert epoch == lease.epoch
                for i in range(start, end, 64):
                    stop = min(i + 64, end)
                    ledger.decide(lease, facts[i:stop], windows[i:stop])
                for row in facts[start:end]:
                    spool.positions[row["seq"]] = row["kafka_partition"], row["kafka_offset"]
                reader = DecisionReader(journal, run, CONTRACT)
                reader.lease = lease
                requests = []

                def page(base, run, kind, after):
                    assert not wal, "unexpected post-barrier HTTP result scan"
                    requests.append((kind, after))
                    result = asdict(reader.read(after=after, kind=kind, limit=100))
                    if fault == "http":
                        result["items"][0]["payload"]["code"] = "wrong"
                    return result

                @asynccontextmanager
                async def resume(base, path):
                    assert path == f"/ws/{run}?kind=PREVIEW&after=2"
                    yield socket(reader.read(after=2, limit=100).items)

                monkeypatch.setattr(rt, "page", page)
                monkeypatch.setattr(sp, "connect", resume)
                trace = root / f"{run}.{epoch}.audit.jsonl"
                proof = dict(rows=end, pages=(end + 99) // 100, pid=os.getpid() + 1,
                             digest=final_digest(facts[:end]), exitcode=0)
                info = dict(proof, replayed=start, started_at=perf_counter(), progress_file=trace.name)
                targets = {i: pos + 2 for i, pos in enumerate(ledger.cursor.positions)}
                stage = dict(epoch=epoch, incremental=info, decision_worker=dict(positions=ledger.cursor.positions),
                             savepoint="s", checkpoints=dict(completed=1, failed=0),
                             input_target=targets, input_committed=targets.copy())
                phases.append(stage)
                delivery.begin(stage, start, end)
                asyncio.run(receive(reader, delivery, spool, plan, start, end, epoch, disconnect=disconnect))
                lines = []
                for after in range(0, end, 100):
                    stop = min(after + 100, end)
                    lines.append(_encode(dict(run=run, contract=CONTRACT, epoch=epoch, pid=proof["pid"],
                                              rows=stop, visible=end, digest=final_digest(facts[:stop]),
                                              checked_at=perf_counter())) + b"\n")
                trace.write_bytes(b"".join(lines))
                if fault == "receipt":
                    trace.write_bytes(b"".join(lines[1:]))
                elif fault == "offset":
                    stage["input_committed"][0] += 1
                elif fault == "outbox":
                    journal._db.execute("DELETE FROM decision_outbox WHERE seq=3")
                elif fault == "receipt_bytes":
                    journal._db.execute("UPDATE decision_outbox SET receipt=x'aa' WHERE seq=1")
                elif fault == "progress":
                    journal._db.execute("UPDATE progress SET digest=x'11'")
                elif fault == "chain":
                    journal._db.execute("UPDATE service_checks SET digest=x'11' WHERE seq=5")
                elif fault == "expired":
                    journal._db.execute("UPDATE service_state SET expires=1")
                elif fault == "stale":
                    journal._db.execute("UPDATE service_state SET epoch=3")
                elif fault == "checkpoint":
                    stage["checkpoints"]["failed"] += 1
                elif fault == "ws":
                    spool.decisions = [b"?" for _ in plan]
                elif fault == "payload":
                    delivery.streams["COMMITTED"].digest.update(b"mutated")
                elif fault == "missing":
                    delivery.streams["PREVIEW"].cursor -= 1
                elif fault == "process":
                    proof["exitcode"] = 1
                args = "base", reader, spool, None, seed, plan, end, stage, Event(), "process", proof, False, root
                if fault:
                    with pytest.raises(ValueError):
                        rt.audit_stream(*args, delivery)
                    assert not stage["stream_proof"]["matched"] and "audit_digest" not in stage
                    return
                digest, business, last = rt.audit_stream(*args, delivery)
                assert requests == ([] if wal else [(k, after) for after in range(0, end, 100)
                                                    for k in ("PREVIEW", "COMMITTED")])
                assert digest == proof["digest"] and last == facts[end - 1]
                result = stage["stream_proof"]
                assert result["matched"] and result["digest"] == digest and result["rows"] == end
                assert result["proof_ms"] > 0
                if wal:
                    assert result["wal_ms"] > 0 and stage["http_audit_ms"] == 0
                    assert result["wal_digest"] == digest and result["wal_business_sha256"] == business
                    assert result["wal_rows"] == end
                else:
                    assert result["control_ms"] >= stage["http_audit_ms"] > 0
                file = root / result["manifest"]
                assert sha256(file.read_bytes()).hexdigest() == result["manifest_sha256"]
                assert len(file.read_bytes().splitlines()) == proof["pages"]
                current = dict(run=run, contract=CONTRACT, planned=cuts[-1], result_sha256=business)
                assert verify_delivery(root, current, stage, wal=wal)
                assert not verify_delivery(root, current, stage, wal=not wal)
                for kind, stream in result["streams"].items():
                    assert stream["cursor"] == end and stream["digest"] == digest
                    assert sum(stream["partition_counts"]) == end
                    if disconnect and kind == "PREVIEW":
                        event, = stream["reconnects"]
                        assert event["after"] == 2 and event["first_seq"] == 3
                ledger.release(lease.owner, lease.epoch)
    return dict(run=run, contract=CONTRACT, phases=phases, final_sha256=digest, result_sha256=business)


@pytest.mark.parametrize("cuts", [(0, 103), (0, 45, 93), (0, 105, 219), (0, 100, 200)])
def test_both_ws_receipts_match_full_http_and_rescanned_audit(tmp_path, monkeypatch, cuts):
    exercise(tmp_path, monkeypatch, cuts)


@pytest.mark.parametrize("fault", ["receipt", "offset", "payload", "missing", "process", "http"])
def test_each_projection_and_barrier_is_mandatory(tmp_path, monkeypatch, fault):
    exercise(tmp_path, monkeypatch, fault=fault)


@pytest.mark.parametrize("cuts", [(0, 103), (0, 45, 93), (0, 105, 219), (0, 100, 200)])
def test_wal_matches_dual_http_even_across_partial_segments(tmp_path, monkeypatch, cuts):
    results = []
    for mode in (False, True):
        root = tmp_path / str(mode)
        root.mkdir()
        lane = exercise(root, monkeypatch, cuts, wal=mode)
        results.append((lane["final_sha256"], lane["result_sha256"]))
    assert results[0] == results[1]


@pytest.mark.parametrize("fault", ["outbox", "receipt_bytes", "progress", "chain", "expired", "stale",
                                   "checkpoint", "ws", "receipt", "missing", "offset", "payload", "process"])
def test_wal_verification_refuses_mismatch_without_fallback(tmp_path, monkeypatch, fault):
    exercise(tmp_path, monkeypatch, cuts=(0, 8), fault=fault, wal=True)


def test_resume_from_verified_cursor_only(tmp_path, monkeypatch):
    exercise(tmp_path, monkeypatch, (0, 99), disconnect=True)


def test_offline_review_rejects_missing_corrupted_and_unbound_evidence(tmp_path, monkeypatch):
    lane = exercise(tmp_path, monkeypatch)
    stage, = lane["phases"]
    proof = stage["stream_proof"]
    manifest = tmp_path / proof["manifest"]
    raw = manifest.read_bytes()
    for change in (raw[:-1], raw + b"\n", raw.replace(b'"first":1,', b'"first":2,'),
                   raw.replace(b'"rows":100', b'"rows":true'), raw.splitlines(keepends=True)[-1]):
        manifest.write_bytes(change)
        proof["manifest_sha256"] = sha256(change).hexdigest()
        assert not verify_delivery(tmp_path, lane, stage)
    manifest.write_bytes(raw)
    proof["manifest_sha256"] = sha256(raw).hexdigest()
    assert verify_delivery(tmp_path, lane, stage)
    for change in (dict(matched=False), dict(pages=1), dict(prefixes_sha256="f" * 64),
                   dict(control_ms=0.), dict(manifest="../x")):
        assert not verify_delivery(tmp_path, lane, dict(stage, stream_proof=dict(proof, **change)))
    manifest.unlink()
    assert not verify_delivery(tmp_path, lane, stage)


@pytest.mark.parametrize("seq", [0, 2, True])
def test_reject_non_contiguous_delivery(seq):
    with ExitStack() as stack:
        proof = sp.DeliveryProof(stack, "r", CONTRACT, 7)
        stage = dict(epoch=1)
        proof.begin(stage, 0, 5)
        with pytest.raises(ValueError):
            proof.expect("PREVIEW", dict(seq=seq, source_seq=1, payload=dict(seq=1)))
        preview = stage["stream_proof"]["streams"]["PREVIEW"]
        assert preview["cursor"] == 0
        if type(seq) is int:
            assert preview["duplicates"] == int(seq == 0)
            assert preview["out_of_order"] == int(seq == 2)
            assert preview["gaps"] == ([[1, 1]] if seq == 2 else [])


def test_application_error_never_resumes():
    with ExitStack() as stack:
        proof = sp.DeliveryProof(stack, "r", CONTRACT, 7)
        proof.begin(dict(epoch=1), 0, 1)
        error = ConnectionClosed(Close(1011, "abort"), None)
        with pytest.raises(ConnectionClosed):
            asyncio.run(proof.resumable("PREVIEW", socket([error]), None, "base").recv())


def test_wal_reader_requires_exhaustion_and_holds_one_snapshot(tmp_path):
    seed, plan, facts, windows = evidence(4)
    with (closing(Journal(tmp_path / "j", seed["run_id"], CONTRACT, create=True)) as journal,
          DecisionLedger(journal, CONTRACT, seed, plan, create=True) as ledger):
        lease = ledger.acquire("owner")
        ledger.decide(lease, facts[:2], windows[:2])
        with pytest.raises(ValueError, match="incomplete Journal"):
            with journal.verified_snapshot() as (_, rows):
                assert next(rows)[0]["seq"] == 1
        with journal.verified_snapshot() as (db, rows):
            assert next(rows)[0]["seq"] == 1
            ledger.decide(lease, facts[2:], windows[2:])
            assert [entry[0]["seq"] for entry in rows] == [2]
            assert db.execute("SELECT count(*) FROM decision_outbox").fetchone() == (2,)
        with journal.verified_snapshot() as (db, rows):
            assert [entry[0]["seq"] for entry in rows] == [1, 2, 3, 4]
            assert db.execute("SELECT count(*) FROM decision_outbox").fetchone() == (4,)


@pytest.mark.parametrize("bad", ["early", "socket", "readback", None])
def test_wal_mode_still_needs_final_http_and_ws(monkeypatch, bad):
    steps, profile = [], {}
    payload = dict(seq=4)
    last = dict(kind="FINAL", run_id="r", contract=CONTRACT, seq=1, source_seq=4,
                payload=payload, final_digest="a" * 64)

    def page(base, run, kind):
        assert (base, run, kind) == ("base", "r", "FINAL")
        before = not steps
        steps.append("HTTP")
        rows = [last] if (before and bad == "early") or (not before and bad != "readback") else []
        return dict(items=rows, next_cursor=len(rows), done=True)

    @asynccontextmanager
    async def connect(base, path):
        assert (base, path) == ("base", "/ws/r?kind=FINAL")
        steps.append("connect")
        yield socket([dict(last, final_digest="b" * 64) if bad == "socket" else last])

    async def invoke(fn, owner, epoch, digest, *, count):
        assert (fn, owner, epoch, digest, count) == ("seal", "owner", 1, last["final_digest"], 4)
        steps.append("finalize")

    monkeypatch.setattr(rt, "page", page)
    monkeypatch.setattr(rt, "connect", connect)
    service = SimpleNamespace(run="r", contract=CONTRACT, lane=SimpleNamespace(call=invoke), finalize="seal")
    task = rt.publish_proof("base", service, SimpleNamespace(owner="owner", epoch=1), 4,
                            payload, last["final_digest"], profile)
    if bad:
        with pytest.raises(ValueError):
            asyncio.run(task)
        assert not profile
    else:
        assert asyncio.run(task) > 0
        assert steps == ["HTTP", "connect", "finalize", "HTTP"]
        assert set(profile) == {"empty_http_ms", "connect_ms", "finalize_ms", "ws_ms", "after_visible_ms"}
        assert min(profile.values()) >= 0
