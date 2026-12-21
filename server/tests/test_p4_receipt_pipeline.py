from __future__ import annotations

import asyncio
from contextlib import closing
import json
import sqlite3
from threading import Event

import pytest

from benchmarks.p4_commit_process import authority, DeliveryLane
from benchmarks.p4_decision import DecisionLedger
from benchmarks.p4_receipt_pipeline import Fence
from benchmarks.p4_receipt_recovery import recover
from benchmarks.p4_realtime import options
from benchmarks.preview_stream import _encode
from benchmarks.preview_journal import Journal
from benchmarks.preview_result_service import final_digest
from test_p4_decision import CONTRACT, evidence
from test_p4_writer_group import local_groups


MODE = "MARKETLENS_P4_RECEIPTS"


@pytest.mark.parametrize("mode", ["serial", "pipeline"])
def test_receipt_recovery_and_observed_order(mode, tmp_path, monkeypatch):
    monkeypatch.setenv(MODE, mode)
    data = evidence(107, duplicate_at=43)
    lane, rows = asyncio.run(local_groups(tmp_path / "journal", data, 16, cut=43))
    profiles = [r["receipt_transaction"] for r in rows if "receipt_transaction" in r]
    assert sum(t["rows"] for t in profiles) == 107
    assert len({t["txid"] for t in profiles}) == len(profiles)
    for p in lane["phases"]:
        assert p["decision_worker"]["receipt_groups"] == p["commits"]
    for i, p in enumerate(profiles):
        assert p["mode"] == mode
        times = [p[k] for k in ("taken", "started", "begin_requested", "begin_returned", "gate_start",
                                "gate_end", "commit_requested", "commit_returned", "fixed", "reply", "enqueued",
                                "read_start", "read_end", "validated", "cached", "notified")]
        assert times == sorted(times)
        if i:
            assert profiles[i-1]["notified"] <= p["commit_requested"]
        if mode == "serial":
            assert p["notified"] <= p["resumed"]


class Lanes:
    call = read = None


def open_writer(path, data, stage, start=0, end=8):
    seed, plan, *_ = data
    return authority(path, CONTRACT, seed, plan, create=not start, start=start, end=end,
                     duplicate_at=None, lane=DeliveryLane(Lanes(), Lanes()), stage=stage, direct_delivery=True)


def test_bounded_credit_when_reader_blocks(tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor

    monkeypatch.setenv(MODE, "pipeline")
    data = evidence()
    _, _, facts, windows = data
    path = tmp_path / "journal"
    with open_writer(path, data, {}) as (service, lease), ThreadPoolExecutor(1) as pool:
        reader = service.receipts
        with pytest.raises(sqlite3.OperationalError):
            reader.db.execute("DELETE FROM decision_outbox")
        read = reader._read
        entered, done = Event(), Event()

        def block(ticket):
            entered.set()
            assert done.wait(5)
            return read(ticket)

        monkeypatch.setattr(reader, "_read", block)
        write = service.append_verified
        write(lease.owner, lease.epoch, facts[:4], windows[:4])
        assert entered.wait(3)
        other = pool.submit(write, lease.owner, lease.epoch, facts[4:], windows[4:])
        try:
            with pytest.raises(TimeoutError):
                other.result(timeout=.1)
            assert not service.read(kind="COMMITTED").items and not service.read_preview().items
            assert service.prefix() == facts[:4]
        finally:
            done.set()
        assert other.result(timeout=4)[0] == 4
        reader.drain()
        assert reader.pending.result()["gate_end"] - reader.pending.result()["gate_start"] > .02
        items = service.read(kind="COMMITTED", after=2, limit=4).items
        assert len(set(i["transaction_id"] for i in items)) == 2
        assert [i["payload"] for i in items] == facts[2:6]
        service.finalize(lease.owner, lease.epoch, final_digest(facts), count=8)


@pytest.mark.parametrize("failure", ["before", "lost", "receipt"])
def test_ambiguous_commit_fails_closed_and_immutable_replay(tmp_path, monkeypatch, failure):
    monkeypatch.setenv(MODE, "pipeline")
    data = evidence()
    seed, plan, facts, windows = data
    path, stage = tmp_path / "ledger", {}
    expected = {}
    with pytest.raises(RuntimeError, match="stop old writer"):
        with open_writer(path, data, stage) as (service, lease):
            write = service.append_verified
            write(lease.owner, lease.epoch, facts[:4], windows[:4])
            service.receipts.drain()
            previous = service.read(kind="COMMITTED").items
            original = service._call

            def lose_reply(command, *args):
                if failure != "before":
                    ticket, trace = original(command, *args)
                    expected["id"] = ticket.txid
                    if failure == "receipt":
                        return ticket, trace
                raise TimeoutError("lost writer response")

            monkeypatch.setattr(service, "_call", lose_reply)
            if failure == "receipt":
                monkeypatch.setattr(service.receipts, "_read", lambda _: [])
            with pytest.raises((TimeoutError, ValueError)):
                write(lease.owner, lease.epoch, facts[4:], windows[4:])
                service.receipts.drain()
            assert service.read(kind="COMMITTED").items == previous
            assert not service.read_final().items
            for action in (lambda: write(lease.owner, lease.epoch, facts[4:], windows[4:]),
                           lambda: service.finalize(lease.owner, lease.epoch, final_digest(facts), count=8),
                           lambda: service.renew(lease.owner, lease.epoch)):
                with pytest.raises((RuntimeError, ValueError)):
                    action()
            raise RuntimeError("stop old writer")
    args = dict(epoch=lease.epoch, first=5, last=8, after=2)
    with pytest.raises(ValueError, match="active"):
        recover(path, CONTRACT, seed, plan, **args)
    # Only the resolver's clock advances. The old process is gone, WAL is untouched.
    monkeypatch.setattr("benchmarks.p4_receipt_recovery.time_ns", lambda: (lease.expires_at_ms + 1) * 1_000_000)
    result = recover(path, CONTRACT, seed, plan, **args)
    assert result.committed == (failure != "before")
    assert result.transaction_id == expected.get("id")
    assert result.high_water == (8 if result.committed else 4)
    assert result.receipts[:2] == tuple(map(_encode, previous[2:]))
    assert [json.loads(row)["payload"] for row in result.receipts] == facts[2:result.high_water]
    assert not recover(path, CONTRACT, seed, plan, **dict(args, after=result.high_water)).receipts
    with pytest.raises(ValueError):
        recover(path, CONTRACT, seed, plan, txid="c" * 64, **args)
    failure_info = stage["decision_worker"]["receipt_failure"]
    assert (failure_info["first"], failure_info["last"]) == (5, 8)
    if failure == "receipt":
        assert failure_info["txid"] == result.transaction_id


@pytest.mark.parametrize("sql", [
    "UPDATE decision_commits SET txid=lower(hex(randomblob(32)))",
    "DELETE FROM decision_commits",
    "UPDATE decision_outbox SET receipt=zeroblob(32) WHERE seq=2",
    "DELETE FROM service_checks WHERE seq=3",
    "UPDATE previews SET payload=x'7B7D' WHERE seq=4",
])
def test_tampered_receipt_refuses_takeover_and_repair(tmp_path, sql):
    seed, plan, facts, windows = evidence()
    path = tmp_path / "ledger"
    with closing(Journal(path, seed["run_id"], CONTRACT, create=True)) as journal:
        with DecisionLedger(journal, CONTRACT, seed, plan, create=True, receipt_fence=Fence(None)) as service:
            lease = service.acquire("first")
            assert service.decide(lease, facts, windows) == 8
            service.release(lease.owner, lease.epoch)
        with pytest.raises(ValueError, match="matching receipt protocol"):
            DecisionLedger(journal, CONTRACT, seed, plan, create=False)
        journal._db.execute(sql)
        with pytest.raises(ValueError):
            recover(path, CONTRACT, seed, plan, first=1, last=8, epoch=1, after=0)
        with pytest.raises(ValueError):
            DecisionLedger(journal, CONTRACT, seed, plan, create=False, receipt_fence=Fence(None))


@pytest.mark.parametrize("token", [b"failed", b"wrong", None])
def test_fence_timeout_or_nack_rolls_back_successor(tmp_path, token):
    seed, plan, facts, windows = evidence()

    class Credit:
        def poll(self, seconds):
            return token is not None

        def recv_bytes(self, limit):
            return token

    fence = Fence(Credit())
    with (closing(Journal(tmp_path / "ledger", seed["run_id"], CONTRACT, create=True)) as journal,
          DecisionLedger(journal, CONTRACT, seed, plan, create=True, receipt_fence=fence) as ledger):
        lease = ledger.acquire("writer")
        assert ledger.decide(lease, facts[:4], windows[:4]) == 4
        with pytest.raises(TimeoutError if token is None else ValueError):
            ledger.decide(lease, facts[4:], windows[4:])
        assert ledger.cursor.seq == 4 and journal.read() == facts[:4]
        assert journal._db.execute("SELECT max(seq) FROM decision_outbox").fetchone() == (4,)
        assert journal._db.execute("SELECT max(last_seq) FROM decision_commits").fetchone() == (4,)


def test_only_isolated_pipeline_configuration(monkeypatch):
    args = ("--fetch drain --buffer-ms 5 --journal worker --model pipe --storage stream --kafka-batch 8 "
            "--audit process --isolation process --merge-rows 16 --merge-ms 0 --incremental-audit --audit-stride 1 "
            "--vector --business-commit --audit-cache --source-batch 8 --split-delivery --source-pipeline "
            "--audit-delta --limit 16 --max-wait-ms 0 --direct-delivery --restore --source-commit wake").split()
    monkeypatch.setenv("MARKETLENS_P4_STREAM_PROOF", "wal")
    monkeypatch.setenv("MARKETLENS_P4_AUDIT_MATH", "prefix")
    monkeypatch.delenv(MODE, raising=False)
    assert not hasattr(options(args), "receipt_mode")
    monkeypatch.setenv(MODE, "pipeline")
    assert options(args).receipt_mode == "pipeline"
    for combination in [["--ack-overlap"], ["--limit", "8"], ["--kafka-inflight", "2"], ["--merge-rows", "32"]]:
        with pytest.raises(SystemExit):
            options(args + combination)
    for flag, value in (("SEAL_CHECKPOINT", "1"), ("RECEIVE_BUFFER", "0"), ("WRITER_GROUP", "trace"),
                        ("STREAM_PROOF", "once"), ("RECEIPTS", "bad")):
        with monkeypatch.context() as patch, pytest.raises(SystemExit):
            patch.setenv("MARKETLENS_P4_" + flag, value)
            options(args)
