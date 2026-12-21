from __future__ import annotations

import asyncio
from contextlib import aclosing, closing
from copy import deepcopy
import sqlite3
from time import perf_counter as clock
from types import SimpleNamespace

import pytest

from benchmarks.p4_commit_process import authority
from benchmarks.p4_decision import DecisionLedger, check_delivery
from benchmarks.p4_gateway import Stream
from benchmarks.p4_realtime import writer
from benchmarks.p4_writer_group import summarize
from benchmarks.preview_journal import Journal
from benchmarks.preview_result_service import LeaseLost, final_digest
from test_p4_decision import CONTRACT, evidence


MODE = "MARKETLENS_P4_WRITER_GROUP"


@pytest.mark.parametrize("mode", ["prepare", "trace"])
def test_staging_stays_private_until_full_commit_and_replay_is_fenced(tmp_path, mode):
    seed, quotes, facts, windows = evidence(17)
    with (closing(Journal(tmp_path / "journal", seed["run_id"], CONTRACT, create=True)) as journal,
          DecisionLedger(journal, CONTRACT, seed, quotes, create=True, writer_group=mode) as ledger):
        db = journal._db
        assert db.execute("PRAGMA synchronous").fetchone() == (2,)
        assert db.execute("PRAGMA journal_mode").fetchone() == ("wal",)
        lease = ledger.acquire("writer")
        db.execute("""CREATE TRIGGER lost BEFORE INSERT ON decision_outbox WHEN NEW.seq=16
                    BEGIN SELECT RAISE(ABORT, 'simulated disk error'); END""")
        with pytest.raises(sqlite3.IntegrityError):
            ledger.decide(lease, facts, windows)
        assert not journal.read() and ledger.cursor.seq == 0 and not hasattr(ledger, "last_group")
        for table in ("decision_outbox", "service_checks"):
            assert db.execute(f"SELECT count(*) FROM {table}").fetchone() == (0,)
        db.execute("DROP TRIGGER lost")
        for bad_facts, bad_windows in [
            (facts[1:], windows[1:]),
            (facts, [*windows[:-1], windows[0]]),
            ([*facts[:-1], dict(facts[-1], kafka_offset=12345)], windows),
            ([*facts[:-1], dict(facts[-1], state=dict(facts[-1]["state"], bad=float("nan")))], windows),
        ]:
            with pytest.raises(ValueError):
                ledger.decide(lease, bad_facts, bad_windows)
            assert not journal.read() and ledger.cursor.seq == 0
        assert ledger.decide(lease, facts[:8], windows[:8]) == 8
        p = ledger.last_group
        assert (p["prepared"] <= p["begin_requested"]) == (mode == "prepare")
        assert ledger.decide(lease, facts[:8], windows[:8]) == 0
        bad = deepcopy(facts)
        bad[5]["state"]["extra"] = 5
        with pytest.raises(ValueError, match="conflicting"):
            ledger.decide(lease, bad, windows)
        assert journal.read() == facts[:8]
        assert ledger.decide(lease, facts[6:], windows[6:]) == 9
        ledger.release(lease.owner, lease.epoch)
        with pytest.raises(LeaseLost):
            ledger.decide(lease, facts, windows)
        assert journal.read() == facts


def test_preparation_does_not_authorize_an_expired_lease(tmp_path, monkeypatch):
    seed, plan, facts, windows = evidence()
    with (closing(Journal(tmp_path / "journal", seed["run_id"], CONTRACT, create=True)) as journal,
          DecisionLedger(journal, CONTRACT, seed, plan, create=True, writer_group="prepare") as ledger):
        lease = ledger.acquire("owner")
        prepare = ledger._prepare

        def expire(*args):
            result = prepare(*args)
            assert not journal._db.in_transaction
            monkeypatch.setattr(ledger, "_now", lambda _: lease.expires_at_ms)
            return result

        monkeypatch.setattr(ledger, "_prepare", expire)
        with pytest.raises(LeaseLost):
            ledger.decide(lease, facts, windows)
        assert journal.read() == [] and ledger.cursor.seq == 0


@pytest.mark.parametrize("mode", ["trace", "prepare", "typo"])
def test_disallow_unmeasured_or_combined_writer_modes(tmp_path, monkeypatch, mode):
    monkeypatch.setenv(MODE, mode)
    with pytest.raises(ValueError, match="writer experiment"):
        with authority(tmp_path / "db", CONTRACT, {}, [], create=True, start=0, end=0, duplicate_at=None,
                       lane=None, stage={}):
            pytest.fail("unexpected writer")


async def local_groups(path, workload, limit, *, cut=None, batch=8):
    """Only the writer, bounded queues and local receipt subscriber. No Kafka/Nginx claims."""
    seed, quotes, facts, windows = workload
    run, n = seed["run_id"], len(facts)
    samples = [dict(seq=i + 1) for i in range(n)]
    phases = []
    for start, end in ([(0, n)] if cut is None else [(0, cut), (cut, n)]):
        stage = {}
        phases.append(stage)
        decision = dict(seed=seed, plan=quotes, start=start, end=end, stage=stage, duplicate_at=cut,
                        direct_delivery=True)
        async with writer(path, run, CONTRACT, {}, not start, worker=True, decision=decision,
                          split_delivery=True) as (service, lease):
            assert await service.lane.call(service.prefix) == facts[:start]
            target = Stream.__new__(Stream)
            target.service, target.lease, target.samples = service, lease, samples
            target.config = SimpleNamespace(merge_rows=limit, merge_ms=0, limit=16)
            target.business, target.provisional, target.trace_join = True, False, False
            target.client = SimpleNamespace(positions={f["seq"]: (f["kafka_partition"], f["kafka_offset"])
                                                        for f in facts})
            target.spool = SimpleNamespace(preview=windows)
            target.quotes, target.prefix = quotes, None
            target.predictions, target.windows = asyncio.Queue(4), asyncio.Queue(64)
            target.verified = asyncio.Queue(4)
            admission = asyncio.BoundedSemaphore(128)
            target.commits = target.merged_commits = target.max_commit = 0

            async def produce():
                for i in range(start, end, batch):
                    stop = min(end, i + batch)
                    for _ in range(i, stop):
                        await admission.acquire()
                    now = clock()
                    for j in range(i, stop):
                        samples[j]["sent"] = now
                        await target.windows.put(windows[j])
                    await target.predictions.put((i, facts[i:stop], now))
                await target.predictions.put(None)

            async def consume():
                async with aclosing(service.subscribe(kind="COMMITTED", after=start)) as stream:
                    for i in range(start, end):
                        item = await anext(stream)
                        samples[i]["committed_at"] = clock()
                        check_delivery(item, run, CONTRACT, i + 1)
                        assert item["payload"] == facts[i]
                        admission.release()

            stage["local_start"] = clock()
            async with asyncio.timeout(60), asyncio.TaskGroup() as workers:
                for work in (produce(), target.check_batches(), target.commit(), consume()):
                    workers.create_task(work)
            stage.update(commits=target.commits, local_end=clock())
            assert await service.lane.call(service.prefix) == facts[:end]
            if end == n:
                digest = final_digest(facts)
                assert await service.lane.call(service.finalize, lease.owner, lease.epoch, digest, count=n) == digest
    return dict(phases=phases, planned=n), samples


@pytest.mark.parametrize("mode", [None, "trace", "prepare"])
def test_group_process_receipts_after_restore_and_evidence_validation(mode, tmp_path, monkeypatch):
    if mode is None:
        monkeypatch.delenv(MODE, raising=False)
    else:
        monkeypatch.setenv(MODE, mode)
    lane, rows = asyncio.run(local_groups(tmp_path / "ledger", evidence(107, duplicate_at=43), 32, cut=43))
    if mode is None:
        assert all("writer_group" not in p["decision_worker"] for p in lane["phases"])
        assert all("writer_transaction" not in row and "writer_queued" not in row for row in rows)
        return
    result = summarize([(lane, rows)], 32)
    assert result["mode"] == mode and result["rows"] == 107
    assert result["groups"] == sum(p["commits"] for p in lane["phases"])
    assert result["group_sizes"][32] >= 1
    assert result["per_group_ms"]["begin_to_commit_return"]["p95"] >= result["per_group_ms"]["commit"]["p95"]
    with pytest.raises(ValueError):
        summarize([(lane, rows[:-1])], 32)
    for key, value in (("commit_returned", 0), ("epoch", 3), ("mode", "unknown"), ("rows", 31)):
        altered = deepcopy(rows)
        altered[0]["writer_transaction"][key] = value
        with pytest.raises(ValueError):
            summarize([(lane, altered)], 32)
