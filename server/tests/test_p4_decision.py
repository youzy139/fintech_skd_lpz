from __future__ import annotations

from contextlib import closing
from copy import deepcopy
from hashlib import sha256
import os
import sqlite3

import pytest

from benchmarks.asset_ticks import partition_for
from benchmarks.p4_commit_process import authority
from benchmarks.p4_decision import DecisionLedger, DecisionReader, check_delivery
from benchmarks.p4_realtime import options
from benchmarks.preview_journal import Journal
from benchmarks.preview_result_service import LeaseLost, final_digest
from benchmarks.preview_stream import _encode
from test_p4_audit_process import workload


CONTRACT = "a" * 64


def evidence(n=8, duplicate_at=None):
    _, seed, quotes, facts = workload(n)
    seed["partitions"] = list(range(7))
    digest = sha256(_encode(seed)).digest()
    offsets = [0] * 7
    windows = []
    for i, (quote, fact) in enumerate(zip(quotes, facts, strict=True)):
        if i == duplicate_at:
            offsets[partition_for(quotes[0]["code"], 7)] += 1
        part = partition_for(quote["code"], 7)
        offsets[part] += 1
        digest = sha256(digest + _encode(quote)).digest()
        fact.update(source_digest=digest.hex(), kafka_partition=part, kafka_offset=offsets[part])
        fact["features"]["sample_count"] = int(fact["features"]["sample_count"])
        windows.append(_encode(dict(quote, complete=False, partition=part, offset=offsets[part],
                                    features=fact["features"], compute_ns=33)))
    return seed, quotes, facts, windows


def test_requires_private_process_and_default_is_unchanged():
    for flag in ("--business-commit", "--vector"):
        with pytest.raises(SystemExit):
            options([flag])
    assert not options([]).business_commit and not options([]).vector


def test_decision_atomic_rejection_replay_and_reopen(tmp_path):
    seed, quotes, facts, windows = evidence()
    run = seed["run_id"]
    path = tmp_path / "events.db"
    with closing(Journal(path, run, CONTRACT, create=True)) as journal:
        ledger = DecisionLedger(journal, CONTRACT, seed, quotes, create=True)
        lease = ledger.acquire("writer")
        db = journal._db
        assert db.execute("PRAGMA synchronous").fetchone() == (2,)
        db.execute("""CREATE TRIGGER lost BEFORE INSERT ON decision_outbox WHEN NEW.seq=3
                   BEGIN SELECT RAISE(ABORT, 'simulated disk error'); END""")
        with pytest.raises(sqlite3.IntegrityError):
            ledger.decide(lease, facts, windows)
        assert journal.read() == [] and ledger.cursor.seq == 0
        assert db.execute("SELECT count(*) FROM decision_outbox").fetchone()[0] == 0
        db.execute("DROP TRIGGER lost")
        assert ledger.decide(lease, facts, windows) == 8
        assert ledger.decide(lease, facts, windows) == 0
        wrong = deepcopy(facts)
        wrong[1]["alerts"] = [{"unexpected": 1}]
        with pytest.raises(ValueError, match="conflicting"):
            ledger.decide(lease, wrong, windows)
        ledger.release(lease.owner, lease.epoch)
        with pytest.raises(LeaseLost):
            ledger.decide(lease, facts, windows)
        ledger.close()
    with closing(Journal(path, run, CONTRACT, create=False)) as journal:
        ledger = DecisionLedger(journal, CONTRACT, seed, quotes, create=False)
        lease = ledger.acquire("takeover")
        assert ledger.cursor.seq == 8 and ledger.decide(lease, facts, windows) == 0
        journal._db.execute("DELETE FROM decision_outbox WHERE seq=6")
        with pytest.raises(ValueError, match="outbox"):
            ledger.finalize(lease.owner, lease.epoch, final_digest(facts), count=8)
        assert not ledger.read_final().items
        with pytest.raises(ValueError, match="outbox"):
            DecisionLedger(journal, CONTRACT, seed, quotes, create=False)


@pytest.mark.parametrize("field", ["kafka_offset", "kafka_partition", "source_digest", "window", "day", "feature",
                                   "trained_through", "state_day", "alert_day", "state_features"])
def test_wrong_provenance_rolls_back_entire_group(tmp_path, field):
    seed, quotes, facts, windows = evidence()
    with closing(Journal(tmp_path / "j", seed["run_id"], CONTRACT, create=True)) as journal:
        ledger = DecisionLedger(journal, CONTRACT, seed, quotes, create=True)
        lease = ledger.acquire("writer")
        if field == "window":
            windows[-1] = windows[0]
        elif field == "feature":
            facts[-1]["features"]["sample_count"] += 1
        elif field == "trained_through":
            facts[-1]["state"]["trained_through"] = seed["day"]
        elif field == "state_day":
            facts[-1]["state"]["date"] = "2020-01-01"
        elif field == "alert_day":
            facts[-1]["alerts"] = [{"date": "2020-01-01"}]
        elif field == "state_features":
            facts[-1]["state"]["features"]["market_return"] = 999.
        else:
            facts[-1][field] = 999
        with pytest.raises(ValueError):
            ledger.decide(lease, facts, windows)
        assert journal.read() == [] and not ledger.read_final().items


def test_private_process_per_lease_with_duplicate_and_resumable_outbox(tmp_path):
    seed, quotes, facts, windows = evidence(8, duplicate_at=4)
    path = tmp_path / "decisions.db"
    stages = []
    for start, end in ((0, 4), (4, 8)):
        stage = {}
        with authority(path, CONTRACT, seed, quotes, create=not start, start=start, end=end,
                       duplicate_at=4, lane=None, stage=stage) as (service, lease):
            assert isinstance(service, DecisionReader) and service.prefix() == facts[:start]
            assert lease.epoch == len(stages) + 1
            assert service.journal._db.execute("PRAGMA query_only").fetchone() == (1,)
            assert service.renew(lease.owner, lease.epoch).epoch == lease.epoch
            assert service.append_verified(lease.owner, lease.epoch, facts[start:end], windows[start:end])[0] == 4
            page = service.read(kind="COMMITTED", after=start)
            assert page.done and page.next_cursor == end
            for i, item in enumerate(page.items, start + 1):
                check_delivery(item, seed["run_id"], CONTRACT, i)
                assert item["payload"] == facts[i - 1]
                assert item["commit_epoch"] == lease.epoch
                with pytest.raises(ValueError):
                    check_delivery(dict(item, receipt="0" * 64), seed["run_id"], CONTRACT, i)
            assert not service.read_final().items
            if start:
                assert service.read(kind="COMMITTED", limit=1).items[0]["commit_epoch"] == 1
                service.finalize(lease.owner, lease.epoch, final_digest(facts), count=8)
                assert service.read_final().items[0]["payload"] == facts[-1]
        proof = stage["decision_worker"]
        assert proof["exitcode"] == 0 and proof["pid"] != os.getpid() and proof["rows"] == end
        stages.append(proof)
    assert stages[0]["pid"] != stages[1]["pid"]
