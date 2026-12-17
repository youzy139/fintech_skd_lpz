from __future__ import annotations

from contextlib import closing
from hashlib import sha256
import sqlite3

import pytest

from server.benchmarks.authority_store import Authority, DecisionReader, LeaseBusy, LeaseLost, canonical, event_id


PLANS = {"a": ["2020-04-12", "2020-04-13"], "b": ["2018-04-12", "2018-04-13"]}
PROOF = {"business_digest": sha256(b"day").hexdigest(), "watermark": 42}
RESULT = {"features": {"trend": None}, "state": {"label": "风险"}, "alerts": []}


@pytest.fixture
def path(tmp_path):
    return tmp_path / "authority.db"


def commit(db, epoch, index=0, *, run="a", owner="owner", offset=2, raw=b"candidate",
           proof=PROOF, result=RESULT, before_commit=None, renew_ms=None):
    return db.commit(run, owner, epoch, PLANS[run][index], offset, raw, proof, result,
                     before_commit=before_commit, renew_ms=renew_ms)


def test_atomic_decision_binds_plan_input_contract_and_ordered_outbox(path):
    with closing(Authority(path, PLANS, "contract")) as db:
        epoch = db.acquire("a", "owner")
        assert db.position("a") == 0
        first = commit(db, epoch)
        second = commit(db, epoch, 1, offset=6, raw=b"second")
        assert db.history("a") == [first | {"raw": b"candidate"}, second | {"raw": b"second"}]
        assert db.history("b") == []
        assert first == dict(run="a", day=PLANS["a"][0], id=event_id("a", PLANS["a"][0], "contract"),
                             contract="contract", proof=PROOF, result=RESULT, epoch=epoch, offset=2)
        messages = db.pending("a", "owner", epoch)
        assert messages == [canonical(first), canonical(second)]
        assert "风险".encode() in messages[0]
        db.mark_sent("a", "owner", epoch, first["id"])
        db.mark_sent("a", "owner", epoch, first["id"])
    with closing(Authority(path, dict(reversed(PLANS.items())), "contract")) as db:
        assert db.pending("a", "owner", epoch) == [messages[1]]
        assert db.position("a") == 7
        assert db.position("b") == 0
        with pytest.raises(LeaseBusy):
            db.acquire("a", "other")
    for plans, contract in [(PLANS, "changed"), ({"a": PLANS["a"]}, "contract")]:
        with pytest.raises(ValueError, match="plan or contract"):
            Authority(path, plans, contract)


def test_lease_takeover_never_reuses_an_epoch_or_changes_a_replayed_message(path, monkeypatch):
    with closing(Authority(path, PLANS, "contract")) as db, closing(Authority(path, PLANS, "contract")) as peer:
        now = 100
        monkeypatch.setattr(Authority, "_now", lambda self: now)
        first = db.acquire("a", "owner", ttl_ms=20)
        event = commit(db, first)
        old = db.pending("a", "owner", first)
        with pytest.raises(LeaseBusy):
            peer.acquire("a", "peer")
        assert peer.acquire("b", "peer") == 1
        now = 110
        db.renew("a", "owner", first, ttl_ms=30)
        now = 130
        with pytest.raises(LeaseBusy):
            peer.acquire("a", "peer")
        now = 140
        with pytest.raises(LeaseLost):
            db.renew("a", "owner", first)
        epoch = peer.acquire("a", "owner")
        assert epoch == first + 1
        with pytest.raises(LeaseLost):
            db.pending("a", "owner", first)
        with pytest.raises(LeaseLost):
            db.mark_sent("a", "owner", first, event["id"])
        with pytest.raises(LeaseLost):
            commit(db, first, 1, offset=3)
        with pytest.raises(LeaseLost):
            commit(peer, epoch, owner="peer")
        replay = commit(peer, epoch, offset=5, raw=b"new timing", proof=PROOF | {"watermark": 43})
        assert replay == event
        assert peer.history("a") == [event | {"raw": b"candidate"}]
        assert peer.pending("a", "owner", epoch) == old
        assert peer.position("a") == 6
        peer.mark_sent("a", "owner", epoch, event["id"])
        assert commit(peer, epoch, offset=7) == event
        assert peer.pending("a", "owner", epoch) == []
    with closing(Authority(path, PLANS, "contract")) as db:
        assert db.position("a") == 8


@pytest.mark.parametrize("changes", [
    dict(proof=PROOF | {"business_digest": "different"}),
    dict(result=RESULT | {"alerts": [{"kind": "updated"}]}),
    dict(result=RESULT | {"features": {"trend": 0}}),
    dict(result=RESULT | {"state": {"label": "other"}}),
    dict(proof={}), dict(result={"value": float("nan")}),
])
def test_replay_conflict_preserves_cursor_and_original_outbox(path, changes):
    with closing(Authority(path, PLANS, "contract")) as db:
        epoch = db.acquire("a", "owner")
        first = commit(db, epoch)
        with pytest.raises(ValueError):
            commit(db, epoch, offset=4, **changes)
        assert db.position("a") == 3
        assert db.pending("a", "owner", epoch) == [canonical(first)]


def test_order_duplicate_offsets_and_run_isolation(path):
    with closing(Authority(path, PLANS, "contract")) as db:
        epoch = db.acquire("a", "owner")
        with pytest.raises(ValueError, match="order"):
            commit(db, epoch, 1)
        first = commit(db, epoch)
        assert commit(db, epoch) == first
        with pytest.raises(ValueError, match="offset"):
            commit(db, epoch, 1)
        with pytest.raises(ValueError, match="offset"):
            commit(db, epoch, offset=1)
        assert db.position("a") == 3
        other = db.acquire("b", "owner")
        with pytest.raises(ValueError, match="unknown event"):
            db.mark_sent("b", "owner", other, first["id"])
        assert db.pending("a", "owner", epoch) == [canonical(first)]


def test_failed_commit_or_sent_marker_rolls_back_all_state(path):
    def fault():
        raise RuntimeError("interrupted")

    with closing(Authority(path, PLANS, "contract")) as db:
        epoch = db.acquire("a", "owner")
        with pytest.raises(RuntimeError):
            commit(db, epoch, before_commit=fault)
        assert db.position("a") == 0 and not db.history("a") and not db.pending("a", "owner", epoch)
        first = commit(db, epoch)
        with pytest.raises(RuntimeError):
            db.mark_sent("a", "owner", epoch, first["id"], before_commit=fault)
        with pytest.raises(RuntimeError):
            commit(db, epoch, offset=4, before_commit=fault)
    with closing(Authority(path, PLANS, "contract")) as db:
        assert db.pending("a", "owner", epoch) == [canonical(first)]
        assert db.position("a") == 3


def test_expiry_during_write_cancels_the_transaction(path, monkeypatch):
    with closing(Authority(path, PLANS, "contract")) as db:
        now = 90
        monkeypatch.setattr(Authority, "_now", lambda self: now)
        epoch = db.acquire("a", "owner", ttl_ms=10)

        def expire():
            nonlocal now
            now = 100

        with pytest.raises(LeaseLost):
            commit(db, epoch, before_commit=expire)
        assert not db.history("a") and db.position("a") == 0


@pytest.mark.parametrize("tamper", [
    "UPDATE decisions SET raw=x'00'",
    "UPDATE decisions SET sent=1",
    "UPDATE runs SET epoch=-1 WHERE run='b'",
    "UPDATE runs SET owner=NULL WHERE run='a'",
    "UPDATE runs SET position=100 WHERE run='a'",
    "DELETE FROM inputs",
    "DELETE FROM decisions",
    "UPDATE decisions SET message='{}'",
])
def test_open_rechecks_history_cursor_and_outbox_integrity(path, tamper):
    with closing(Authority(path, PLANS, "contract")) as db:
        epoch = db.acquire("a", "owner")
        commit(db, epoch)
    with closing(sqlite3.connect(path)) as db:
        db.execute(tamper)
        db.commit()
    with pytest.raises(ValueError):
        Authority(path, PLANS, "contract")


def test_renew_with_commit_preserves_lease_fencing_and_takeover(path, monkeypatch):
    now = 100
    monkeypatch.setattr(Authority, "_now", lambda self: now)
    with closing(Authority(path, PLANS, "contract")) as db, closing(Authority(path, PLANS, "contract")) as peer:
        epoch = db.acquire("a", "owner", ttl_ms=10)
        now = 109
        first = commit(db, epoch, renew_ms=30)
        now = 110
        with pytest.raises(LeaseBusy):
            peer.acquire("a", "peer")
        now = 139
        with pytest.raises(LeaseLost):
            commit(db, epoch, 1, offset=4, renew_ms=100)
        newer = peer.acquire("a", "peer")
        assert newer == epoch + 1
        with pytest.raises(LeaseLost):
            commit(db, epoch, 1, offset=4, renew_ms=100)
        second = commit(peer, newer, 1, owner="peer", offset=4, renew_ms=100)
        with closing(DecisionReader(path, PLANS, "contract")) as reader:
            assert reader.read("a") == [first, second]


def test_failed_renewal_cannot_resurrect_or_extend_a_lease(path, monkeypatch):
    now = 100
    monkeypatch.setattr(Authority, "_now", lambda self: now)
    with closing(Authority(path, PLANS, "contract")) as db:
        epoch = db.acquire("a", "owner", ttl_ms=10)
        for invalid in (0, -1, True, 1.5):
            with pytest.raises(ValueError, match="invalid lease"):
                commit(db, epoch, renew_ms=invalid)

        def expire():
            nonlocal now
            now = 110

        with pytest.raises(LeaseLost):
            commit(db, epoch, before_commit=expire, renew_ms=1000)
        assert db.position("a") == 0 and db.history("a") == []
        assert db.acquire("a", "peer") == epoch + 1


def test_reader_never_sees_uncommitted_decisions_and_renewal_rolls_back(path, monkeypatch):
    now = 100
    monkeypatch.setattr(Authority, "_now", lambda self: now)
    with closing(Authority(path, PLANS, "contract")) as db, closing(DecisionReader(path, PLANS, "contract")) as reader:
        epoch = db.acquire("a", "owner", ttl_ms=10)
        first = commit(db, epoch)

        def interrupt():
            assert reader.read("a") == [first]
            assert reader.read("a", after=1) == []
            raise RuntimeError("interrupted")

        with pytest.raises(RuntimeError, match="interrupted"):
            commit(db, epoch, 1, offset=6, before_commit=interrupt, renew_ms=1000)
        assert reader.read("a") == [first] and db.position("a") == 3
        now = 110
        assert db.acquire("a", "peer") == epoch + 1


def test_reader_resumes_by_day_across_retries_runs_and_publication(path):
    with closing(Authority(path, PLANS, "contract")) as db:
        epoch = db.acquire("a", "owner")
        with closing(DecisionReader(path, PLANS, "contract")) as reader:
            assert reader.read("a") == []
            first = commit(db, epoch)
            assert reader.read("a", limit=1) == [first]
            assert reader.read("b") == []
        db.mark_sent("a", "owner", epoch, first["id"])
        assert commit(db, epoch, offset=5, raw=b"retry") == first
        other = commit(db, db.acquire("b", "owner"), run="b")
        second = commit(db, epoch, 1, offset=7)
        with closing(DecisionReader(path, dict(reversed(PLANS.items())), "contract")) as reader:
            assert reader.read("a", limit=1) == [first]
            assert reader.read("a", after=1) == [second]
            assert reader.read("a", after=2) == []
            assert reader.read("b") == [other]
            assert db.pending("a", "owner", epoch) == [canonical(second)]
            with pytest.raises(sqlite3.OperationalError):
                reader._db.execute("CREATE TABLE unexpected(id INTEGER)")


def test_reader_rejects_missing_db_wrong_binding_and_invalid_cursors(path):
    with pytest.raises(sqlite3.OperationalError):
        DecisionReader(path, PLANS, "contract")
    assert not path.exists()
    with closing(Authority(path, PLANS, "contract")) as db:
        commit(db, db.acquire("a", "owner"))
    for plans, contract in [(PLANS, "other"), ({"a": PLANS["a"]}, "contract")]:
        with pytest.raises(ValueError, match="plan or contract"):
            DecisionReader(path, plans, contract)
    with closing(DecisionReader(path, PLANS, "contract")) as reader:
        for args in [("unknown", 0, 1), ("a", 2, 1), ("a", -1, 1), ("a", True, 1),
                     ("a", 0, False), ("a", 0, 0), ("a", 0, -1)]:
            with pytest.raises(ValueError):
                reader.read(*args)


@pytest.mark.parametrize("tamper", [
    "UPDATE authority SET binding=x'00'",
    "UPDATE decisions SET raw=x'00'",
    "UPDATE decisions SET sent=1",
    "UPDATE decisions SET id='other'",
    "UPDATE decisions SET day='2020-04-13'",
    "UPDATE runs SET days=0 WHERE run='a'",
    "UPDATE runs SET position=4 WHERE run='a'",
    "UPDATE runs SET epoch=0 WHERE run='a'",
    "DELETE FROM inputs",
    "DELETE FROM decisions",
])
def test_reader_detects_corruption_after_connecting(path, tamper):
    with closing(Authority(path, PLANS, "contract")) as db:
        commit(db, db.acquire("a", "owner"))
    with closing(DecisionReader(path, PLANS, "contract")) as reader:
        with closing(sqlite3.connect(path)) as db:
            db.execute(tamper)
            db.commit()
        with pytest.raises(ValueError):
            reader.read("a")
