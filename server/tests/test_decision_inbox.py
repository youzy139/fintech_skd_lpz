from __future__ import annotations

from contextlib import closing
from hashlib import sha256
import json
import sqlite3

import pytest

from server.benchmarks.authority_store import Authority, canonical, event_id
from server.benchmarks.decision_inbox import DecisionInbox


A, B = "run-a", "run-b"
FIRST, SECOND = "2024-03-01", "2024-03-04"
PLANS = {A: [FIRST, SECOND], B: [FIRST]}
CONTRACT = "contract-test"


def message(run=A, day=FIRST):
    return dict(id=event_id(run, day, CONTRACT), run=run, day=day, contract=CONTRACT,
                result={"time": day, "value": None},
                proof=dict(run=run, day=day, contract=CONTRACT, business_digest=sha256(day.encode()).hexdigest()),
                epoch=1, offset=40 if day == FIRST else 48)


@pytest.fixture
def inbox(tmp_path):
    with closing(DecisionInbox(tmp_path / "inbox.db", PLANS, CONTRACT)) as receiver:
        yield receiver


def test_outbox_resend_after_restart_applies_once_but_tracks_every_delivery(tmp_path):
    path = tmp_path / "inbox.db"
    item = message()
    with closing(Authority(tmp_path / "authority.db", PLANS, CONTRACT)) as producer:
        epoch = producer.acquire(A, "owner")
        producer.commit(A, "owner", epoch, FIRST, item["offset"], b"candidate", item["proof"], item["result"])
        value, = producer.pending(A, "owner", epoch)
        with closing(DecisionInbox(path, PLANS, CONTRACT)) as receiver:
            assert receiver.position(A) == 0
            assert receiver.accept(A, 0, value) is True
            assert receiver.position(A) == 1
        retry, = producer.pending(A, "owner", epoch)
        with closing(DecisionInbox(path, PLANS, CONTRACT)) as receiver:
            assert receiver.accept(A, 0, retry) is False
            assert receiver.accept(A, 1, retry) is False
            assert receiver.history(A) == [item]
            assert receiver.position(A) == 2
            assert receiver.accept(B, 0, canonical(message(B))) is True
            assert receiver.accept(A, 2, canonical(message(A, SECOND))) is True
            assert receiver.accept(A, 3, retry) is False
    with closing(DecisionInbox(path, PLANS, CONTRACT)) as receiver:
        assert receiver.position(A) == 4
        assert receiver.position(B) == 1
        assert receiver.history(A) == [item, message(A, SECOND)]
        assert receiver.history(B) == [message(B)]


def test_day_order_offset_gaps_and_reassignment_fail_without_advancing(inbox):
    first, second = canonical(message()), canonical(message(A, SECOND))
    for offset, value in [(1, first), (0, second), (-1, first), (False, first), (0, canonical(message(B)))]:
        with pytest.raises(ValueError):
            inbox.accept(A, offset, value)
    assert inbox.history(A) == []
    assert inbox.position(A) == 0
    assert inbox.accept(A, 0, first)
    with pytest.raises(ValueError):
        inbox.accept(A, 2, first)
    assert inbox.accept(A, 1, second)
    with pytest.raises(ValueError):
        inbox.accept(A, 0, second)
    assert inbox.position(A) == 2
    assert inbox.history(A) == [message(), message(A, SECOND)]


def test_duplicates_require_identical_bytes_at_original_and_new_offsets(inbox):
    original = canonical(message())
    assert inbox.accept(A, 0, original)
    for offset in (0, 1):
        for changed in (original + b" ", canonical(dict(message(), epoch=2)), canonical(dict(message(), result={}))):
            with pytest.raises(ValueError):
                inbox.accept(A, offset, changed)
    assert inbox.position(A) == 1
    assert inbox.history(A) == [message()]


@pytest.mark.parametrize("change", [
    {"id": event_id(B, FIRST, CONTRACT)}, {"contract": "other"}, {"day": SECOND},
    {"epoch": 0}, {"offset": True}, {"offset": -1}, {"result": None}, {"proof": {}},
])
def test_invalid_decision_envelope(inbox, change):
    with pytest.raises(ValueError):
        inbox.accept(A, 0, canonical(message() | change))
    assert inbox.position(A) == 0
    assert inbox.history(A) == []


@pytest.mark.parametrize("change", [
    {"run": B}, {"contract": "other"}, {"day": SECOND}, {"business_digest": "invalid"},
])
def test_proof_is_bound_to_the_decision(inbox, change):
    item = message()
    item["proof"].update(change)
    with pytest.raises(ValueError):
        inbox.accept(A, 0, canonical(item))
    assert inbox.position(A) == 0


def test_invalid_json_or_unknown_run_never_advances(inbox):
    for value in [b"\xff", b"[]", b'{"epoch":1,' + canonical(message())[1:],
                  json.dumps(dict(message(), result={"value": float("nan")})).encode()]:
        with pytest.raises(ValueError):
            inbox.accept(A, 0, value)
    assert inbox.position(A) == 0
    for action in (inbox.position, inbox.history):
        with pytest.raises(ValueError):
            action("unregistered")
    with pytest.raises(ValueError):
        inbox.accept("unregistered", 0, canonical(message("unregistered")))


def test_persistence_error_rolls_back_application_and_seek_together(tmp_path):
    path = tmp_path / "inbox.db"
    with closing(DecisionInbox(path, PLANS, CONTRACT)) as receiver:
        with closing(sqlite3.connect(path)) as db:
            db.execute("""CREATE TRIGGER fail_before_position BEFORE INSERT ON deliveries
                          BEGIN SELECT RAISE(ABORT, 'injected failure'); END""")
        with pytest.raises(sqlite3.IntegrityError, match="injected failure"):
            receiver.accept(A, 0, canonical(message()))
    with closing(DecisionInbox(path, PLANS, CONTRACT)) as receiver:
        assert receiver.position(A) == 0
        assert receiver.history(A) == []


def test_reopening_rejects_changed_bindings_or_mutated_history(tmp_path):
    path = tmp_path / "inbox.db"
    with closing(DecisionInbox(path, PLANS, CONTRACT)) as receiver:
        receiver.accept(A, 0, canonical(message()))
    for plans, contract in [(PLANS, "other"), ({A: [FIRST]}, CONTRACT)]:
        with pytest.raises(ValueError):
            DecisionInbox(path, plans, contract)
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("UPDATE decisions SET value=?", (canonical(dict(message(), result={})),))
    with pytest.raises(ValueError, match="corrupt"):
        DecisionInbox(path, PLANS, CONTRACT)
