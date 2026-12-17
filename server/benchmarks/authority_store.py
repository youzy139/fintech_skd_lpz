"""Fenced SQLite authority and transactional outbox for isolated replay only."""
from __future__ import annotations

from contextlib import contextmanager
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
from time import monotonic

from .confirmation_store import _validate_plan


class LeaseBusy(ValueError):
    pass


class LeaseLost(ValueError):
    pass


def canonical(value) -> bytes:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def event_id(run: str, day: str, contract: str) -> str:
    return sha256(canonical([run, day, contract])).hexdigest()


def _seal(raw, message, sent):
    return sha256(sha256(raw).digest() + message + bytes([sent])).hexdigest()


def _payload(proof, result):
    if not isinstance(proof, dict) or not isinstance(proof.get("business_digest"), str) or not proof["business_digest"]:
        raise ValueError("missing business digest")
    if not isinstance(result, dict):
        raise ValueError("invalid result")


def _checked_decision(row, contract, run, day, offset, previous_epoch, epoch):
    if (not isinstance(row["message"], bytes) or not isinstance(row["raw"], bytes)
            or row["sent"] not in (0, 1)):
        raise ValueError("corrupt decision bytes")
    data = json.loads(row["message"])
    if (not isinstance(data, dict) or row["run"] != run or row["day"] != day
            or row["id"] != event_id(run, day, contract)
            or type(offset) is not int or offset < 0
            or type(data.get("epoch")) is not int or not max(1, previous_epoch) <= data["epoch"] <= epoch
            or _seal(row["raw"], row["message"], row["sent"]) != row["seal"]):
        raise ValueError("corrupt decision")
    _payload(data.get("proof"), data.get("result"))
    expected = dict(id=row["id"], run=run, day=day, contract=contract, epoch=data["epoch"], offset=offset,
                    proof=data["proof"], result=data["result"])
    if row["message"] != canonical(expected):
        raise ValueError("inconsistent outbox message")
    return data


class Authority:
    def __init__(self, path: Path, plans: dict[str, list[str]], contract: str):
        if not isinstance(contract, str) or not contract:
            raise ValueError("missing contract")
        self._plans = _validate_plan(plans)
        self._contract = contract
        binding = canonical([contract, self._plans])
        self._db = sqlite3.connect(path, isolation_level=None)
        self._db.row_factory = sqlite3.Row
        try:
            with self._db as db:
                db.execute("PRAGMA synchronous=FULL")
                db.execute("PRAGMA foreign_keys=ON")
                db.execute("BEGIN IMMEDIATE")
                if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table'").fetchone():
                    self._initialize(binding)
                stored = db.execute("SELECT binding FROM authority WHERE id=1").fetchone()
                if not stored or stored[0] != binding:
                    raise ValueError("run plan or contract changed")
                self._verify()
        except BaseException:
            self.close()
            raise

    def _initialize(self, binding):
        db = self._db
        db.execute("CREATE TABLE authority(id INTEGER PRIMARY KEY CHECK(id=1), binding BLOB NOT NULL)")
        db.execute("INSERT INTO authority VALUES(1, ?)", (binding,))
        db.execute("""CREATE TABLE runs(
            run TEXT PRIMARY KEY, owner TEXT, epoch INTEGER NOT NULL, expires INTEGER NOT NULL,
            position INTEGER NOT NULL, days INTEGER NOT NULL)""")
        db.executemany("INSERT INTO runs VALUES (?, NULL, 0, 0, 0, 0)", [(run,) for run in self._plans])
        # Each immutable decision is its own outbox entry. A retry only changes the input cursor.
        db.execute("""CREATE TABLE decisions(
            run TEXT NOT NULL REFERENCES runs, day TEXT NOT NULL, id TEXT UNIQUE NOT NULL,
            raw BLOB NOT NULL, message BLOB NOT NULL, sent INTEGER NOT NULL CHECK(sent IN (0,1)),
            seal TEXT NOT NULL, PRIMARY KEY(run, day))""")
        db.execute("""CREATE TABLE inputs(
            run TEXT NOT NULL, offset INTEGER NOT NULL CHECK(offset>=0), day TEXT NOT NULL,
            PRIMARY KEY(run, offset), FOREIGN KEY(run, day) REFERENCES decisions(run, day))""")

    def _verify(self):
        runs = {row["run"]: row for row in self._db.execute("SELECT * FROM runs")}
        if runs.keys() != self._plans.keys() or self._db.execute("PRAGMA foreign_key_check").fetchone():
            raise ValueError("inconsistent run bindings")
        for run, state in runs.items():
            if (type(state["epoch"]) is not int or state["epoch"] < 0
                    or type(state["expires"]) is not int or state["expires"] < 0
                    or bool(state["epoch"]) != bool(state["expires"])
                    or bool(state["owner"]) != bool(state["epoch"])):
                raise ValueError("invalid durable lease")
            seen = {}
            position = 0
            for offset, day in self._db.execute("SELECT offset, day FROM inputs WHERE run=? ORDER BY offset", (run,)):
                seen.setdefault(day, offset)
                position = offset + 1
            rows = list(self._db.execute("SELECT * FROM decisions WHERE run=? ORDER BY day", (run,)))
            if (state["position"] != position or len(rows) != state["days"] or len(rows) != len(seen)
                    or tuple(seen) != self._plans[run][:len(rows)]):
                raise ValueError("inconsistent progress")
            epoch = 0
            for row, (day, offset) in zip(rows, seen.items()):
                epoch = _checked_decision(row, self._contract, run, day, offset, epoch, state["epoch"])["epoch"]

    def _state(self, run):
        row = self._db.execute("SELECT * FROM runs WHERE run=?", (run,)).fetchone()
        if not row:
            raise ValueError("unknown run")
        return row

    def _now(self):
        return self._db.execute("SELECT ROUND((julianday('now') - 2440587.5) * 86400000)").fetchone()[0]

    def _expiry(self, owner, ttl_ms, now):
        if not isinstance(owner, str) or not owner or type(ttl_ms) is not int or ttl_ms <= 0:
            raise ValueError("invalid lease")
        return now + ttl_ms

    def acquire(self, run, owner, ttl_ms=5000) -> int:
        with self._db as db:
            db.execute("BEGIN IMMEDIATE")
            state = self._state(run)
            now = self._now()
            if state["expires"] > now:
                raise LeaseBusy("lease busy")
            epoch = state["epoch"] + 1
            db.execute("UPDATE runs SET owner=?, epoch=?, expires=? WHERE run=?",
                       (owner, epoch, self._expiry(owner, ttl_ms, now), run))
        return epoch

    def _lease(self, run, owner, epoch, now):
        state = self._state(run)
        if (state["owner"] != owner or type(epoch) is not int or state["epoch"] != epoch
                or state["expires"] <= now):
            raise LeaseLost("lease lost")
        return state

    @contextmanager
    def _fenced(self, run, owner, epoch, *, renew_ms=None):
        with self._db as db:
            started = monotonic()
            db.execute("BEGIN IMMEDIATE")
            self.lock_ms = (monotonic() - started) * 1000
            yield self._lease(run, owner, epoch, self._now())
            now = self._now()
            self._lease(run, owner, epoch, now)
            # Never let the renewal itself mask an expiry during the write.
            if renew_ms is not None:
                db.execute("UPDATE runs SET expires=? WHERE run=?", (self._expiry(owner, renew_ms, now), run))

    def renew(self, run, owner, epoch, ttl_ms=5000):
        with self._db as db:
            db.execute("BEGIN IMMEDIATE")
            now = self._now()
            self._lease(run, owner, epoch, now)
            db.execute("UPDATE runs SET expires=? WHERE run=?", (self._expiry(owner, ttl_ms, now), run))

    def commit(self, run, owner, epoch, day, offset, raw: bytes, proof: dict, result: dict, *,
               before_commit=None, renew_ms=None) -> dict:
        if type(offset) is not int or not 0 <= offset < 2**63 - 1 or not isinstance(raw, bytes) or not raw:
            raise ValueError("invalid candidate")
        _payload(proof, result)
        db = self._db
        with self._fenced(run, owner, epoch, renew_ms=renew_ms) as state:
            prior = db.execute("SELECT message FROM decisions WHERE run=? AND day=?", (run, day)).fetchone()
            if prior:
                data = json.loads(prior[0])
                if (proof["business_digest"] != data["proof"]["business_digest"]
                        or canonical(result) != canonical(data["result"])):
                    raise ValueError("conflicting decision")
            else:
                days = self._plans[run]
                if state["days"] >= len(days) or days[state["days"]] != day:
                    raise ValueError("out-of-order decision")
                key = event_id(run, day, self._contract)
                data = dict(id=key, run=run, day=day, contract=self._contract, epoch=epoch, offset=offset,
                            proof=proof, result=result)
                message = canonical(data)
                db.execute("INSERT INTO decisions VALUES (?,?,?,?,?,0,?)",
                           (run, day, key, raw, message, _seal(raw, message, 0)))
                db.execute("UPDATE runs SET days=days+1 WHERE run=?", (run,))
            if offset < state["position"]:
                old = db.execute("SELECT day FROM inputs WHERE run=? AND offset=?", (run, offset)).fetchone()
                if not old or old[0] != day:
                    raise ValueError("unexpected offset")
            else:
                db.execute("INSERT INTO inputs VALUES (?,?,?)", (run, offset, day))
                db.execute("UPDATE runs SET position=? WHERE run=?", (offset + 1, run))
            if before_commit is not None:
                before_commit()
        return data

    def history(self, run) -> list[dict]:
        self._state(run)
        rows = self._db.execute("SELECT message, raw FROM decisions WHERE run=? ORDER BY day", (run,))
        return [dict(json.loads(message), raw=raw) for message, raw in rows]

    def position(self, run) -> int:
        return self._state(run)["position"]

    def pending(self, run, owner, epoch) -> list[bytes]:
        with self._fenced(run, owner, epoch):
            rows = self._db.execute("SELECT message FROM decisions WHERE run=? AND sent=0 ORDER BY day", (run,))
            return [row[0] for row in rows]

    def mark_sent(self, run, owner, epoch, event_id, *, before_commit=None):
        with self._fenced(run, owner, epoch):
            row = self._db.execute("SELECT raw, message FROM decisions WHERE run=? AND id=?", (run, event_id)).fetchone()
            if not row:
                raise ValueError("unknown event")
            self._db.execute("UPDATE decisions SET sent=1, seal=? WHERE run=? AND id=?",
                             (_seal(row["raw"], row["message"], 1), run, event_id))
            if before_commit is not None:
                before_commit()

    def close(self):
        self._db.close()


class DecisionReader:
    """Read committed days independently of outbox publication or Kafka retries."""

    def __init__(self, path: Path, plans: dict[str, list[str]], contract: str):
        if not isinstance(contract, str) or not contract:
            raise ValueError("missing contract")
        self._plans = _validate_plan(plans)
        self._contract = contract
        self._binding = canonical([contract, self._plans])
        uri = Path(path).resolve().as_uri() + "?mode=ro"
        self._db = sqlite3.connect(uri, uri=True, isolation_level=None)
        self._db.row_factory = sqlite3.Row
        try:
            self._check_binding()
        except BaseException:
            self.close()
            raise

    def _check_binding(self):
        stored = self._db.execute("SELECT binding FROM authority WHERE id=1").fetchone()
        if not stored or stored[0] != self._binding:
            raise ValueError("run plan or contract changed")

    def read(self, run: str, after: int = 0, limit: int = 64) -> list[dict]:
        """The cursor counts distinct, already applied days in this run."""
        if not isinstance(run, str) or run not in self._plans:
            raise ValueError("unknown run")
        if type(after) is not int or after < 0 or type(limit) is not int or limit <= 0:
            raise ValueError("invalid decision cursor or limit")
        days = self._plans[run]
        with self._db as db:
            # Capture progress and the page in one snapshot, then release the read lock.
            db.execute("BEGIN")
            self._check_binding()
            state = db.execute("SELECT days, epoch, position FROM runs WHERE run=?", (run,)).fetchone()
            if (not state or type(state["days"]) is not int or type(state["epoch"]) is not int
                    or not after <= state["days"] <= len(days) or state["epoch"] < 0):
                raise ValueError("invalid decision cursor or progress")
            count = state["days"]
            origins = db.execute("""SELECT day, MIN(offset), MAX(offset) FROM inputs
                                    WHERE run=? GROUP BY day ORDER BY MIN(offset)""", (run,)).fetchall()
            if (tuple(row[0] for row in origins) != days[:count]
                    or max((row[2] + 1 for row in origins), default=0) != state["position"]
                    or db.execute("SELECT COUNT(*) FROM decisions WHERE run=?", (run,)).fetchone()[0] != count):
                raise ValueError("inconsistent decision progress")
            if after == count:
                return []
            # Include the preceding decision to check epoch order across a reconnect.
            start, stop = max(0, after - 1), min(after + limit, count)
            rows = db.execute("SELECT * FROM decisions WHERE run=? ORDER BY day LIMIT ? OFFSET ?",
                              (run, stop - start, start)).fetchall()
        page = []
        epoch = 0
        for index, row in enumerate(rows, start):
            item = _checked_decision(row, self._contract, run, days[index], origins[index][1], epoch, state["epoch"])
            epoch = item["epoch"]
            if index >= after:
                page.append(item)
        return page

    def close(self):
        self._db.close()
