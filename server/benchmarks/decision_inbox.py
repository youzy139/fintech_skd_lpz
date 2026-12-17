"""Durable receiver for each run's dedicated, contiguous decision topic."""
from __future__ import annotations

from hashlib import sha256
import json
from pathlib import Path
import re
import sqlite3
from time import monotonic

from .authority_store import canonical, event_id
from .confirmation_store import _validate_plan
from .window_proof import _parse


class DecisionInbox:
    """A business day is applied once. Each Kafka offset is recorded separately."""

    def __init__(self, path: Path, plans: dict[str, list[str]], contract: str):
        self._plans = _validate_plan(plans)
        if not isinstance(contract, str) or not contract:
            raise ValueError("missing decision contract")
        self._contract = contract
        binding = canonical([contract, self._plans])
        self._db = sqlite3.connect(path, isolation_level=None)
        try:
            with self._db as db:
                db.execute("PRAGMA synchronous=FULL")
                db.execute("PRAGMA foreign_keys=ON")
                db.execute("BEGIN IMMEDIATE")
                if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table'").fetchone():
                    db.execute("CREATE TABLE inbox_plan (id INTEGER PRIMARY KEY CHECK(id=1), binding BLOB NOT NULL)")
                    db.execute("INSERT INTO inbox_plan VALUES (1, ?)", (binding,))
                    db.execute("""CREATE TABLE decisions (
                        run TEXT NOT NULL, day TEXT NOT NULL, id TEXT NOT NULL UNIQUE,
                        value BLOB NOT NULL, digest BLOB NOT NULL, PRIMARY KEY(run, day)
                    )""")
                    db.execute("""CREATE TABLE deliveries (
                        run TEXT NOT NULL, offset INTEGER NOT NULL, day TEXT NOT NULL,
                        PRIMARY KEY(run, offset), FOREIGN KEY(run, day) REFERENCES decisions(run, day)
                    )""")
                if db.execute("SELECT binding FROM inbox_plan WHERE id=1").fetchone() != (binding,):
                    raise ValueError("decision plan or contract changed")
                self._verify()
        except BaseException:
            self.close()
            raise

    def _days(self, run: str) -> tuple[str, ...]:
        if not isinstance(run, str) or run not in self._plans:
            raise ValueError("unregistered decision run")
        return self._plans[run]

    def _decode(self, run: str, value: bytes) -> dict:
        item = _parse(value)
        if item.get("run") != run or item.get("contract") != self._contract:
            raise ValueError("unexpected decision run or contract")
        day = item.get("day")
        if day not in self._days(run) or item.get("id") != event_id(run, day, self._contract):
            raise ValueError("unexpected decision day or id")
        # The embedded offset identifies a candidate. Only accept()'s offset drives seek.
        for field, minimum in (("epoch", 1), ("offset", 0)):
            if type(item.get(field)) is not int or not minimum <= item[field] < 2**63 - 1:
                raise ValueError(f"invalid decision {field}")
        proof = item.get("proof")
        if not isinstance(item.get("result"), dict) or not isinstance(proof, dict):
            raise ValueError("missing decision result or proof")
        if any(proof.get(key) != item[key] for key in ("run", "day", "contract")):
            raise ValueError("decision proof is for another event")
        digest = proof.get("business_digest")
        if not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest):
            raise ValueError("invalid business digest")
        canonical(item)  # Reject non-finite numbers, including overflowing JSON exponents.
        return item

    def _verify(self):
        if self._db.execute("PRAGMA foreign_key_check").fetchone():
            raise ValueError("orphaned decision delivery")
        applied = {run: set() for run in self._plans}
        positions = dict.fromkeys(self._plans, 0)
        for run, offset, day in self._db.execute("SELECT run, offset, day FROM deliveries ORDER BY run, offset"):
            days = self._days(run)
            seen = applied[run]
            if offset != positions[run] or (day not in seen and (len(seen) >= len(days) or days[len(seen)] != day)):
                raise ValueError("non-contiguous decision history")
            seen.add(day)
            positions[run] += 1
        for run, day, identifier, value, digest in self._db.execute("SELECT run, day, id, value, digest FROM decisions"):
            item = self._decode(run, value)
            if (day not in applied[run] or (item["day"], item["id"]) != (day, identifier)
                    or sha256(value).digest() != digest):
                raise ValueError("corrupt decision history")

    def position(self, run: str) -> int:
        self._days(run)
        last = self._db.execute("SELECT MAX(offset) FROM deliveries WHERE run=?", (run,)).fetchone()[0]
        return 0 if last is None else last + 1

    def accept(self, run: str, offset: int, value: bytes) -> bool:
        days = self._days(run)
        if type(offset) is not int or not 0 <= offset < 2**63 - 1:
            raise ValueError("invalid decision topic offset")
        item = self._decode(run, value)
        day = item["day"]
        with self._db as db:
            started = monotonic()
            db.execute("BEGIN IMMEDIATE")
            self.lock_ms = (monotonic() - started) * 1000
            expected = self.position(run)
            if offset > expected:
                raise ValueError("decision topic offset gap")
            existing = db.execute("SELECT value FROM decisions WHERE run=? AND day=?", (run, day)).fetchone()
            if existing and existing[0] != value:
                raise ValueError("conflicting decision bytes")
            if offset < expected:
                prior = db.execute("SELECT day FROM deliveries WHERE run=? AND offset=?", (run, offset)).fetchone()
                if prior != (day,) or not existing:
                    raise ValueError("decision offset belongs to another event")
                return False
            if not existing:
                count = db.execute("SELECT COUNT(*) FROM decisions WHERE run=?", (run,)).fetchone()[0]
                if count >= len(days) or days[count] != day:
                    raise ValueError("out-of-order decision day")
                db.execute("INSERT INTO decisions VALUES (?,?,?,?,?)",
                           (run, day, item["id"], value, sha256(value).digest()))
            db.execute("INSERT INTO deliveries VALUES (?,?,?)", (run, offset, day))
            return existing is None

    def history(self, run: str) -> list[dict]:
        self._days(run)
        rows = self._db.execute("SELECT value FROM decisions WHERE run=? ORDER BY day", (run,))
        return [json.loads(value) for (value,) in rows]

    def close(self):
        self._db.close()
