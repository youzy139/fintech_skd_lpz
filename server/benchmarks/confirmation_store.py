"""Crash-safe receipts for the isolated resident replay benchmark."""
from __future__ import annotations

from datetime import date
from hashlib import sha256
import json
from pathlib import Path
import sqlite3


def _validate_plan(runs):
    if not isinstance(runs, dict) or not runs:
        raise ValueError("missing run plan")
    for run, days in runs.items():
        if not isinstance(run, str) or not run or not isinstance(days, list) or not days:
            raise ValueError("invalid run plan")
        if any(not isinstance(day, str) or date.fromisoformat(day).isoformat() != day for day in days):
            raise ValueError("expected ISO dates")
        if sorted(set(days)) != days:
            raise ValueError("expected strictly increasing dates")
    return {run: tuple(days) for run, days in runs.items()}


def _window(value, run, plan):
    if not isinstance(value, bytes):
        raise ValueError("expected Kafka bytes")
    data = json.loads(value.decode("utf-8"))
    if not isinstance(data, dict) or data.get("run_id") != run or data.get("session_id") != "rt-resident-v1":
        raise ValueError("unexpected run or session")
    day = data.get("event_time")
    if day not in plan:
        raise ValueError("unexpected date")
    start = (date.fromisoformat(day) - date(1970, 1, 1)).days * 86400000
    for field, expected in (("window_start", start), ("window_end", start + 86400000)):
        if type(data.get(field)) is not int or data[field] != expected:
            raise ValueError("unexpected window boundary")
    return day


def _receipt(row):
    return dict(run=row["run"], kind=row["kind"], day=row["day"], offset=row["offset"],
                digest=row["digest"], conflict=bool(row["conflict"]))


class Ledger:
    """Only out receipts confirm a date. Candidate receipts can never replace them."""

    def __init__(self, path: Path, runs: dict[str, list[str]]):
        self._runs = _validate_plan(runs)
        plan = json.dumps(self._runs, sort_keys=True, separators=(",", ":"))
        self._db = sqlite3.connect(path, isolation_level=None)
        self._db.row_factory = sqlite3.Row
        try:
            with self._db as db:
                db.execute("PRAGMA synchronous=FULL")
                db.execute("PRAGMA foreign_keys=ON")
                db.execute("BEGIN IMMEDIATE")
                if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table'").fetchone():
                    db.execute("CREATE TABLE plan (id INTEGER PRIMARY KEY CHECK(id=1), runs TEXT NOT NULL)")
                    db.execute("INSERT INTO plan VALUES (1, ?)", (plan,))
                    db.execute("""CREATE TABLE receipts (
                        run TEXT NOT NULL, kind TEXT NOT NULL, day TEXT NOT NULL,
                        offset INTEGER NOT NULL, value BLOB NOT NULL, digest TEXT NOT NULL,
                        conflict INTEGER NOT NULL, PRIMARY KEY(run, kind, day)
                    )""")
                    # Offset gaps are legal. Retain duplicate offsets without duplicating receipts.
                    db.execute("""CREATE TABLE deliveries (
                        run TEXT NOT NULL, kind TEXT NOT NULL, offset INTEGER NOT NULL, day TEXT NOT NULL,
                        PRIMARY KEY(run, kind, offset),
                        FOREIGN KEY(run, kind, day) REFERENCES receipts(run, kind, day)
                    )""")
                stored = db.execute("SELECT runs FROM plan WHERE id=1").fetchone()
                if not stored or stored["runs"] != plan:
                    raise ValueError("ledger run plan changed")
                self._verify()
        except BaseException:
            self.close()
            raise

    def _verify(self):
        seen = {}
        for row in self._db.execute("SELECT * FROM receipts ORDER BY rowid"):
            key = row["run"], row["kind"]
            self._check_key(*key)
            days = self._runs[row["run"]]
            day = _window(row["value"], row["run"], days)
            digest = sha256(row["value"]).hexdigest()
            if row["day"] != day or row["digest"] != digest:
                raise ValueError("corrupt receipt")
            other = seen.get((row["run"], "out" if row["kind"] == "candidate" else "candidate"), {})
            conflict = day in other and other[day] != digest
            previous = seen.setdefault(key, {})
            if day != days[len(previous)] or row["conflict"] != int(conflict):
                raise ValueError("inconsistent receipt order or conflict")
            previous[day] = digest
        for run, kind in seen:
            firsts = self._db.execute("""SELECT day, MIN(offset) AS first_offset FROM deliveries
                WHERE run=? AND kind=? GROUP BY day ORDER BY first_offset""", (run, kind))
            persisted = self._db.execute("SELECT day, offset FROM receipts WHERE run=? AND kind=? ORDER BY rowid",
                                         (run, kind))
            if [tuple(row) for row in firsts] != [tuple(row) for row in persisted]:
                raise ValueError("inconsistent delivery offsets")
        if self._db.execute("PRAGMA foreign_key_check").fetchone():
            raise ValueError("orphaned delivery")

    def _check_key(self, run, kind):
        if run not in self._runs or kind not in ("out", "candidate"):
            raise ValueError("unknown run or input")

    def position(self, run: str, kind: str) -> int:
        self._check_key(run, kind)
        last = self._db.execute("SELECT MAX(offset) FROM deliveries WHERE run=? AND kind=?", (run, kind)).fetchone()[0]
        return 0 if last is None else last + 1

    def record(self, run: str, kind: str, offset: int, value: bytes, *, before_commit=None) -> dict:
        self._check_key(run, kind)
        if type(offset) is not int or not 0 <= offset < 2**63 - 1:
            raise ValueError("invalid Kafka offset")
        days = self._runs[run]
        day = _window(value, run, days)
        key = run, kind, day
        with self._db as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT * FROM receipts WHERE run=? AND kind=? AND day=?", key).fetchone()
            if row and row["value"] != value:
                raise ValueError("conflicting payload for a recorded date")
            if offset < self.position(run, kind):
                prior = db.execute("SELECT day FROM deliveries WHERE run=? AND kind=? AND offset=?",
                                   (run, kind, offset)).fetchone()
                if not prior or prior["day"] != day or not row:
                    raise ValueError("unexpected Kafka offset")
                return _receipt(row)
            if not row:
                index = db.execute("SELECT COUNT(*) FROM receipts WHERE run=? AND kind=?", (run, kind)).fetchone()[0]
                if index >= len(days) or day != days[index]:
                    raise ValueError("out-of-order date")
                peer = db.execute("SELECT value FROM receipts WHERE run=? AND kind!=? AND day=?", key).fetchone()
                conflict = peer is not None and peer["value"] != value
                db.execute("INSERT INTO receipts VALUES (?,?,?,?,?,?,?)",
                           (*key, offset, value, sha256(value).hexdigest(), conflict))
                row = db.execute("SELECT * FROM receipts WHERE run=? AND kind=? AND day=?", key).fetchone()
            db.execute("INSERT INTO deliveries VALUES (?,?,?,?)", (run, kind, offset, day))
            if before_commit is not None:
                before_commit()
        return _receipt(row)

    def receipts(self) -> list[dict]:
        return [_receipt(row) for row in self._db.execute("SELECT * FROM receipts ORDER BY rowid")]

    def close(self):
        self._db.close()
