"""Durable, single-writer quote previews for the independent streaming benchmark."""
from __future__ import annotations

from collections.abc import Iterator
from contextlib import closing, contextmanager
from datetime import date
from hashlib import sha256
import json
from pathlib import Path
import re
import sqlite3
from threading import RLock
from time import perf_counter
from uuid import uuid4


_FEATURES = {"market_return", "volatility", "momentum", "trend", "correlation", "sample_count"}


def _hex(value, size=64):
    return isinstance(value, str) and len(value) == size and re.fullmatch("[0-9a-f]+", value)


def _encode(row, run):
    if not isinstance(row, dict) or row.get("run_id") != run or not _hex(row.get("source_digest")):
        raise ValueError("invalid run or source digest")
    for key, minimum in (("seq", 1), ("revision", 1), ("input_offset", 0)):
        if type(row.get(key)) is not int or not minimum <= row[key] < 2**63:
            raise ValueError(f"invalid {key}")
    day, code = row.get("day"), row.get("code")
    if (not isinstance(day, str) or date.fromisoformat(day).isoformat() != day
            or not isinstance(code, str) or not code.strip() or type(row.get("value")) not in (float, int)):
        raise ValueError("invalid quote")
    features = row.get("features")
    if (not isinstance(features, dict) or features.keys() != _FEATURES
            or type(features["sample_count"]) is not int or features["sample_count"] < 0
            or any(v is not None and type(v) not in (int, float) for v in features.values())
            or "state" not in row or row["state"] is not None and not isinstance(row["state"], dict)
            or not isinstance(row.get("alerts"), (list, tuple))):
        raise ValueError("invalid preview")
    return json.dumps(row, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


class Journal:
    """Reopen fences standalone writers. Managed journals transfer on lease acquisition."""

    def __init__(self, path: Path, run: str, contract: str, *, create: bool):
        if not _hex(run, 32) or not _hex(contract) or type(create) is not bool:
            raise ValueError("invalid journal binding")
        self._run = run
        self._binding = sha256(f"preview-v1:{run}:{contract}".encode()).digest()
        self._owner = uuid4().hex
        if create:
            with path.open("xb"):
                pass
        elif not path.is_file():
            raise FileNotFoundError(path)
        self._lock = RLock()
        self.measure_writes = False
        self._uri = path.resolve().as_uri()
        self._db = sqlite3.connect(self._uri + "?mode=rw", uri=True,
                                   isolation_level=None, check_same_thread=False)
        try:
            with self._db as db:
                mode = db.execute("PRAGMA journal_mode=WAL" if create else "PRAGMA journal_mode").fetchone()[0]
                if mode != "wal":
                    raise ValueError("journal requires WAL")
                db.execute("PRAGMA synchronous=FULL")
                db.execute("BEGIN IMMEDIATE")
                if create:
                    db.execute("""CREATE TABLE progress(
                        id INTEGER PRIMARY KEY CHECK(id=1), binding BLOB NOT NULL, owner TEXT NOT NULL,
                        seq INTEGER NOT NULL, offset INTEGER NOT NULL, digest BLOB NOT NULL)""")
                    db.execute("""CREATE TABLE previews(
                        seq INTEGER PRIMARY KEY, day TEXT NOT NULL, code TEXT NOT NULL, revision INTEGER NOT NULL,
                        payload BLOB NOT NULL, UNIQUE(day, code, revision))""")
                    db.execute("INSERT INTO progress VALUES(1, ?, ?, 0, -1, ?)",
                               (self._binding, self._owner, self._binding))
                else:
                    managed = self._managed()
                    for _ in self._scan(db, takeover=True, indexed=managed):
                        pass
                    if not managed:
                        db.execute("UPDATE progress SET owner=? WHERE id=1", (self._owner,))
        except BaseException:
            self.close()
            raise

    @contextmanager
    def _transaction(self, *, write=False):
        with self._lock, self._db as db:
            if write and self.measure_writes:
                self.begin_requested = perf_counter()
            db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            if write and self.measure_writes:
                self.begin_returned = perf_counter()
                self.begin_ms = (self.begin_returned - self.begin_requested) * 1000
            yield db
            if write and self.measure_writes:
                self.commit_requested = perf_counter()
        if write and self.measure_writes:
            self.commit_returned = perf_counter()

    def _managed(self, db=None):
        db = self._db if db is None else db
        version = db.execute("PRAGMA user_version").fetchone()[0]
        attached = db.execute(
            "SELECT count(*) FROM sqlite_master WHERE type='table' AND name IN ('service_state','service_checks')"
        ).fetchone()[0]
        if (version, attached) not in ((0, 0), (1, 2)):
            raise ValueError("damaged result service schema")
        return version == 1

    def _progress(self, takeover=False, *, db=None):
        db = self._db if db is None else db
        state = db.execute("SELECT binding,owner,seq,offset,digest FROM progress WHERE id=1").fetchone()
        if not state or state[0] != self._binding:
            raise ValueError("run or contract changed")
        if not takeover and state[1] != self._owner:
            raise RuntimeError("journal writer superseded")
        return state[2:]

    def _scan(self, db, *, takeover=False, indexed=False):
        """Stream canonical rows, bytes and chain digests inside one transaction."""
        end = self._progress(takeover, db=db)
        yield from self.scan_snapshot(db, self._run, self._binding, end, indexed=indexed)

    @staticmethod
    def scan_snapshot(db, run, binding, end, *, indexed=True):
        """Caller has pinned and checked the progress row in this transaction."""
        # Scan the UNIQUE(day, code, revision) covering index. Increasing seq
        # in revision order is equivalent to increasing revision in seq order,
        # without retaining a map of every asset ever observed.
        previous = None
        for day, code, revision, index in db.execute(
                "SELECT day,code,revision,seq FROM previews ORDER BY day,code,revision"):
            if type(revision) is not int or (
                    previous and previous[:2] == (day, code) and (revision <= previous[2] or index <= previous[3])):
                raise ValueError("damaged preview sequence")
            previous = day, code, revision, index

        seq, offset, digest = 0, -1, binding
        query = ("SELECT p.seq,p.day,p.code,p.revision,p.payload,c.digest FROM previews p "
                 "LEFT JOIN service_checks c ON p.seq=c.seq ORDER BY p.seq" if indexed else
                 "SELECT seq,day,code,revision,payload,NULL FROM previews ORDER BY seq")
        for index, day, code, revision, raw, checksum in db.execute(query):
            item = json.loads(raw)
            if (_encode(item, run) != raw or index != seq + 1
                    or (index, day, code, revision) != (item["seq"], item["day"], item["code"], item["revision"])
                    or item["input_offset"] <= offset):
                raise ValueError("damaged preview sequence")
            seq, offset, digest = index, item["input_offset"], sha256(digest + raw).digest()
            if indexed and checksum != digest:
                raise ValueError("damaged journal page index")
            yield item, raw, digest
        if (seq, offset, digest) != end:
            raise ValueError("damaged journal progress or digest")

    def _verified(self, takeover=False, *, indexed=False):
        return [item for item, _, _ in self._scan(self._db, takeover=takeover, indexed=indexed)]

    def iter_verified(self) -> Iterator[dict]:
        """Audit a WAL snapshot without holding the writer lock or delaying renewals.

        Exhaust this iterator to verify the final progress and digest. On an
        aborted audit close the iterator promptly to release the WAL snapshot.
        """
        with closing(self.iter_verified_bytes()) as rows:
            for item, _ in rows:
                yield item

    def iter_verified_bytes(self) -> Iterator[tuple[dict, bytes]]:
        """The same snapshot, including the already verified canonical SQLite bytes."""
        with closing(sqlite3.connect(self._uri + "?mode=ro", uri=True, isolation_level=None,
                                     check_same_thread=False)) as db:
            db.execute("BEGIN")
            managed = self._managed(db)
            for item, raw, _ in self._scan(db, takeover=managed, indexed=managed):
                yield item, raw

    @contextmanager
    def verified_snapshot(self):
        """Expose the verified scan and its read transaction for a co-located outbox.

        The whole iterator must be consumed before the caller may trust the
        progress and hash chain. Both projections share one SQLite WAL snapshot.
        """
        with closing(sqlite3.connect(self._uri + "?mode=ro", uri=True, isolation_level=None)) as db:
            db.execute("BEGIN")
            if not self._managed(db):
                raise ValueError("decision snapshot requires a managed Journal")
            with closing(self._scan(db, takeover=True, indexed=True)) as rows:
                yield db, rows
                if next(rows, None) is not None:
                    raise ValueError("incomplete Journal snapshot")

    def commit(self, rows: list[dict]) -> int:
        with self._transaction(write=True):
            if self._managed():
                raise RuntimeError("managed journal requires a result service lease")
            return self._append(rows)

    def _append(self, rows: list[dict], *, indexed=False, on_insert=None) -> int:
        """Called within the same write transaction as the lease/phase check."""
        return self._append_encoded(self._encoded(rows), indexed=indexed, on_insert=on_insert)

    def _encoded(self, rows):
        """Freeze validated scalar keys with the exact canonical bytes. Never passed via IPC."""
        for item in rows:
            raw = _encode(item, self._run)
            yield item["seq"], item["input_offset"], item["day"], item["code"], item["revision"], raw

    def _append_encoded(self, rows, *, indexed=False, on_insert=None):
        """Only consume _encoded() within the original fenced write transaction."""
        db = self._db
        seq, offset, digest = self._progress()
        previous, added = None, 0
        for index, input_offset, day, code, revision, raw in rows:
            if previous is not None and index != previous + 1:
                raise ValueError("noncontiguous batch")
            previous = index
            if index <= seq:
                stored = db.execute("SELECT payload FROM previews WHERE seq=?", (index,)).fetchone()
                if stored != (raw,):
                    raise ValueError("conflicting replay")
                continue
            if index != seq + 1 or input_offset <= offset:
                raise ValueError("out of order preview or offset")
            asset = day, code
            prior = db.execute("SELECT MAX(revision) FROM previews WHERE day=? AND code=?", asset).fetchone()[0]
            if prior is not None and revision <= prior:
                raise ValueError("non-increasing asset revision")
            db.execute("INSERT INTO previews VALUES(?,?,?,?,?)", (index, *asset, revision, raw))
            seq, offset, digest = index, input_offset, sha256(digest + raw).digest()
            if indexed:
                db.execute("INSERT INTO service_checks VALUES(?,?)", (seq, digest))
            if on_insert is not None:
                on_insert(raw, digest)
            added += 1
        if added:
            db.execute("UPDATE progress SET seq=?, offset=?, digest=? WHERE id=1", (seq, offset, digest))
        return added

    def read(self) -> list[dict]:
        with self._transaction():
            managed = self._managed()
            return self._verified(takeover=managed, indexed=managed)

    def close(self):
        with self._lock:
            self._db.close()
