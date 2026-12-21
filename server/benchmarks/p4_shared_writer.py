"""Offline shared-WAL writer experiment. Never opens an existing P4 Journal.

The sole writer owns the in-memory queues and the database connection. No
coordination between SQLite files and no publication of PREVIEW or FINAL.
"""
from __future__ import annotations

from collections.abc import Sequence
from contextlib import contextmanager
from copy import copy
from dataclasses import dataclass
from hashlib import sha256
import json
import sqlite3
from time import perf_counter, time_ns
from uuid import uuid4

from .p4_decision import Cursor, _receipt, verify_window
from .preview_journal import _encode, _hex
from .preview_result_service import Lease, LeaseBusy, LeaseLost, PreviewResultService


@dataclass(frozen=True)
class Lane:
    seed: dict
    contract: str
    plan: Sequence[dict]
    duplicate_at: int | None = None

    @property
    def run(self):
        return self.seed["run_id"]

    def cursor(self):
        return Cursor(self.seed, self.plan, self.duplicate_at)


@dataclass(frozen=True)
class Packet:
    run: str
    seq: int
    payload: bytes
    window: bytes

    @property
    def size(self):
        return len(self.payload) + len(self.window)


@dataclass(frozen=True)
class Group:
    ready: int
    size: int
    receipts: dict
    commit_ms: float


def _now():
    return time_ns() // 1_000_000


def _fact(lane, seq, raw):
    fact = json.loads(raw)
    PreviewResultService._validate_day((fact,), lane.seed["day"])
    if _encode(fact, lane.run) != raw or fact["seq"] != seq or seq > len(lane.plan):
        raise ValueError("invalid shared writer payload")
    return fact


class SharedWriter:
    """One fenced owner for the entire declared run set, one cursor per run."""

    def __init__(self, path, lanes, *, create, cross, max_rows=32, max_bytes=256 * 1024, capacity=128):
        self.lanes = {lane.run: lane for lane in lanes}
        if (type(create) is not bool or type(cross) is not bool or len(self.lanes) != len(lanes)
                or not 2 <= len(lanes) <= 8
                or any(not _hex(l.run, 32) or not _hex(l.contract) for l in lanes)
                or type(max_rows) is not int or not 1 <= max_rows <= 64
                or type(max_bytes) is not int or not 1 <= max_bytes <= 1 << 20
                or type(capacity) is not int or not 1 <= capacity <= 128):
            raise ValueError("invalid shared writer setup")
        self.max_rows, self.max_bytes, self.capacity = max_rows, max_bytes, capacity
        self.cross = cross
        self.order = tuple(self.lanes)
        self.start = 0
        self.owner = uuid4().hex
        self.epoch = None
        self.queues = {run: {} for run in self.order}
        if create:
            path.open("xb").close()
        self.db = db = sqlite3.connect(path.resolve().as_uri() + "?mode=rw", uri=True, isolation_level=None)
        try:
            if db.execute("PRAGMA journal_mode=WAL" if create else "PRAGMA journal_mode").fetchone() != ("wal",):
                raise ValueError("shared writer requires WAL")
            db.execute("PRAGMA synchronous=FULL")
            db.execute("PRAGMA foreign_keys=ON")
            if create:
                self._create()
        except BaseException:
            self.close()
            raise

    def close(self):
        self.db.close()

    def _create(self):
        with self.db as db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("""CREATE TABLE writer(id INTEGER PRIMARY KEY CHECK(id=1), owner TEXT,
                       epoch INTEGER NOT NULL CHECK(epoch>=0), expires INTEGER NOT NULL)""")
            db.execute("INSERT INTO writer VALUES(1,NULL,0,0)")
            db.execute("""CREATE TABLE lanes(run TEXT PRIMARY KEY, contract TEXT NOT NULL, seq INTEGER NOT NULL,
                       digest BLOB NOT NULL)""")
            db.executemany("INSERT INTO lanes VALUES(?,?,0,?)", (
                (l.run, l.contract, bytes.fromhex(l.contract)) for l in self.lanes.values()))
            db.execute("""CREATE TABLE facts(run TEXT REFERENCES lanes, seq INTEGER NOT NULL,
                       payload BLOB NOT NULL, digest BLOB NOT NULL, PRIMARY KEY(run,seq)) WITHOUT ROWID""")
            db.execute("""CREATE TABLE outbox(run TEXT, seq INTEGER NOT NULL, event_id TEXT NOT NULL UNIQUE,
                       epoch INTEGER NOT NULL, part INTEGER NOT NULL, position INTEGER NOT NULL,
                       receipt BLOB NOT NULL, PRIMARY KEY(run,seq), UNIQUE(run,part,position),
                       FOREIGN KEY(run,seq) REFERENCES facts) WITHOUT ROWID""")

    def _receipts(self, run, first, last):
        return self.db.execute("""SELECT seq,event_id,epoch,part,position,receipt FROM outbox
                                WHERE run=? AND seq BETWEEN ? AND ? ORDER BY seq""", (run, first, last))

    def _restore(self, lane, epoch):
        # Takeover always replays the entire durable prefix, even after a lost reply.
        run = lane.run
        cursor, chain, previous = lane.cursor(), bytes.fromhex(lane.contract), 0
        receipts = self._receipts(run, 1, len(lane.plan))
        for seq, raw, digest in self.db.execute(
                "SELECT seq,payload,digest FROM facts WHERE run=? ORDER BY seq", (run,)):
            fact = _fact(lane, seq, raw)
            cursor.advance(fact)
            chain = sha256(chain + raw).digest()
            result = next(receipts, None)
            if (chain != digest or not result or not max(1, previous) <= result[2] <= epoch
                    or result != _receipt(run, lane.contract, fact, result[2])):
                raise ValueError("damaged shared decision or outbox")
            previous = result[2]
        if (next(receipts, None) or self.db.execute(
                "SELECT seq,digest FROM lanes WHERE run=?", (run,)).fetchone() != (cursor.seq, chain)):
            raise ValueError("damaged shared progress")
        return cursor, chain

    def acquire(self):
        if self.epoch is not None:
            raise LeaseBusy("writer already acquired")
        with self.db as db:
            db.execute("BEGIN IMMEDIATE")
            epoch, expires = db.execute("SELECT epoch,expires FROM writer WHERE id=1").fetchone()
            if expires > _now():
                raise LeaseBusy("shared writer still active")
            if (dict(db.execute("SELECT run,contract FROM lanes")) != {r: l.contract for r, l in self.lanes.items()}
                    or db.execute("PRAGMA foreign_key_check").fetchone()):
                raise ValueError("changed shared writer binding or dangling receipt")
            state = {r: self._restore(l, epoch) for r, l in self.lanes.items()}
            lease = Lease(self.owner, epoch + 1, _now() + 15_000)
            db.execute("UPDATE writer SET owner=?, epoch=?, expires=?", (self.owner, lease.epoch, lease.expires_at_ms))
        self.state, self.epoch = state, lease.epoch
        return lease

    def _check(self, lease):
        if (self.epoch is None or lease.owner != self.owner or type(lease.epoch) is not int
                or self.epoch != lease.epoch):
            raise LeaseLost("stale shared writer handle")

    @contextmanager
    def _write(self, lease):
        self._check(lease)
        with self.db as db:
            db.execute("BEGIN IMMEDIATE")
            owner, epoch, expires = db.execute("SELECT owner,epoch,expires FROM writer WHERE id=1").fetchone()
            if (owner, epoch) != (self.owner, self.epoch) or expires <= _now():
                raise LeaseLost("shared writer expired or superseded")
            yield db
            if expires <= _now():
                raise LeaseLost("shared writer expired before commit")

    def renew(self, lease):
        with self._write(lease) as db:
            expires = _now() + 15_000
            db.execute("UPDATE writer SET expires=?", (expires,))
        return Lease(self.owner, self.epoch, expires)

    def release(self, lease):
        if any(self.queues.values()):
            raise ValueError("outstanding shared decisions")
        with self._write(lease) as db:
            db.execute("UPDATE writer SET owner=NULL, expires=0")
        self.epoch = None

    def offer(self, lease, packet):
        """Stage immutable bytes. A successful offer never acknowledges a write."""
        self._check(lease)
        run, seq = packet.run, packet.seq
        if (run not in self.lanes or type(seq) is not int or not 1 <= seq <= len(self.lanes[run].plan)
                or type(packet.payload) is not bytes or type(packet.window) is not bytes
                or packet.size > self.max_bytes):
            raise ValueError("invalid or oversized shared packet")
        queue = self.queues[run]
        end = self.state[run][0].seq
        if seq <= end:
            lane = self.lanes[run]
            fact = _fact(lane, seq, packet.payload)
            verify_window(packet.window, lane.plan[seq - 1], fact)
            with self._write(lease) as db:
                durable = db.execute("SELECT payload FROM facts WHERE run=? AND seq=?", (run, seq)).fetchone()
                proof = next(self._receipts(run, seq, seq), None)
                if (durable != (packet.payload,) or not proof or not 1 <= proof[2] <= self.epoch
                        or proof != _receipt(run, lane.contract, fact, proof[2])):
                    raise ValueError("conflicting durable replay")
            return False
        if seq > end + self.capacity:
            raise BufferError("shared lane credit exhausted")
        if seq in queue:
            if queue[seq] != packet:
                raise ValueError("conflicting pending replay")
            return False
        queue[seq] = packet
        return True

    def _select(self):
        # Rotate after the last served lane. A gap only stops its own prefix.
        selected, size, ready, next_start = {}, 0, 0, self.start
        remaining = self.max_rows
        skipped = None
        for index in range(self.start, self.start + len(self.order)):
            run = self.order[index % len(self.order)]
            seq = self.state[run][0].seq + 1
            packing = self.cross or not selected
            while packet := self.queues[run].get(seq):
                ready += 1
                seq += 1
                if not packing or not remaining or size + packet.size > self.max_bytes:
                    if packing and remaining and run not in selected and skipped is None:
                        # A large packet must lead the next group even when
                        # smaller packets from other lanes fit in the gaps.
                        skipped = index % len(self.order)
                    packing = False
                    continue
                selected.setdefault(run, []).append(packet)
                size += packet.size
                remaining -= 1
                next_start = (index + 1) % len(self.order)
        return selected, size, ready, next_start if skipped is None else skipped

    def flush(self, lease):
        """Take only currently available prefixes. Never sleep to fill a transaction."""
        self._check(lease)
        selected, size, ready, next_start = self._select()
        if not selected:
            return None
        updates, receipts = {}, {}
        with self._write(lease) as db:
            for run, packets in selected.items():
                lane = self.lanes[run]
                prior, chain = self.state[run]
                cursor = copy(prior)
                cursor.positions = prior.positions.copy()
                proofs = receipts[run] = []
                for packet in packets:
                    fact = _fact(lane, packet.seq, packet.payload)
                    cursor.advance(fact, packet.window)
                    chain = sha256(chain + packet.payload).digest()
                    db.execute("INSERT INTO facts VALUES(?,?,?,?)", (run, cursor.seq, packet.payload, chain))
                    proofs.append(_receipt(run, lane.contract, fact, self.epoch))
                db.executemany("INSERT INTO outbox VALUES(?,?,?,?,?,?,?)", ((run, *p) for p in proofs))
                changed = db.execute("""UPDATE lanes SET seq=?,digest=? WHERE run=? AND contract=?
                                      AND seq=? AND digest=?""",
                                     (cursor.seq, chain, run, lane.contract, prior.seq, self.state[run][1]))
                if changed.rowcount != 1:
                    raise ValueError("stale shared cursor")
                updates[run] = cursor, chain
            committing = perf_counter()
        commit_ms = (perf_counter() - committing) * 1000
        # Durable receipts only. If a reply is lost, reacquire and recheck the prefix.
        for run, proofs in receipts.items():
            if list(self._receipts(run, proofs[0][0], proofs[-1][0])) != proofs:
                raise ValueError("persisted shared receipts differ")
        self.state.update(updates)
        self.start = next_start
        for run, packets in selected.items():
            for packet in packets:
                del self.queues[run][packet.seq]
        return Group(ready, size, receipts, commit_ms)
