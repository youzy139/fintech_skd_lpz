"""Run-scoped decision authority for the private P4 stack.

One lease holder, one FULL transaction, two independent cursors. The outbox
references immutable Journal rows. No Kafka transaction is acknowledged here.
"""
from __future__ import annotations

from copy import copy
from datetime import date
from hashlib import sha256
import json

from .asset_ticks import partition_for
from .p4_partitioned import verify_quote
from .preview_result_service import InvalidCursor, PreviewResultService, ResultPage
from .preview_stream import _encode
from .realtime_features import verify_features


def event_id(run, contract, seq):
    return sha256(f"decision-v1:{run}:{contract}:{seq}".encode()).hexdigest()


def _receipt(run, contract, row, epoch):
    seq = row["seq"]
    identity = event_id(run, contract, seq)
    return (seq, identity, epoch, row["kafka_partition"], row["kafka_offset"],
            sha256(_encode([identity, epoch, row])).digest())


def check_delivery(item, run, contract, seq):
    row = item["payload"]
    term = item["commit_epoch"]
    if (type(term) is not int or term < 1 or row["seq"] != seq or row["run_id"] != run
            or item["event_id"] != event_id(run, contract, seq)
            or item["receipt"] != _receipt(run, contract, row, term)[-1].hex()):
        raise ValueError("invalid business commitment")


class Cursor:
    """Deterministic plan for the dedicated, initially empty input topics."""
    def __init__(self, seed, plan, duplicate_at):
        self.digest = sha256(_encode(seed)).digest()
        self.positions = [0] * len(seed["partitions"])  # Offset 0 is the seed.
        self.plan, self.duplicate_at = plan, duplicate_at
        self.seq = 0

    def advance(self, fact, raw_window=None):
        if self.seq == self.duplicate_at:
            # The recovery probe writes a physical duplicate before the Savepoint.
            self.positions[partition_for(self.plan[0]["code"], len(self.positions))] += 1
        quote = self.plan[self.seq]
        self.seq += 1
        part = partition_for(quote["code"], len(self.positions))
        self.positions[part] += 1
        self.digest = sha256(self.digest + _encode(quote)).digest()
        if (type(fact["kafka_partition"]) is not int or fact["kafka_partition"] != part
                or type(fact["kafka_offset"]) is not int or fact["kafka_offset"] != self.positions[part]
                or fact["seq"] != self.seq or fact["input_offset"] != self.seq
                or fact["source_digest"] != self.digest.hex()
                or any(type(fact[k]) is not type(quote[k]) or fact[k] != quote[k]
                       for k in ("run_id", "code", "day", "revision", "value"))
                or not isinstance(fact["state"], dict)):
            raise ValueError("business source or partition mismatch")
        state = fact["state"]
        cutoff = state.get("trained_through")
        if (state.get("date") != quote["day"] or not isinstance(cutoff, str)
                or date.fromisoformat(cutoff).isoformat() != cutoff or cutoff >= quote["day"]
                or not isinstance(state.get("features"), dict)
                or any(not isinstance(a, dict) or a.get("date") != quote["day"] for a in fact["alerts"])):
            raise ValueError("invalid model or alert horizon")
        verify_features(fact["features"], state["features"])
        if raw_window is not None:
            verify_window(raw_window, quote, fact)


def verify_window(raw, quote, fact):
    if not isinstance(raw, bytes):
        raise ValueError("missing Flink window")
    window = verify_quote(raw, quote, (fact["kafka_partition"], fact["kafka_offset"]))
    if _encode(window["features"]) != _encode(fact["features"]):
        raise ValueError("business features differ from Flink")


class DecisionLedger(PreviewResultService):
    def __init__(self, journal, contract, seed, plan, *, create, duplicate_at=None):
        self.seed, self.plan, self.duplicate_at = seed, plan, duplicate_at
        if create:
            with journal._transaction(write=True) as db:
                if journal._progress()[0] or journal._managed(db):
                    raise ValueError("expected new unmanaged decision journal")
                db.execute("""CREATE TABLE decision_outbox(
                    seq INTEGER PRIMARY KEY, event_id TEXT NOT NULL UNIQUE, epoch INTEGER NOT NULL,
                    partition_id INTEGER NOT NULL, source_offset INTEGER NOT NULL, receipt BLOB NOT NULL,
                    UNIQUE(partition_id,source_offset))""")
        elif not journal._managed():
            raise ValueError("missing decision service")
        super().__init__(journal, seed["run_id"], contract, lease_ttl_ms=15000)

    def _audit(self, db, **kwargs):
        cursor = Cursor(self.seed, self.plan, self.duplicate_at)
        receipts = db.execute("SELECT * FROM decision_outbox ORDER BY seq")
        last_term, current = 0, self._state(db)[1]
        for raw in super()._audit(db, **kwargs):
            fact = json.loads(raw)
            cursor.advance(fact)
            receipt = next(receipts, None)
            if (not receipt or type(receipt[2]) is not int or not max(last_term, 1) <= receipt[2] <= current
                    or receipt != _receipt(self.run, self.contract, fact, receipt[2])):
                raise ValueError("invalid decision outbox prefix")
            last_term = receipt[2]
            yield raw
        if next(receipts, None) is not None:
            raise ValueError("unexpected decision outbox tail")
        self.cursor = cursor

    def append_preview(self, *args, **kwargs):
        raise RuntimeError("business writes require a verified window")

    def decide(self, lease, facts, windows):
        if not 1 <= len(facts) <= 64 or len(windows) != len(facts):
            raise ValueError("invalid decision batch")
        # Advance the private cursor only after SQLite has committed the entire group.
        cursor = copy(self.cursor)
        cursor.positions = self.cursor.positions.copy()
        with self._writer(lease.owner, lease.epoch, None) as (db, _, sealed, _):
            if sealed or self.journal._progress()[0] != cursor.seq:
                raise ValueError("sealed or stale decision cursor")
            receipts = []
            for fact, raw in zip(facts, windows, strict=True):
                seq = fact["seq"]
                if type(seq) is not int or not 1 <= seq <= len(self.plan) or raw is None:
                    raise ValueError("invalid decision identity or window")
                if seq <= self.cursor.seq:
                    verify_window(raw, self.plan[seq - 1], fact)
                    receipt = db.execute("SELECT * FROM decision_outbox WHERE seq=?", (seq,)).fetchone()
                    if not receipt or receipt != _receipt(self.run, self.contract, fact, receipt[2]):
                        raise ValueError("conflicting decision replay")
                else:
                    cursor.advance(fact, raw)
                    receipts.append(_receipt(self.run, self.contract, fact, lease.epoch))
            self._validate_day(facts, self.seed["day"])
            added = self.journal._append(facts, indexed=True)
            if added != len(receipts):
                raise ValueError("business receipt count mismatch")
            db.executemany("INSERT INTO decision_outbox VALUES(?,?,?,?,?,?)", receipts)
        self.cursor = cursor
        return added


class DecisionReader(PreviewResultService):
    """Projection backed by the writer's durable outbox with per-reader resumption."""

    def prefix(self):
        with self.journal._transaction():
            return self.journal._verified(takeover=True, indexed=True)

    def _page(self, after, limit, kind):
        if kind != "COMMITTED":
            return super()._page(after, limit, kind)
        if type(after) is not int or after < 0 or type(limit) is not int or not 1 <= limit <= 100:
            raise InvalidCursor("invalid committed cursor")
        with self.journal._transaction() as db:
            self._ensure_open()
            total, _, tail = self.journal._progress(takeover=True)
            _, term, _, sealed, _ = self._state(db)
            if (sealed and sealed != total or total and db.execute(
                    "SELECT digest FROM service_checks WHERE seq=?", (total,)).fetchone() != (tail,)):
                raise ValueError("invalid committed tail")
            if after > total:
                raise InvalidCursor("committed cursor beyond end")
            size = min(total - after, limit)
            rows = self._rows(db, after, size)
            receipts = db.execute("SELECT * FROM decision_outbox WHERE seq>? ORDER BY seq LIMIT ?", (after, size))
            items = []
            for row, proof in zip(rows, receipts, strict=True):
                if (type(proof[2]) is not int or not 1 <= proof[2] <= term
                        or proof != _receipt(self.run, self.contract, row, proof[2])):
                    raise ValueError("damaged committed page")
                items.append(dict(kind=kind, run_id=self.run, contract=self.contract, source_seq=row["seq"],
                                  seq=row["seq"], payload=row, event_id=proof[1], commit_epoch=proof[2],
                                  receipt=proof[-1].hex()))
            return ResultPage(items, after + size, after + size == total), bool(sealed)
