"""Run-scoped decision authority for the private P4 stack.

One lease holder, one FULL transaction, two independent cursors. The outbox
references immutable Journal rows. No Kafka transaction is acknowledged here.
"""
from __future__ import annotations

from copy import copy
from datetime import date
from hashlib import file_digest, sha256
import json
import os
from pathlib import Path
from time import perf_counter as clock

from .asset_ticks import partition_for
from .p4_partitioned import verify_quote
from .p4_stream_trace import snapshot_root
from .preview_journal import _hex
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


class _Manifest:
    """Private to one writer connection. Never a recovery credential."""

    def __init__(self):
        self.digest = sha256()
        self.count = 0
        self.chain = None

    def insert(self, raw, chain):
        if self.count:
            self.digest.update(b"\n")
        self.digest.update(raw)
        self.count += 1
        self.chain = chain

    @staticmethod
    def versions(db):
        # data_version can be compared only on the same connection. It
        # excludes our own commits, so also fence local DML and schema changes.
        return tuple(db.execute(f"PRAGMA {name}").fetchone()[0] for name in (
            "data_version", "schema_version", "temp.schema_version"))

    def bind(self, db, chain):
        self.chain = chain
        self.changes = db.total_changes
        self.versions_at_open = self.versions(db)

    def pending(self):
        manifest = copy(self)
        manifest.digest = self.digest.copy()
        return manifest

    def unchanged(self, db):
        return db.total_changes == self.changes and self.versions_at_open == self.versions(db)


class _SnapshotGuard:
    """Process-private version check, created only at the final audit boundary."""

    def __init__(self, db, binding):
        self.binding = binding
        self.connection = db
        self.changes = db.total_changes
        self.versions = _Manifest.versions(db)
        self.file = Path(db.execute("PRAGMA database_list").fetchone()[2])
        self.stat = self.file.stat()

    def unchanged(self, db):
        return (self.connection is db and self.changes == db.total_changes
                and self.versions == _Manifest.versions(db)
                and self.stat.st_ino != 0 and os.path.samestat(self.stat, self.file.stat()))


class DecisionLedger(PreviewResultService):
    def __init__(self, journal, contract, seed, plan, *, create, duplicate_at=None, seal_pipeline=False,
                 writer_group=None, receipt_fence=None):
        if writer_group not in (None, "trace", "prepare") or writer_group and seal_pipeline:
            raise ValueError("invalid independent writer experiment")
        self.writer_group = writer_group
        self.receipt_fence = receipt_fence
        self.seed, self.plan, self.duplicate_at = seed, plan, duplicate_at
        self.manifest = _Manifest() if seal_pipeline else None
        self._snapshot = self.snapshot_root = None
        self.seal_mode = "unsealed"
        journal.measure_writes = seal_pipeline or writer_group is not None or receipt_fence is not None
        if create:
            with journal._transaction(write=True) as db:
                if journal._progress()[0] or journal._managed(db):
                    raise ValueError("expected new unmanaged decision journal")
                db.execute("""CREATE TABLE decision_outbox(
                    seq INTEGER PRIMARY KEY, event_id TEXT NOT NULL UNIQUE, epoch INTEGER NOT NULL,
                    partition_id INTEGER NOT NULL, source_offset INTEGER NOT NULL, receipt BLOB NOT NULL,
                    UNIQUE(partition_id,source_offset))""")
                if receipt_fence is not None:
                    db.execute("""CREATE TABLE decision_commits(
                        first_seq INTEGER PRIMARY KEY, last_seq INTEGER NOT NULL UNIQUE,
                        epoch INTEGER NOT NULL, txid TEXT NOT NULL UNIQUE)""")
        elif not journal._managed():
            raise ValueError("missing decision service")
        elif bool(journal._db.execute("SELECT 1 FROM sqlite_master WHERE type='table' "
                                      "AND name='decision_commits'").fetchone()) != (receipt_fence is not None):
            raise ValueError("recovery requires matching receipt protocol")
        super().__init__(journal, seed["run_id"], contract, lease_ttl_ms=15000)

    def _audit(self, db, **kwargs):
        cursor = Cursor(self.seed, self.plan, self.duplicate_at)
        restoring = self.manifest is not None and not hasattr(self.manifest, "changes")
        receipts = db.execute("SELECT * FROM decision_outbox ORDER BY seq")
        groups = None
        if self.receipt_fence is not None:
            from .p4_receipt_pipeline import transaction_ids
            groups = transaction_ids(db, self.run, self.contract)
        last_term, current = 0, self._state(db)[1]
        for raw in super()._audit(db, **kwargs):
            fact = json.loads(raw)
            cursor.advance(fact)
            receipt = next(receipts, None)
            if (not receipt or type(receipt[2]) is not int or not max(last_term, 1) <= receipt[2] <= current
                    or receipt != _receipt(self.run, self.contract, fact, receipt[2])):
                raise ValueError("invalid decision outbox prefix")
            last_term = receipt[2]
            if groups is not None and next(groups, ())[:2] != (cursor.seq, last_term):
                raise ValueError("missing FULL transaction boundary")
            if restoring:
                self.manifest.insert(raw, None)
            yield raw
        if next(receipts, None) is not None or groups is not None and next(groups, None) is not None:
            raise ValueError("unexpected decision outbox tail")
        self.cursor = cursor
        if restoring:
            self.manifest.bind(db, self.journal._progress(takeover=True)[2])

    def acquire(self, owner, *, now_ms=None):
        lease = super().acquire(owner, now_ms=now_ms)
        if self.manifest is not None:
            self.manifest.changes += 2  # progress owner and service_state
        return lease

    def renew(self, owner, epoch, *, now_ms=None):
        lease = super().renew(owner, epoch, now_ms=now_ms)
        if self.manifest is not None:
            self.manifest.changes += 1
        if self._snapshot is not None:
            # The sole permitted DML between taking the fence and publishing.
            self._snapshot.changes += 1
        return lease

    def append_preview(self, *args, **kwargs):
        raise RuntimeError("business writes require a verified window")

    def _prepare(self, cursor, previous, epoch, facts, windows, profile):
        """Mutate only a private candidate cursor. Never rely on a pre-lock database read."""
        if profile is not None:
            profile["verify_start"] = clock()
        receipts, replays = [], []
        for fact, raw in zip(facts, windows, strict=True):
            seq = fact["seq"]
            if type(seq) is not int or not 1 <= seq <= len(self.plan) or raw is None:
                raise ValueError("invalid decision identity or window")
            if seq <= previous:
                verify_window(raw, self.plan[seq - 1], fact)
                replays.append(fact)
            else:
                cursor.advance(fact, raw)
                receipts.append(_receipt(self.run, self.contract, fact, epoch))
        self._validate_day(facts, self.seed["day"])
        encoded = self.journal._encoded(facts)
        if profile is not None:
            profile["encode_start"] = clock()
            encoded = tuple(encoded)
            profile["prepared"] = clock()
        return receipts, replays, encoded

    def decide(self, lease, facts, windows):
        if not 1 <= len(facts) <= 64 or len(windows) != len(facts):
            raise ValueError("invalid decision batch")
        # Advance the private cursor only after SQLite has committed the entire group.
        cursor = copy(self.cursor)
        cursor.positions = self.cursor.positions.copy()
        pending = self.manifest.pending() if self.manifest is not None else None
        previous = cursor.seq
        profile = (dict(mode=self.writer_group, first=previous + 1, epoch=lease.epoch)
                   if self.writer_group else None)
        prepared = None
        if self.writer_group == "prepare":
            prepared = self._prepare(cursor, previous, lease.epoch, facts, windows, profile)
        with self._writer(lease.owner, lease.epoch, None) as (db, _, sealed, _):
            if sealed or self.journal._progress()[0] != previous or self.cursor.seq != previous:
                raise ValueError("sealed or stale decision cursor")
            if prepared is None:
                prepared = self._prepare(cursor, previous, lease.epoch, facts, windows, profile)
            receipts, replays, encoded = prepared
            for fact in replays:
                receipt = db.execute("SELECT * FROM decision_outbox WHERE seq=?", (fact["seq"],)).fetchone()
                if not receipt or receipt != _receipt(self.run, self.contract, fact, receipt[2]):
                    raise ValueError("conflicting decision replay")
            if pending is not None or profile is not None:
                writing = clock()
            added = self.journal._append_encoded(encoded, indexed=True, on_insert=pending.insert if pending else None)
            if added != len(receipts):
                raise ValueError("business receipt count mismatch")
            if pending is not None or profile is not None:
                outbox = clock()
            db.executemany("INSERT INTO decision_outbox VALUES(?,?,?,?,?,?)", receipts)
            if self.receipt_fence is not None:
                from .p4_receipt_pipeline import record
                if replays:
                    raise ValueError("receipt pipeline requires new continuous input")
                candidate = record(self, db, lease.epoch, previous + 1, receipts)
                gate_start = clock()
                self.receipt_fence.wait()
                gate_end = clock()
            if pending is not None or profile is not None:
                committing = clock()
        if profile is not None:
            profile.update(rows=added, begin_requested=self.journal.begin_requested,
                           begin_returned=self.journal.begin_returned, journal_start=writing, outbox_start=outbox,
                           outbox_end=committing, commit_requested=self.journal.commit_requested,
                           commit_returned=self.journal.commit_returned)
            self.last_group = profile
        if pending is not None:
            finished = clock()
            self.last_profile = (self.journal.begin_ms, (finished - writing) * 1000,
                                 (committing - outbox) * 1000, (finished - committing) * 1000)
            # Exactly three inserts per accepted row and one progress update.
            # Do not rebase to total_changes: rolled-back writes and any other
            # unexpected SQL must force a full, lease-fenced verification.
            pending.changes += 3 * added + int(added > 0)
            self.manifest = pending
        self.cursor = cursor
        if self.receipt_fence is not None:
            self.receipt_fence.pending = candidate.txid
            self.last_commit = candidate, dict(
                begin_requested=self.journal.begin_requested, begin_returned=self.journal.begin_returned,
                gate_start=gate_start, gate_end=gate_end, commit_requested=self.journal.commit_requested,
                commit_returned=self.journal.commit_returned, fixed=clock())
        return added

    def _snapshot_binding(self, db, epoch, digest, count):
        """Small, repeatable writer statement. Read only indexed tails under BEGIN IMMEDIATE."""
        seq, offset, chain = self.journal._progress()
        if ((seq, offset) != (count, count) or self.cursor.seq != count
                or db.execute("SELECT digest FROM service_checks WHERE seq=?", (count,)).fetchone() != (chain,)
                or any(db.execute(f"SELECT max(seq) FROM {table}").fetchone() != (count,)
                       for table in ("previews", "service_checks", "decision_outbox"))
                or db.execute("SELECT 1 FROM sqlite_schema WHERE type='trigger'").fetchone()
                or db.execute("SELECT 1 FROM sqlite_temp_schema").fetchone()
                or db.execute("PRAGMA synchronous").fetchone() != (2,)
                or db.execute("PRAGMA journal_mode").fetchone() != ("wal",)):
            raise ValueError("unexpected snapshot state or writer schema")
        targets = [pos + 2 for pos in self.cursor.positions]  # seed and seal
        if self.duplicate_at is not None:
            # The restored writer cursor includes the physical duplicate.
            # The final Kafka vector additionally includes a post-seal quote.
            targets[partition_for(self.plan[-1]["code"], len(targets))] += 1
        return _encode(dict(run=self.run, contract=self.contract, epoch=epoch, count=count,
                            digest=digest, chain=chain.hex(), source=self.cursor.digest.hex(),
                            positions=self.cursor.positions, targets=targets))

    def open_snapshot(self, owner, epoch, digest, count, *, now_ms=None):
        """Pin this connection before the trusted driver opens its authoritative WAL read."""
        if (self.manifest is not None or self.writer_group or self._snapshot is not None
                or type(count) is not int or count != len(self.plan) or count < 1 or not _hex(digest)):
            raise ValueError("invalid snapshot boundary")
        with self._writer(owner, epoch, now_ms) as (db, _, sealed, _):
            if sealed:
                raise ValueError("snapshot already sealed")
            binding = self._snapshot_binding(db, epoch, digest, count)
            guard = _SnapshotGuard(db, binding)
        self._snapshot = guard
        return binding

    def finalize_snapshot(self, owner, epoch, digest, count, directory, root, *, now_ms=None):
        """Consume a verified, same-lease read once. Any ambiguity invalidates the run."""
        guard = self._snapshot
        if guard is None or self.snapshot_root is not None or not _hex(root):
            raise ValueError("no outstanding snapshot")
        with self._writer(owner, epoch, now_ms) as (db, _, sealed, _):
            if (sealed or not guard.unchanged(db)
                    or guard.binding != self._snapshot_binding(db, epoch, digest, count)):
                raise ValueError("snapshot changed before FINAL")
            # Re-read only the page receipts, never the event payloads. The driver has
            # already compared them with both subscriptions and the verified WAL scan.
            documents = []
            for kind in ("delivery", "audit"):
                path = Path(directory) / f"{self.run}.{epoch}.{kind}.jsonl"
                with path.open("rb") as stream:
                    documents.append(file_digest(stream, "sha256").hexdigest())
            if snapshot_root(guard.binding, *documents) != root:
                raise ValueError("snapshot receipt root changed")
            db.execute("UPDATE service_state SET final_seq=?,final_digest=? WHERE id=1", (count, digest))
            if db.total_changes != guard.changes + 1:
                raise ValueError("unexpected snapshot write")
        self.snapshot_root = root
        self._notify()
        return digest

    def finalize(self, owner, epoch, digest, *, count, now_ms=None):
        if self._snapshot is not None:
            raise ValueError("snapshot requires a verified receipt root")
        manifest = self.manifest
        if manifest is None:
            return super().finalize(owner, epoch, digest, count=count, now_ms=now_ms)
        if type(count) is not int or count < 1 or not _hex(digest):
            raise ValueError("invalid final proof")
        with self._writer(owner, epoch, now_ms) as (db, _, sealed, proof):
            if sealed and (sealed != count or proof != digest):
                raise ValueError("conflicting final result")
            if manifest.unchanged(db):
                # This digest came from a separate full WAL snapshot checked
                # against both HTTP/WS projections and the scalar process.
                if (count != len(self.plan) or count != self.cursor.seq or count != manifest.count
                        or digest != manifest.digest.hexdigest()
                        or self.journal._progress() != (count, count, manifest.chain)
                        or db.execute("SELECT digest FROM service_checks WHERE seq=?", (count,)).fetchone()
                        != (manifest.chain,)):
                    raise ValueError("final proof does not match decision manifest")
                if not sealed:
                    db.execute("UPDATE service_state SET final_seq=?,final_digest=? WHERE id=1", (count, digest))
                incremental = True
            else:
                incremental = False
        if not incremental:
            # Includes an unexpected external writer, schema change or rollback.
            # Re-enter _writer so expiry and ownership are freshly checked.
            result = super().finalize(owner, epoch, digest, count=count, now_ms=now_ms)
            self.seal_mode = "rescan"
            return result
        manifest.changes += int(not sealed)
        self.seal_mode = "incremental"
        self._notify()
        return digest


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
            if getattr(self, "receipts", None) is not None:
                from .p4_receipt_pipeline import transaction_ids
                groups = transaction_ids(db, self.run, self.contract, after, after + size)
                for item, (seq, term, txid) in zip(items, groups, strict=True):
                    if (item["seq"], item["commit_epoch"]) != (seq, term):
                        raise ValueError("invalid recovered transaction")
                    item["transaction_id"] = txid
            return ResultPage(items, after + size, after + size == total), bool(sealed)
