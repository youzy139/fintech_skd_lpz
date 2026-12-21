"""Read-only disposition of a failed FULL attempt. No input replay or authority to issue FINAL."""
from __future__ import annotations

from dataclasses import dataclass
from hashlib import sha256
from contextlib import closing
import sqlite3
from time import time_ns

from .p4_decision import Cursor, _receipt, check_delivery
from .p4_receipt_pipeline import transaction_ids
from .preview_journal import Journal, _hex
from .preview_stream import _encode


@dataclass(frozen=True, slots=True)
class Disposition:
    committed: bool
    high_water: int
    transaction_id: str | None
    receipts: tuple[bytes, ...]


def recover(path, contract, seed, plan, *, epoch, first, last, after, duplicate_at=None, txid=None):
    """After terminating the old writer, recheck one consistent WAL snapshot.

    One suspect group (up to 16 rows) and the preceding delivery cache (128).
    Earlier client gaps use the existing paginated subscription under a new lease.
    Abort on ambiguity, even if the caller would prefer a negative acknowledgement.
    """
    run = seed["run_id"]
    if (any(type(k) is not int for k in (first, last, after, epoch))
            or not 1 <= first <= last <= len(plan) or last - first >= 16 or epoch <= 0
            or not max(0, first - 129) <= after <= last or not _hex(run, 32) or not _hex(contract)
            or txid is not None and not _hex(txid)):
        raise ValueError("invalid receipt recovery boundary")
    # Use a read-only connection throughout. Never take over or edit the old lease.
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, isolation_level=None)) as db:
        db.execute("BEGIN")
        owner, term, expires, sealed = db.execute(
            "SELECT owner,epoch,expires,final_seq FROM service_state WHERE id=1").fetchone()
        if (epoch != term or sealed or expires > time_ns() // 1_000_000
                or (owner is None) != (expires == 0) or db.execute("PRAGMA journal_mode").fetchone() != ("wal",)):
            raise ValueError("active, stale or finalized recovery target")
        bound, end, offset, root = db.execute("SELECT binding,seq,offset,digest FROM progress WHERE id=1").fetchone()
        binding = sha256(f"preview-v1:{run}:{contract}".encode()).digest()
        if (binding != bound or end not in (first - 1, last) or after > end
                or offset != (end if end else -1)):
            raise ValueError("ambiguous recovery prefix")
        batch = db.execute("SELECT last_seq,epoch,txid FROM decision_commits WHERE first_seq=?", (first,)).fetchone()
        if end == last:
            if not batch or batch[:2] != (last, epoch) or txid is not None and batch[2] != txid:
                raise ValueError("wrong recovered group")
        elif txid is not None or batch is not None:
            raise ValueError("missing acknowledged group")
        groups = transaction_ids(db, run, contract)
        proofs = db.execute("SELECT * FROM decision_outbox ORDER BY seq")
        cursor = Cursor(seed, plan, duplicate_at)
        recovered = []
        previous = 0
        # Share the canonical Journal validator without opening a writable handle.
        if db.execute("SELECT count(*) FROM service_checks").fetchone() != (end,):
            raise ValueError("incomplete page index")
        rows = Journal.scan_snapshot(db, run, binding, (end, offset, root))
        for (row, _, _), receipt, (seq, term, identity) in zip(rows, proofs, groups, strict=True):
            cursor.advance(row)
            if (seq != cursor.seq or not max(previous, 1) <= term <= epoch
                    or receipt != _receipt(run, contract, row, term)):
                raise ValueError("bad recovered outbox")
            previous = term
            if seq > after:
                item = dict(kind="COMMITTED", run_id=run, contract=contract, source_seq=seq, seq=seq, payload=row,
                            event_id=receipt[1], commit_epoch=term, receipt=receipt[5].hex(), transaction_id=identity)
                check_delivery(item, run, contract, seq)
                recovered.append(_encode(item))
        if cursor.seq != end or len(recovered) != end - after:
            raise ValueError("incomplete recovered prefix")
        return Disposition(end == last, end, batch[2] if batch else None, tuple(recovered))
