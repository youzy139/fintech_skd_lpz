"""Optional one-credit FULL/receipt overlap, restricted to the isolated P4 driver."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress
from dataclasses import dataclass
from hashlib import sha256
import os
import sqlite3
from time import perf_counter as clock

from .p4_direct_delivery import checked_tail
from .preview_stream import _encode


def validate_options(config):
    from .p4_seal_checkpoint import valid_config
    if (os.getenv("MARKETLENS_P4_RECEIPTS") not in ("serial", "pipeline")
            or config.get("stream_proof") != "wal"
            or os.getenv("MARKETLENS_P4_AUDIT_MATH") != "prefix"
            or any(os.getenv(k) is not None for k in (
                "MARKETLENS_P4_RECEIVE_BUFFER", "MARKETLENS_P4_WRITER_GROUP", "MARKETLENS_P4_SEAL_CHECKPOINT"))
            or not valid_config(config)):
        raise ValueError("receipt comparison requires the isolated WAL baseline, no other experiments")
    config["receipt_mode"] = os.environ["MARKETLENS_P4_RECEIPTS"]


def identity(run, contract, term, first, last, chain):
    return sha256(_encode(["full-v1", run, contract, term, first, last, chain.hex()])).hexdigest()


@dataclass(frozen=True, slots=True)
class Commit:
    txid: str
    epoch: int
    first: int
    last: int
    chain: bytes
    positions: tuple[tuple[int, int], ...]


def record(ledger, db, epoch, first, receipts):
    """Insert the exact boundary together with the rows. Its existence after reopen proves COMMIT."""
    last, offset, chain = ledger.journal._progress()
    if last != offset or last != first + len(receipts) - 1 or not 1 <= len(receipts) <= 16:
        raise ValueError("unexpected FULL range")
    txid = identity(ledger.run, ledger.contract, epoch, first, last, chain)
    db.execute("INSERT INTO decision_commits VALUES(?,?,?,?)", (first, last, epoch, txid))
    return Commit(txid, epoch, first, last, chain, tuple((r[3], r[4]) for r in receipts))


def transaction_ids(db, run, contract, after=0, end=None):
    """Validate the partition of the durable prefix, including a page starting inside a group."""
    sql = """SELECT t.first_seq,t.last_seq,t.epoch,t.txid,c.digest
             FROM decision_commits t LEFT JOIN service_checks c ON c.seq=t.last_seq"""
    args = ()
    if end is not None:
        sql += " WHERE t.last_seq>? AND t.first_seq<=?"
        args = after, end
    expected = after + 1
    for first, last, term, txid, chain in db.execute(sql + " ORDER BY t.first_seq", args):
        if (type(term) is not int or term < 1 or type(first) is not int or type(last) is not int
                or first < 1 or not 1 <= last - first + 1 <= 16 or not isinstance(chain, bytes)
                or (not first <= expected <= last if expected == after + 1 else first != expected)
                or identity(run, contract, term, first, last, chain) != txid):
            raise ValueError("damaged FULL transaction boundary")
        for seq in range(expected, min(last, end if end is not None else last) + 1):
            yield seq, term, txid
        expected = last + 1


class Fence:
    """Writer process only. One credit, consumed *before* the SQLite commit point."""
    def __init__(self, pipe):
        self.pipe = pipe
        self.pending = None

    def wait(self):
        if self.pending is not None:
            if not self.pipe.poll(10):
                raise TimeoutError(f"missing receipt for {self.pending}")
            if self.pipe.recv_bytes(64) != self.pending.encode("ascii"):
                raise ValueError(f"receipt rejected for {self.pending}")
            self.pending = None


class Receipts:
    """One ordered reader, one pending transaction. No access to the writer RPC slot."""
    def __init__(self, service, pipe, mode, stats):
        self.service, self.pipe, self.mode, self.stats = service, pipe, mode, stats
        self.pending = None
        self.failed = False
        self.db = sqlite3.connect(service.journal._uri + "?mode=ro", uri=True, isolation_level=None,
                                  check_same_thread=False, timeout=3)
        self.db.execute("PRAGMA query_only=ON")
        self.pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="p4-outbox")
        self.stats.update(receipt_mode=mode, receipt_groups=0)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, *rest):
        try:
            if exc_type is None:
                self.drain()
        finally:
            self.pool.shutdown(wait=True)
            self.db.close()

    def require_healthy(self):
        if self.pending is not None and self.pending.done():
            self.pending.result()
        if self.failed:
            raise RuntimeError("ambiguous FULL or rejected receipt, recover from WAL")

    def drain(self):
        if self.pending is not None:
            self.pending.result(timeout=12)
        self.require_healthy()

    def append(self, facts, windows):
        service = self.service
        self.require_healthy()
        first = facts[0]["seq"]
        try:
            ticket, trace = service._call("decide", facts, windows)
            reply = clock()
            self.drain()  # The writer fence already received the preceding notification.
            if (not isinstance(ticket, Commit) or ticket.epoch != service.lease.epoch
                    or ticket.first != first or ticket.last != first + len(facts) - 1
                    or not 1 <= len(facts) <= 16 or not trace["commit_returned"] <= trace["fixed"] <= reply
                    or ticket.txid != identity(service.run, service.contract, ticket.epoch, first,
                                               ticket.last, ticket.chain)):
                raise ValueError("wrong FULL credential")
            trace.update(mode=self.mode, first=first, epoch=ticket.epoch, rows=len(facts),
                         txid=ticket.txid, reply=reply, enqueued=clock())
            self.pending = self.pool.submit(self._publish, ticket, trace, facts)
            if self.mode == "serial":
                self.drain()
            return len(facts), trace["started"], trace["commit_returned"]
        except BaseException:
            self.failed = True
            self.stats.setdefault("receipt_failure", dict(first=first, last=facts[-1]["seq"],
                                                          status="unconfirmed, recover from WAL"))
            raise

    def _read(self, ticket):
        # One statement / one WAL snapshot. The join can never consume the next group's tail.
        return self.db.execute("""
            SELECT o.* FROM decision_commits t
            JOIN service_checks c ON c.seq=t.last_seq
            JOIN decision_outbox o ON o.seq BETWEEN t.first_seq AND t.last_seq
            WHERE t.txid=? AND t.first_seq=? AND t.last_seq=? AND t.epoch=? AND c.digest=?
            ORDER BY o.seq""", (ticket.txid, ticket.first, ticket.last, ticket.epoch, ticket.chain)).fetchall()

    def _publish(self, ticket, trace, facts):
        service = self.service
        try:
            trace["read_start"] = clock()
            proofs = self._read(ticket)
            trace["read_end"] = clock()
            rows = checked_tail(service.run, service.contract, ticket.epoch, facts, proofs)
            if (tuple((p[3], p[4]) for p in proofs) != ticket.positions
                    or any(row[0] != seq for seq, row in enumerate(rows, ticket.first))):
                raise ValueError("noncontiguous receipt or wrong source position")
            trace["validated"] = clock()
            with service._notifications:
                service._ensure_open()
                if service._published != (ticket.first - 1, False):
                    raise ValueError("receipt publication gap")
                service._direct.rows.extend((*row, ticket.txid) for row in rows)
                service._published = ticket.last, False
                trace["cached"] = clock()
            service._notify()
            trace["notified"] = clock()
            self.stats["receipt_groups"] += 1
            self.pipe.send_bytes(ticket.txid.encode("ascii"))
            return trace
        except BaseException:
            self.failed = True
            self.stats["receipt_failure"] = dict(first=ticket.first, last=ticket.last, txid=ticket.txid,
                                                  status="committed, receipt failed")
            with suppress(OSError, EOFError):
                self.pipe.send_bytes(b"failed")
            raise
