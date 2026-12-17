"""Fenced SQLite outbox reads on synthetic payloads, without network or model inference."""
from __future__ import annotations

import argparse
from contextlib import closing
from datetime import date, timedelta
from hashlib import sha256
import json
from pathlib import Path
import platform
import sqlite3
from time import perf_counter_ns, sleep
from uuid import uuid4

from .authority_store import Authority, LeaseLost, canonical
from .decision_inbox import DecisionInbox
from .delivery_diagnostics import _distribution


MODES = ("ordinary", "single", "cached")
CONTRACT = "isolated-outbox-v1"
RUN = "test"


class Head:
    """A single-lane publisher. Only immutable, durably committed bytes are reusable."""

    def __init__(self, store, mode):
        if mode not in MODES:
            raise ValueError("invalid mode")
        self.store, self.mode = store, mode
        self.cache = {}
        self.fence = None
        self.hits = self.peak_bytes = 0

    def read(self, fence):
        if self.mode == "ordinary":
            rows = self.store.pending(*fence)
            return rows[0] if rows else None
        run = fence[0]
        db = self.store._db
        if self.fence != fence:
            self.cache.clear()
            self.fence = fence
        with self.store._fenced(*fence):
            if self.mode == "single":
                row = db.execute("SELECT message FROM decisions WHERE run=? AND sent=0 ORDER BY day LIMIT 1",
                                 (run,)).fetchone()
                return row[0] if row else None
            if self.cache:
                head = db.execute("SELECT id, seal FROM decisions WHERE run=? AND sent=0 ORDER BY day LIMIT 1",
                                  (run,)).fetchone()
                if head and tuple(head) in self.cache:
                    self.hits += 1
                    return self.cache[tuple(head)]
                self.cache.clear()
            rows = db.execute("SELECT id, seal, message FROM decisions WHERE run=? AND sent=0 ORDER BY day LIMIT 4",
                              (run,)).fetchall()
            self.cache = {(key, seal): msg for key, seal, msg in rows}
            self.peak_bytes = max(self.peak_bytes, sum(map(len, self.cache.values())))
            return rows[0]["message"] if rows else None

    def mark(self, fence, identifier, **kwargs):
        self.store.mark_sent(*fence, identifier, **kwargs)
        if self.cache:
            self.cache = {k: v for k, v in self.cache.items() if k[0] != identifier}


def _plan(count):
    return {RUN: [str(date(2025, 1, 1) + timedelta(days=i)) for i in range(count)]}


def _append(store, fence, day, i, **kwargs):
    raw = canonical(dict(day=day, fixture="x" * 3072))
    proof = dict(run=RUN, contract=CONTRACT, day=day, business_digest=sha256(raw).hexdigest())
    return canonical(store.commit(*fence, day, i, raw, proof, dict(fixture="y" * 1536),
                                  renew_ms=5000, **kwargs))


def _case(root, mode, depth, count, log):
    plans = _plan(count)
    db = root / "authority.sqlite"
    receiver = root / "inbox.sqlite"
    rows = []
    expected = []
    with closing(Authority(db, plans, CONTRACT)) as writer, closing(Authority(db, plans, CONTRACT)) as publisher, \
            closing(DecisionInbox(receiver, plans, CONTRACT)) as inbox:
        fence = RUN, "writer", writer.acquire(RUN, "writer")
        head = Head(publisher, mode)
        for start in range(0, count, depth):
            for i in range(start, start + depth):
                expected.append(_append(writer, fence, plans[RUN][i], i))
            for i in range(start, start + depth):
                before = perf_counter_ns()
                message = head.read(fence)
                read = perf_counter_ns()
                read_lock = publisher.lock_ms
                event = json.loads(message)
                decoded = perf_counter_ns()
                if message != expected[i] or not inbox.accept(RUN, i, message):
                    raise ValueError("changed delivery or duplicate")
                accepted = perf_counter_ns()
                head.mark(fence, event["id"])
                marked = perf_counter_ns()
                row = dict(read_ms=(read-before)/1e6, read_lock_ms=read_lock, decode_ms=(decoded-read)/1e6,
                           inbox_ms=(accepted-decoded)/1e6, mark_ms=(marked-accepted)/1e6,
                           mark_lock_ms=publisher.lock_ms, total_ms=(marked-before)/1e6)
                rows.append(row)
                print(json.dumps(dict(case=root.name, mode=mode, depth=depth, index=i, **row)), file=log)
        if writer.pending(*fence) or writer.position(RUN) != count:
            raise ValueError("undrained journal")
    with closing(Authority(db, plans, CONTRACT)) as saved, closing(DecisionInbox(receiver, plans, CONTRACT)) as applied:
        delivered = [canonical(row) for row in applied.history(RUN)]
        if delivered != expected or applied.position(RUN) != count or len(saved.history(RUN)) != count:
            raise ValueError("delivery changed on reopen")
    return rows, dict(hits=head.hits, peak_payload_bytes=head.peak_bytes, message_bytes=len(expected[0]),
                      digest=sha256(b"".join(expected)).hexdigest())


def _faults(root, mode):
    plans = _plan(2)
    db = root / "authority.sqlite"
    receiver = root / "inbox.sqlite"
    day, following = plans[RUN]

    def interrupt():
        raise InterruptedError("injected before commit")

    with closing(Authority(db, plans, CONTRACT)) as store, closing(DecisionInbox(receiver, plans, CONTRACT)) as inbox:
        head = Head(store, mode)
        fence = RUN, "old", store.acquire(RUN, "old")
        try:
            _append(store, fence, day, 0, before_commit=interrupt)
        except InterruptedError:
            pass
        if head.read(fence) is not None or store.position(RUN) != 0:
            raise ValueError("uncommitted message visible")
        first = _append(store, fence, day, 0)
        second = _append(store, fence, following, 1)
        if head.read(fence) != first or not inbox.accept(RUN, 0, first):
            raise ValueError("missing initial publication")
        try:
            head.mark(fence, json.loads(first)["id"], before_commit=interrupt)
        except InterruptedError:
            pass
        if head.read(fence) != first:
            raise ValueError("lost pending message after rollback")
        store.renew(*fence, ttl_ms=10)
        sleep(0.025)
        successor = RUN, "new", store.acquire(RUN, "new")
        for operation in (lambda: head.read(fence), lambda: head.mark(fence, json.loads(first)["id"])):
            try:
                operation()
            except LeaseLost:
                continue
            raise ValueError("expired publisher still active")
        if successor[-1] <= fence[-1] or head.read(successor) != first:
            raise ValueError("wrong takeover message")
    # Reopen both journals after an acknowledged delivery without a durable mark.
    with closing(Authority(db, plans, CONTRACT)) as store, closing(DecisionInbox(receiver, plans, CONTRACT)) as inbox:
        head = Head(store, mode)
        for i, expected in enumerate((first, second), 1):
            message = head.read(successor)
            if message != expected or inbox.accept(RUN, i, message) != (i == 2):
                raise ValueError("changed retry or duplicate application")
            head.mark(successor, json.loads(expected)["id"])
        if head.read(successor) is not None or inbox.position(RUN) != 3 or len(inbox.history(RUN)) != 2:
            raise ValueError("incomplete fault recovery")
    return dict(rollback=True, fenced=True, mark_rollback=True, reopened=True, deliveries=3, applied=2)


def run(results, count=32):
    if type(count) is not int or count < 4 or count % 4:
        raise ValueError("count must be a positive multiple of four")
    root = results / ("attempt-" + uuid4().hex)
    root.mkdir(parents=True, exist_ok=False)
    print(root, flush=True)
    report = dict(complete=False, cases=[], faults={}, aggregate={}, python=platform.python_version(),
                  platform=platform.system(), sqlite=sqlite3.sqlite_version, synchronous="FULL",
                  fixture="synthetic", network=False, count=count)
    try:
        with (root / "samples.jsonl").open("x", encoding="utf-8") as log:
            for mode in MODES:
                case = root / ("fault-" + mode)
                case.mkdir()
                report["faults"][mode] = _faults(case, mode)
            digest = None
            for depth in (1, 2, 4):
                groups = {mode: [] for mode in MODES}
                for index, mode in enumerate((*MODES, *reversed(MODES))):
                    case = root / f"depth-{depth}-{index}-{mode}"
                    case.mkdir()
                    info = dict(directory=case.name, depth=depth, mode=mode, complete=False)
                    report["cases"].append(info)
                    rows, extra = _case(case, mode, depth, count, log)
                    log.flush()
                    digest = digest or extra["digest"]
                    if extra["digest"] != digest:
                        raise ValueError("payload sequence changed between cases")
                    info.update(complete=True, **extra)
                    groups[mode].extend(rows)
                report["aggregate"][str(depth)] = {
                    mode: {k: _distribution([r[k] for r in rows]) for k in rows[0]} for mode, rows in groups.items()
                }
        report["complete"] = True
    except BaseException as exc:
        report["failure"] = type(exc).__name__
        raise
    finally:
        with (root / "summary.json").open("x", encoding="utf-8") as output:
            json.dump(report, output, indent=2, allow_nan=False)
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("results", type=Path)
    parser.add_argument("--count", type=int, default=32)
    args = parser.parse_args()
    run(args.results, args.count)
