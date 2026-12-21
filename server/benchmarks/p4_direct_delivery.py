"""Live subscriptions over a bounded tail of acknowledged business decisions."""
from __future__ import annotations

import asyncio
from collections import deque
from hashlib import sha256
from itertools import islice
import json
from threading import Lock

from .p4_decision import event_id
from .preview_result_service import InvalidCursor
from .preview_stream import _encode


class Provisional:
    """Single live subscriber per phase. No replay, durable cursor or credit."""

    def __init__(self, run, contract, epoch, plan, start, end):
        self.run, self.contract, self.epoch = run, contract, epoch
        self.plan, self.start, self.end = plan, start, end
        self.sent = start
        self._rows = deque(maxlen=128)
        self._lock = Lock()
        self._subscribed = self._closed = False
        self._waiter = None

    def put(self, facts):
        if not facts or self.sent + len(facts) > self.end:
            raise ValueError("unexpected provisional range")
        rows = []
        for seq, fact in enumerate(facts, self.sent + 1):
            quote = self.plan[seq - 1]
            if (fact.get("run_id") != self.run or type(fact.get("seq")) is not int or fact["seq"] != seq
                    or any(type(fact.get(k)) is not type(quote[k]) or fact[k] != quote[k]
                           for k in ("run_id", "code", "day", "revision", "value"))):
                raise ValueError("provisional result differs from declared input")
            rows.append(_encode(fact))
        with self._lock:
            if self._closed:
                raise RuntimeError("provisional subscription closed")
            if len(rows) + len(self._rows) > self._rows.maxlen:
                raise asyncio.QueueFull
            self._rows.extend(rows)
            self.sent += len(rows)
            # Both enqueue and delivery run on the same private event loop.
            if self._waiter is not None and not self._waiter.done():
                self._waiter.set_result(None)

    def close(self):
        def wake(waiter):
            if not waiter.done():
                waiter.set_result(None)

        with self._lock:
            self._closed = True
            self._rows.clear()
            waiter, self._waiter = self._waiter, None
            if waiter is not None and not waiter.get_loop().is_closed():
                waiter.get_loop().call_soon_threadsafe(wake, waiter)

    async def subscribe(self, after, limit):
        loop = asyncio.get_running_loop()
        with self._lock:
            if (type(after) is not int or after != self.start or type(limit) is not int or not 1 <= limit <= 100
                    or self._subscribed or self._closed):
                raise InvalidCursor("provisional results are live only")
            self._subscribed = True
        try:
            while after < self.end:
                with self._lock:
                    if self._closed:
                        return
                    if self._rows:
                        raw = self._rows.popleft()
                        self._waiter = None
                    else:
                        self._waiter = loop.create_future()
                    waiter = self._waiter
                if waiter is not None:
                    await waiter
                    continue
                after += 1
                yield dict(kind="PROVISIONAL", run_id=self.run, contract=self.contract, epoch=self.epoch,
                           durable=False, source_seq=after, seq=after, payload=json.loads(raw))
        finally:
            self.close()


def checked_tail(run, contract, epoch, facts, proofs):
    """Check the entire writer reply before making any row visible."""
    if not facts or len(proofs) != len(facts):
        raise ValueError("incomplete delivery receipts")
    tail = []
    for fact, proof in zip(facts, proofs, strict=True):
        seq = fact["seq"]
        identity = event_id(run, contract, seq)
        raw = _encode(fact)
        # Same canonical [event_id, epoch, payload] as the durable outbox.
        # The first two fields are a hex digest and a positive integer.
        digest = sha256(f'["{identity}",{epoch},'.encode("ascii") + raw + b"]").digest()
        if (type(seq) is not int or fact["run_id"] != run or not isinstance(proof, tuple)
                or proof != (seq, identity, epoch, fact["kafka_partition"], fact["kafka_offset"], digest)
                or any(type(proof[i]) is not int for i in (0, 2, 3, 4))):
            raise ValueError("invalid delivery receipt")
        # Never share a mutable model result between the writer and subscribers.
        tail.append((seq, raw, identity, epoch, digest.hex()))
    return tail


class DirectDelivery:
    """One tail per lease. Each subscriber owns its own cursor and wakeup."""

    def __init__(self):
        self.rows = deque(maxlen=128)  # Matches the run's total admission limit.
        self.counts = dict(PREVIEW=0, COMMITTED=0, sqlite=0)

    async def subscribe(self, service, after, kind, limit):
        if type(after) is not int or type(limit) is not int or not 1 <= limit <= 100:
            raise InvalidCursor("invalid result cursor")
        loop = asyncio.get_running_loop()
        while True:
            waiter = None
            with service._notifications:
                if service._closed:
                    return
                end, sealed = service._published
                if not 0 <= after <= end:
                    raise InvalidCursor("cursor beyond acknowledged result")
                if after == end:
                    if sealed:
                        return
                    # Registration and the high-water check share the publisher's lock.
                    waiter = loop.create_future()
                    service._waiters.add(waiter)
                else:
                    index = after - (end - len(self.rows))
                    if index >= 0:
                        rows = tuple(islice(self.rows, index, index + limit))
            if waiter is not None:
                try:
                    await waiter
                finally:
                    with service._notifications:
                        service._waiters.discard(waiter)
                continue
            if index < 0:
                # Restored prefix or a slow reader. Use the ordinary bounded,
                # acknowledged SQLite page and recheck the tail on the next turn.
                page, _ = await service.lane.read(service._page, after, min(limit, -index), kind)
                for item in page.items:
                    after = item["seq"]
                    self.counts["sqlite"] += 1
                    yield item
                continue
            for cached in rows:
                seq, raw, identity, epoch, receipt = cached[:5]
                if seq != after + 1:
                    raise ValueError("discontinuous delivery tail")
                item = dict(kind=kind, run_id=service.run, contract=service.contract,
                            source_seq=seq, seq=seq, payload=json.loads(raw))
                if kind == "COMMITTED":
                    item.update(event_id=identity, commit_epoch=epoch, receipt=receipt)
                    if len(cached) == 6:
                        item["transaction_id"] = cached[5]
                after = seq
                self.counts[kind] += 1
                yield item
