"""Speculation in one isolated lane. No Kafka or SQLite ownership here."""
from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass
from hashlib import sha256
from time import perf_counter as clock


def valid_config(config):
    return (config.get("source_commit") == "wake" and config.get("kafka_inflight") == 1
            and config.get("isolation") == "process" and config.get("model") == "pipe"
            and config.get("kafka_batch") == config.get("burst") == config.get("source_batch") == 8
            and config.get("limit") == config.get("merge_rows") == 16
            and config.get("merge_ms") == config.get("max_wait_ms") == 0
            and all(config.get(k) is True for k in ("source_pipeline", "incremental_audit", "business_commit",
                                                    "direct_delivery", "vector", "audit_delta"))
            and (config.get("restore") or config.get("prime") and config.get("stagger"))
            and not any(config.get(k) for k in ("source_ready", "source_clock", "deploy_pairs", "warmup",
                                                "provisional", "trace_join", "ready_prefix", "seal_pipeline",
                                                "stream_proof")))


@dataclass(frozen=True, slots=True)
class Ticket:
    identity: str
    payload_hash: bytes
    position: tuple[int, int]
    digest: str
    expires: float


class PendingInputs:
    """Three ordered consumers of a bounded prefix, on one event loop.

    A ticket is reserved before produce. ACKs authorize the join only after
    Kafka metadata publication. Re-reading Kafka can trail the FULL commit,
    but both cursors must pass a ticket before its space is returned.
    """

    def __init__(self, run, contract, start, digest, *, capacity=128, ttl=30.0):
        from .p4_decision import event_id
        self.event_id = event_id
        if not 1 <= capacity <= 128 or not 0 < ttl <= 30:
            raise ValueError("invalid pending input bounds")
        self.run, self.contract = run, contract
        self.start = self.offered = self.acked = self.checked = self.proved = self.retired = start
        self.digest = digest
        self.capacity, self.ttl = capacity, ttl
        self.tickets = {}
        self.peak = self.proof_lag = 0
        self.progress = asyncio.Event()
        self.failed = False

    def abort(self):
        self.failed = True
        self.tickets.clear()
        self.progress.set()

    def _live(self):
        if self.failed:
            raise RuntimeError("aborted precomputation")
        if self.tickets and clock() >= self.tickets[self.retired + 1].expires:
            raise TimeoutError("expired precomputation")

    async def _change(self):
        self.progress.clear()
        await self.progress.wait()

    async def watchdog(self, end):
        while self.retired < end:
            self._live()
            if not self.tickets:
                await self._change()
            else:
                async with asyncio.timeout(self.tickets[self.retired + 1].expires - clock()):
                    await self._change()

    async def offer(self, records, inbox, samples):
        """Exact immutable buffers from Kafka's validated admission plan."""
        if not 1 <= len(records) <= self.capacity:
            raise ValueError("invalid speculative group")
        self._live()
        while len(self.tickets) + len(records) > self.capacity:
            await self._change()
            self._live()
        ready = clock()
        group = []
        for seq, part, offset, key, raw in records:
            quote = json.loads(raw)
            if (seq != self.offered + 1 or quote["run_id"] != self.run or quote["seq"] != seq
                    or quote["code"].encode() != key):
                raise ValueError("unexpected speculative input")
            self.digest = sha256(self.digest + raw).digest()
            ticket = Ticket(self.event_id(self.run, self.contract, seq), sha256(raw).digest(),
                            (part, offset), self.digest.hex(), ready + self.ttl)
            self.tickets[seq] = ticket
            self.offered = seq
            group.append(((quote, ticket.digest), ready))
            row = samples[seq - 1]
            row.update(model_ready_ms=(ready - row["sent"]) * 1000, depth=inbox.qsize())
        self.peak = max(self.peak, len(self.tickets))
        self.progress.set()
        await inbox.put_group(group)
        delay = (clock() - ready) * 1000
        for seq, *_ in records:
            samples[seq - 1]["source_put_ms"] = delay

    def confirm(self, first, stop, positions):
        self._live()
        if first != self.acked or not first < stop <= self.offered:
            raise ValueError("noncontiguous ACK prefix")
        for seq in range(first + 1, stop + 1):
            if positions[seq] != self.tickets[seq].position:
                raise ValueError("ACK position mismatch")
        self.acked = stop
        self.proof_lag = max(self.proof_lag, self.acked - self.proved)
        self.progress.set()

    async def join(self, first, facts):
        self._live()
        stop = first + len(facts)
        if first != self.checked or not first < stop <= self.offered:
            raise ValueError("noncontiguous model result")
        while self.acked < stop:
            await self._change()
            self._live()
        for seq, fact in enumerate(facts, first + 1):
            ticket = self.tickets[seq]
            if (fact["run_id"] != self.run or fact["seq"] != seq or fact["source_digest"] != ticket.digest
                    or self.event_id(fact["run_id"], self.contract, fact["seq"]) != ticket.identity):
                raise ValueError("model input differs from ACK")

    def matched(self, first, stop):
        self._live()
        if first != self.checked or not first < stop <= self.acked:
            raise ValueError("unacknowledged model prefix")
        self.checked = stop
        self._retire()

    def prove(self, seq, position, raw, digest):
        self._live()
        if seq != self.proved + 1 or seq > self.acked:
            raise ValueError("unexpected Kafka proof sequence")
        ticket = self.tickets[seq]
        if (sha256(raw).digest() != ticket.payload_hash or position != ticket.position
                or digest.hex() != ticket.digest or self.event_id(self.run, self.contract, seq) != ticket.identity):
            raise ValueError("Kafka proof differs from precomputation")
        self.proved = seq
        self._retire()

    def _retire(self):
        stop = min(self.checked, self.proved)
        if self.retired < stop:
            for seq in range(self.retired + 1, stop + 1):
                del self.tickets[seq]
            self.retired = stop
            self.progress.set()

    def seal(self, end, digest):
        self._live()
        if (self.tickets or self.retired != end or self.offered != end or self.digest != digest):
            raise ValueError("incomplete asynchronous Kafka proof")
        return dict(start=self.start, end=end, matched=self.checked, proved=self.proved,
                    capacity=self.capacity, ttl_s=self.ttl, peak=self.peak, max_unproved=self.proof_lag,
                    source_digest=digest.hex())
