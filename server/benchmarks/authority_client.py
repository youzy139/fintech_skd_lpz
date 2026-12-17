"""Observe independent decisions and compare against the old path only after delivery."""
from __future__ import annotations

import asyncio
import json
import multiprocessing
import threading
from time import monotonic

from aiokafka import AIOKafkaConsumer, TopicPartition

from app.services.replay_feed import _same
from .authority_store import Authority
from .compare_compute_ahead import distribution
from .decision_inbox import DecisionInbox
from .window_proof import DAY, business_digest


def delivery_times(lane, index, delivered):
    # Consecutive UTC days, two days of disorder. The terminal control closes
    # the last three windows. Use the earliest qualifying send even out of order.
    start = lane.sent_at[index]
    threshold = min(index + 3, len(lane.events))
    eligible = min(t for i, t in lane.sent_at.items() if i >= threshold)
    if not start <= eligible <= delivered:
        raise ValueError("inconsistent input and delivery clocks")
    return dict(input_wait_ms=(eligible - start) * 1000,
                ready_to_applied_ms=(delivered - eligible) * 1000,
                applied_ms=(delivered - start) * 1000)


class AuthorityClient:
    def __init__(self, directory, lanes, contract, stats, crash, snapshot=None, pool=None, incremental=False,
                 *, compact=False, subscribe=False, merge_only=False, partitioned=False, single_writer=False,
                 sharded=False, owned=False):
        self.root = directory
        self.lanes = lanes
        self.plans = {lane.run: [e["event_time"] for e in lane.events] for lane in lanes}
        self.contract = contract
        self.snapshot = snapshot
        self.pool = pool
        self.incremental = incremental
        self.compact, self.subscribe = compact, subscribe
        self.merge_only = merge_only
        self.partitioned = partitioned
        self.single_writer = single_writer
        self.sharded = sharded
        self.owned = owned
        self.changed = threading.Event()
        self.direct = {}
        self.subscription = None
        self.timing = {}
        self.publications = {}
        self.receipts = {}
        self.stats = stats
        stats.update(crash=crash, complete=False, exits=[], epochs=[], duplicates=0)
        self.topics = {TopicPartition(f"marketlens.resident.{run}.decisions", 0): run for run in self.plans}
        self.ready = asyncio.Event()
        self.delivered = asyncio.Event()
        self.delivery = {}
        self.commits = {}
        self.process = self.monitor = self.reader = self.inbox = self.consumer = None

    async def start(self):
        for name, text in (("runs.json", json.dumps(self.plans)), ("contract.txt", self.contract)):
            with (self.root / name).open("x", encoding="utf-8") as f:
                f.write(text)
        if self.sharded:
            from .shard_store import initialize_shards
            initialize_shards(self.root, self.plans, self.contract)
        self.inbox = DecisionInbox(self.root / "inbox.sqlite", self.plans, self.contract)
        self.consumer = AIOKafkaConsumer(bootstrap_servers="kafka:9092", group_id=None, enable_auto_commit=False,
                                         isolation_level="read_committed", auto_offset_reset="none", fetch_max_wait_ms=25)
        await self.consumer.start()
        self.consumer.assign(list(self.topics))
        for part, run in self.topics.items():
            self.consumer.seek(part, self.inbox.position(run))
        self.monitor = asyncio.create_task(self._supervise())
        self.reader = asyncio.create_task(self._receive())
        waiting = asyncio.create_task(self.ready.wait())
        try:
            async with asyncio.timeout(90):
                done, _ = await asyncio.wait((waiting, self.monitor, self.reader), return_when=asyncio.FIRST_COMPLETED)
                for t in done:
                    t.result()
                if not self.ready.is_set():
                    raise RuntimeError("decision worker stopped during startup")
                if self.subscribe:
                    self.subscription = asyncio.create_task(self._subscribe())
        finally:
            waiting.cancel()
            await asyncio.gather(waiting, return_exceptions=True)

    async def _supervise(self):
        from .authority_worker import spawn_writer
        context = multiprocessing.get_context("spawn")
        start = monotonic()
        crash = self.stats["crash"]
        def record(event):
            if event.get("ready"):
                self.stats["recovery_ms" if attempt else "startup_ms"] = (monotonic() - start) * 1000
                self.stats["epochs"].append(event["epochs"])
                self.ready.set()
            elif "checkout_ms" in event:
                self.stats.setdefault("checkouts", []).append(event)
            elif "publisher" in event:
                self.stats["publisher"] = event["publisher"]
            elif "publication" in event:
                publication = event["publication"]
                key = publication["run"], publication["day"]
                if key in self.publications:
                    raise ValueError("duplicate publication telemetry")
                self.publications[key] = {k: v for k, v in publication.items() if k not in ("run", "day")}
            else:
                key = event["run"], event["day"]
                self.commits[key] = event["committed_at"]
                self.timing[key] = {field: event[field] for field in ("proof_ms", "model_ms", "storage_ms", "commit_lock_ms")}
                self.changed.set()

        for attempt in range(2):
            if self.pool:
                rc = await self.pool.submit(self.root, crash if not attempt else None, self.incremental, record,
                                            compact=self.compact, merge_only=self.merge_only,
                                            partitioned=self.partitioned, single_writer=self.single_writer,
                                            sharded=self.sharded, owned=self.owned)
            else:
                rc = await self._spawn(context, spawn_writer, crash if not attempt else None, record)
            self.stats["exits"].append(rc)
            if not rc:
                return
            if attempt or rc not in (91, 92, 93, -9):
                raise RuntimeError(f"decision worker failed: {rc}")
            start = monotonic()

    async def _spawn(self, context, target, crash, record):
        rx, tx = context.Pipe(duplex=False)
        proc = context.Process(target=target, args=(self.root, crash, self.snapshot, tx))
        with tx:
            proc.start()
        self.process = proc
        with rx:
            while True:
                try:
                    event = json.loads(await asyncio.to_thread(rx.recv_bytes))
                except EOFError:
                    break
                record(event)
        await asyncio.to_thread(proc.join)
        return proc.exitcode

    async def _subscribe(self):
        # SQLite Inbox commits and the old path's audit share the parent event
        # loop. Keep the read-only subscriber independent of either stall.
        stop, finished = threading.Event(), threading.Event()
        def done(_):
            finished.set()
            self.changed.set()

        self.monitor.add_done_callback(done)
        reader = asyncio.create_task(asyncio.to_thread(self._read_subscription, stop, finished))
        try:
            await asyncio.shield(reader)
        finally:
            self.monitor.remove_done_callback(done)
            stop.set()
            self.changed.set()
            await reader

    def _read_subscription(self, stop, finished):
        from .authority_store import DecisionReader
        if self.sharded:
            from .shard_store import ShardGroup
            source = ShardGroup(self.root, self.plans, self.contract, readonly=True)
        else:
            source = DecisionReader(self.root / "authority.sqlite", self.plans, self.contract)
        counts = dict.fromkeys(self.plans, 0)
        try:
            while not stop.is_set():
                self.changed.clear()
                final = finished.is_set()
                for run, days in self.plans.items():
                    if counts[run] == len(days):
                        continue
                    for item in source.read(run, after=counts[run]):
                        key = (run, days[counts[run]])
                        if (item["run"], item["day"]) != key or key in self.direct:
                            raise ValueError("unordered subscription")
                        self.direct[key] = (monotonic(), item)
                        counts[run] += 1
                if all(counts[r] == len(days) for r, days in self.plans.items()):
                    return
                if final:
                    raise RuntimeError("subscription stopped before all decisions arrived")
                # A wakeup is only a hint. A lost notification cannot hide a commit.
                self.changed.wait(0.05)
        finally:
            source.close()

    async def _receive(self):
        while True:
            batches = await self.consumer.getmany(timeout_ms=50)
            for part, records in batches.items():
                run = self.topics[part]
                for msg in records:
                    start = monotonic()
                    if self.inbox.accept(run, msg.offset, msg.value):
                        end = monotonic()
                        key = run, json.loads(msg.value)["day"]
                        self.delivery[key] = end
                        self.receipts[key] = dict(inbox_ms=(end - start) * 1000, inbox_lock_ms=self.inbox.lock_ms)
                        self.delivered.set()
                    else:
                        self.stats["duplicates"] += 1
            if self.monitor.done():
                self.monitor.result()
                ends = await self.consumer.end_offsets(list(self.topics))
                if all(self.inbox.position(r) == ends[p] for p, r in self.topics.items()):
                    return

    async def wait_for_cleanup(self, timeout=30):
        """Both third days must be durable before injecting late first days."""
        required = {(run, days[2]) for run, days in self.plans.items()}
        async with asyncio.timeout(timeout):
            while True:
                for task in (self.reader, self.monitor):
                    if task.done():
                        task.result()
                        raise RuntimeError("decision service stopped before late injection")
                if required <= self.delivery.keys():
                    break
                self.delivered.clear()
                waiter = asyncio.create_task(self.delivered.wait())
                try:
                    await asyncio.wait((waiter, self.reader, self.monitor), return_when=asyncio.FIRST_COMPLETED)
                finally:
                    waiter.cancel()
                    await asyncio.gather(waiter, return_exceptions=True)
        evidence = {}
        for run, day in required:
            history = self.inbox.history(run)
            first_end = history[0]["proof"]["window_end"]
            third = history[2]["proof"]
            watermark = third["watermark_ms"]
            if (third["day"] != day or type(watermark) is not int
                    or watermark < first_end - 1 + 2 * DAY):
                raise ValueError("first window not past allowed lateness")
            evidence[run] = dict(day=day, watermark_ms=watermark, cleanup_ms=first_end - 1 + 2 * DAY)
        return evidence

    async def audit(self, log, candidates):
        async with asyncio.timeout(90):
            await asyncio.gather(self.monitor, self.reader, *([self.subscription] if self.subscription else []))
        expected = {"before": 91, "committed": 92, "published": 93}.get(self.stats["crash"])
        if self.stats["exits"] != ([expected, 0] if expected else [0]):
            raise ValueError("injection did not complete")
        if expected and any(self.stats["epochs"][1][r] <= self.stats["epochs"][0][r] for r in self.plans):
            raise ValueError("lease epoch not advanced")
        if expected == 93 and not self.stats["duplicates"]:
            raise ValueError("missing duplicate delivery")
        log.flush()
        from pathlib import Path
        events = [json.loads(line) for line in Path(log.name).read_text(encoding="utf-8").splitlines()]
        original = {(e["run"], e["day"]): e for e in events}
        if len(original) != len(events) or original.keys() != self.delivery.keys():
            raise ValueError("missing or duplicate day")
        rows = self.stats["rows"] = []
        if self.sharded:
            from .shard_store import ShardGroup
            store = ShardGroup(self.root, self.plans, self.contract)
        else:
            store = Authority(self.root / "authority.sqlite", self.plans, self.contract)
        try:
            partitions = {TopicPartition(l.candidate, 0): l.run for l in self.lanes}
            ends = await candidates.end_offsets(list(partitions))
            if any(store.position(run) != ends[p] for p, run in partitions.items()):
                raise ValueError("unconsumed candidate records after job stop")
            self.stats["candidate_ends"] = {run: ends[p] for p, run in partitions.items()}
            for lane in self.lanes:
                history = store.history(lane.run)
                applied = self.inbox.history(lane.run)
                if len(applied) != len(self.plans[lane.run]) or len(history) != len(applied):
                    raise ValueError("incomplete authority history")
                for i, (decision, item) in enumerate(zip(applied, history)):
                    day = self.plans[lane.run][i]
                    key = lane.run, day
                    base = original[key]
                    if decision != {k: v for k, v in item.items() if k != "raw"} or decision["day"] != day:
                        raise ValueError("outbox differs from inbox")
                    proof = decision["proof"]
                    if business_digest(item["raw"]) != proof["business_digest"] or base["window_digest"] != proof["business_digest"]:
                        raise ValueError("different committed window")
                    result = decision["result"]
                    actual = [result["features"], result["state"], result["alerts"]]
                    start = lane.sent_at[i]
                    subscribed = {}
                    if self.subscribe:
                        when, direct = self.direct[key]
                        if direct != decision or when < start:
                            raise ValueError("subscription differs from delivered decision")
                        subscribed["direct_ms"] = (when - start) * 1000
                    rows.append(dict(run=lane.run, day=day, matched=_same(base["result"], actual),
                                     **subscribed,
                                     **self.timing.get(key, {}),
                                     **self.publications.get(key, {}), **self.receipts[key],
                                     exact=base["result"] == actual,
                                     committed_ms=(self.commits[key] - start) * 1000 if key in self.commits else None,
                                     **delivery_times(lane, i, self.delivery[key]),
                                     original_read_ms=base["input_to_committed_ms"],
                                     original_accepted_ms=base["input_to_accepted_ms"]))
        finally:
            store.close()
        if not all(row["matched"] for row in rows):
            raise ValueError("model mismatch")
        first = min(lane.sent_at[0] for lane in self.lanes)
        self.stats["first_to_applied_ms"] = (max(self.delivery.values()) - first) * 1000
        if self.subscribe:
            self.stats["first_to_direct_ms"] = (max(t for t, _ in self.direct.values()) - first) * 1000
            samples = [r["direct_ms"] for r in rows]
            self.stats["direct_ms"] = dict(n=len(samples), **distribution(samples))
        for field in ("committed_ms", "applied_ms", "input_wait_ms", "ready_to_applied_ms",
                      "original_read_ms", "original_accepted_ms",
                      "proof_ms", "model_ms", "storage_ms"):
            samples = [r[field] for r in rows if r.get(field) is not None]
            self.stats[field] = dict(n=len(samples), **distribution(samples))
        self.stats["exact"] = sum(r["exact"] for r in rows)
        self.stats["delivered_first"] = sum(r["applied_ms"] < r["original_read_ms"] for r in rows)
        self.stats["complete"] = True

    async def close(self):
        tasks = [t for t in (self.reader, self.monitor, self.subscription) if t]
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        if self.process and self.process.is_alive():
            self.process.terminate()
            await asyncio.to_thread(self.process.join)
        if self.consumer:
            await self.consumer.stop()
        if self.inbox:
            self.inbox.close()
