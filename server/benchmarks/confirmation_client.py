"""Supervise the isolated confirmation process and gate model promotion on its receipts."""
from __future__ import annotations

import asyncio
from hashlib import sha256
import json
from pathlib import Path
import re
import sys
from time import monotonic


class ReceiptBook:
    def __init__(self, runs):
        self.expected = {(run, kind, day): asyncio.Event() for run, days in runs.items()
                         for day in days for kind in ("candidate", "out")}
        self.items = {}
        self.received = {}
        self.replays = 0
        self.duplicates = 0

    def receive(self, receipt, replayed):
        key = receipt["run"], receipt["kind"], receipt["day"]
        if (key not in self.expected or type(receipt["offset"]) is not int or receipt["offset"] < 0
                or not re.fullmatch("[0-9a-f]{64}", receipt["digest"])
                or type(receipt["conflict"]) is not bool):
            raise ValueError("invalid or unexpected receipt")
        if replayed:
            self.replays += 1
        if key in self.items:
            if receipt != self.items[key]:
                raise ValueError("conflicting receipt")
            self.duplicates += 1
            return
        self.items[key] = dict(receipt)
        self.received[key] = monotonic()
        self.expected[key].set()

    async def confirm(self, run, day, message):
        key = run, "out", day
        if key not in self.expected:
            raise ValueError("unexpected confirmation key")
        await self.expected[key].wait()
        receipt = self.items[key]
        if receipt["offset"] != message.offset or receipt["digest"] != sha256(message.value).hexdigest():
            raise ValueError("durable confirmation does not match committed output")
        return self.received[key]


class ConfirmationClient:
    """Only one worker owns this new experiment directory. A lost worker is restarted once."""

    def __init__(self, root: Path, lanes, stats, crash):
        self.root = root
        self.runs = {lane.run: [e["event_time"] for e in lane.events] for lane in lanes}
        self.book = ReceiptBook(self.runs)
        self.ready = asyncio.Event()
        self.closing = False
        self.stats = stats
        self.stats.update(crash=crash, exits=[], complete=False)
        self.process = None
        self.task = None

    async def start(self):
        with (self.root / "runs.json").open("x", encoding="utf-8") as plan:
            json.dump(self.runs, plan)
        self.task = asyncio.create_task(self._monitor())
        await self._guard(self.ready.wait(), 30)

    async def _guard(self, operation, timeout):
        waiting = asyncio.create_task(operation)
        try:
            async with asyncio.timeout(timeout):
                done, _ = await asyncio.wait([waiting, self.task], return_when=asyncio.FIRST_COMPLETED)
                if self.task in done:
                    self.task.result()
                    raise RuntimeError("confirmation process stopped")
                return waiting.result()
        finally:
            waiting.cancel()
            await asyncio.gather(waiting, return_exceptions=True)

    async def _monitor(self):
        started = monotonic()
        for attempt in range(2):
            crash = self.stats["crash"] if attempt == 0 else None
            proc = await asyncio.create_subprocess_exec(
                sys.executable, "-m", "benchmarks.confirmation_worker", str(self.root),
                *(["--crash", crash] if crash else []), stdout=asyncio.subprocess.PIPE)
            self.process = proc
            async for line in proc.stdout:
                event = json.loads(line)
                if event.get("ready"):
                    self.stats["recovery_ms" if attempt else "startup_ms"] = (monotonic() - started) * 1000
                    self.ready.set()
                else:
                    self.book.receive(event["receipt"], event["replayed"])
            rc = await proc.wait()
            self.stats["exits"].append(rc)
            if self.closing:
                if rc not in (0, -15):
                    raise RuntimeError(f"confirmation shutdown failed: {rc}")
                return
            if attempt or rc not in (-9, 81, 82):
                raise RuntimeError(f"confirmation worker failed: {rc}")
            started = monotonic()

    async def confirm(self, lane, captured):
        async def verify():
            for i, (message, _) in enumerate(captured, lane.report["days"]):
                await self.book.confirm(lane.run, lane.events[i]["event_time"], message)
        await self._guard(verify(), 30)

    async def audit(self, lanes):
        async def all_received():
            for event in self.book.expected.values():
                await event.wait()

        await self._guard(all_received(), 15)
        rows = []
        for lane in lanes:
            for i, item in enumerate(lane.events):
                day = item["event_time"]
                out = lane.run, "out", day
                candidate = lane.run, "candidate", day
                a, b = self.book.items[candidate], self.book.items[out]
                if a["conflict"] or b["conflict"] or a["digest"] != b["digest"]:
                    raise RuntimeError("candidate and authoritative output differ")
                rows.append(dict(run=lane.run, day=day, offset=b["offset"], digest=b["digest"],
                                 prepared_ms=(self.book.received[candidate] - lane.sent_at[i]) * 1000,
                                 confirmed_ms=(self.book.received[out] - lane.sent_at[i]) * 1000))
        self.stats.update(receipts=rows, replays=self.book.replays, duplicates=self.book.duplicates)
        expected = {"before": 81, "after": 82}.get(self.stats["crash"])
        if expected and self.stats["exits"] != [expected]:
            raise RuntimeError("missing injected exit")

    async def close(self):
        if self.task is None:
            return
        self.closing = True
        if self.process and self.process.returncode is None:
            self.process.terminate()
        try:
            async with asyncio.timeout(10):
                await asyncio.shield(self.task)
        finally:
            if not self.task.done():
                self.task.cancel()
                await asyncio.gather(self.task, return_exceptions=True)
            if self.process and self.process.returncode is None:
                self.process.kill()
                await self.process.wait()
        self.stats["complete"] = "receipts" in self.stats
