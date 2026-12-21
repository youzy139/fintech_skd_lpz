"""Overlap independent scalar replay with delivery. Only final reconciliation can authorize FINAL."""
from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager, ExitStack
from hashlib import sha256
import os
from threading import Condition, Event
from time import perf_counter as clock

from .p4_audit_metrics import PageTiming, request_timing, timings
from .p4_audit_process import PAGE, ScalarAudit
from .p4_cpu import audit_reader
from .p4_gateway import check_item, page, page_session
from .preview_model_process import _settled
from .preview_result_service import final_digest
from .preview_stream import _encode


def release_at(after, end, stride, lane, runs):
    """Pace full pages by visible rows and release the entire tail at end of input."""
    return min(end, after * stride + PAGE + (stride - 1) * PAGE * lane // runs)


def check_resume(previous, rows, epoch, start):
    """A prior audit cursor is never permission to skip replay on a new lease."""
    if len(rows) != start:
        raise ValueError("wrong persisted audit prefix")
    if not start:
        if previous is not None:
            raise ValueError("unexpected old audit")
        return
    if not previous or epoch <= previous["epoch"]:
        raise ValueError("stale audit lease")
    proof, info = previous["audit_worker"], previous["incremental"]
    digest = final_digest(rows)
    if (proof["exitcode"] != 0 or proof["rows"] != start or info["rows"] != start
            or any(value != digest for value in (proof["digest"], info["digest"], previous["audit_digest"]))):
        raise ValueError("restored audit prefix mismatch")


class IncrementalAudit:
    """One thread owns the blocking HTTP and audit channel. Share only a monotone cursor.

    The Journal is the backlog. No audit page is queued in the delivery loop,
    and no live spool or SQLite writer is accessed from the audit thread.
    """

    def __init__(self, root, base, contract, reference, seed, quotes, start, end, stage,
                 *, stride=1, lane=0, runs=1, audit_cache=False, delta=False, seal_pipeline=False):
        if not 0 <= start < end <= len(quotes):
            raise ValueError("invalid incremental audit range")
        if (any(type(value) is not int for value in (stride, lane, runs))
                or not 1 <= stride <= 4 or not 0 <= lane < runs <= 8):
            raise ValueError("invalid audit pacing")
        if type(audit_cache) is not bool:
            raise ValueError("invalid audit cache flag")
        if type(delta) is not bool or delta and not audit_cache:
            raise ValueError("invalid audit policy")
        self.audit_cache, self.delta = audit_cache, delta
        self.seal_pipeline = seal_pipeline
        self.stride, self.lane, self.runs = stride, lane, runs
        self.waiting_for = None
        self.run = seed["run_id"]
        self.base, self.contract = base, contract
        self.reference, self.seed, self.quotes = reference, seed, quotes
        self.stage, self.end = stage, end
        self.path = root / f"{self.run}.{stage['epoch']}.audit.jsonl"
        self.visible, self.checked, self.peak = start, 0, start
        self.changed = Condition()
        self.cancelled = Event()
        self.task = None
        self.info = stage["incremental"] = dict(replayed=start, rows=0, pages=0, online_http_ms=0,
                                               progress_file=self.path.name, stride=stride)

    def advance(self, visible: int) -> None:
        """Called only after a matching, durable PREVIEW arrives via Nginx."""
        with self.changed:
            if type(visible) is not int or visible != self.visible + 1 or visible > self.end:
                raise ValueError("noncontiguous audit visibility")
            self.visible = visible
            self.peak = max(self.peak, visible - self.checked)
            if visible == self.waiting_for:
                self.changed.notify()

    def mark_seal(self):
        with self.changed:
            if self.visible != self.end:
                raise ValueError("incomplete audit visibility")
            self.info.update(checked_at_seal=self.checked, peak_pending=self.peak)

    def _interrupt(self):
        with self.changed:
            self.cancelled.set()
            self.changed.notify_all()

    def _next_page(self, after, stop, process, resources=None, timing=None):
        if timing:
            waiting = timing.now()
        with self.changed:
            self.waiting_for = release_at(after, self.end, self.stride, self.lane, self.runs)
            while self.visible < self.waiting_for and not self.cancelled.is_set():
                if process.exitcode is not None:
                    raise EOFError("scalar auditor exited while waiting for a durable page")
                self.changed.wait(timeout=.25)
            self.waiting_for = None
            if self.cancelled.is_set():
                raise InterruptedError("online audit cancelled")
            visible = self.visible
        if timing:
            timing.elapsed("wait_visible", waiting)
            started = timing.now()
            with request_timing(self.run, after, timing):
                result = self._request(after, visible, resources)
            timing.elapsed("http", started)
        else:
            result = self._request(after, visible, resources)
        # done is relative to this live snapshot. It may change before the
        # next page. The entire cursor sequence is rechecked after the barrier.
        if (len(result["items"]) != stop - after or type(result["next_cursor"]) is not int
                or result["next_cursor"] != stop or type(result["done"]) is not bool
                or stop == self.end and not result["done"] or stop < visible and result["done"]):
            raise ValueError("invalid incremental audit page")
        return result["items"]

    def _request(self, after, visible, resources):
        before = clock()
        if self.seal_pipeline and visible == self.end and resources is not None:
            # Only reuse the connection during contiguous drain. Online
            # requests can be separated by an arbitrarily long idle period.
            if self._session is None:
                self._session = resources.enter_context(page_session(self.base))
            result = page(self.base, self.run, "PREVIEW", after, fast=True, session=self._session)
        else:
            result = page(self.base, self.run, "PREVIEW", after)
        self.info["online_http_ms"] += (clock() - before) * 1000
        return result

    @audit_reader
    def _work(self, loop, ready):
        digest = sha256()
        self._session = None
        metrics = None
        if os.environ.get("MARKETLENS_P4_AUDIT_METRICS") == "1":
            metrics = self.path.parent, self.run, self.stage["epoch"]
        with ExitStack() as resources, self.path.open("xb") as trace, ScalarAudit(
                self.reference, self.seed, self.end, self.cancelled,
                **({"metrics": metrics} if metrics else {}),
                **({"cached": True} if self.audit_cache else {}),
                **({"incremental": True} if self.delta else {})) as worker:
            record = resources.enter_context(timings(metrics, "reader"))
            loop.call_soon_threadsafe(ready.set)
            for after in range(0, self.end, PAGE):
                stop = min(after + PAGE, self.end)
                timing = PageTiming() if record else None
                items = self._next_page(after, stop, worker.process, resources, timing)
                if timing:
                    before = timing.now()
                for index, item in enumerate(items, after):
                    check_item(item, self.run, self.contract, index + 1, "PREVIEW", index + 1)
                    fact = item["payload"]
                    if index:
                        digest.update(b"\n")
                    digest.update(_encode(fact))
                    worker.submit(self.quotes[index], fact)
                hexdigest = digest.hexdigest()
                if timing:
                    timing.elapsed("prepare", before)
                    before = timing.now()
                if worker.confirm_page(hexdigest) != stop:
                    raise ValueError("incorrect incremental audit acknowledgement")
                if timing:
                    timing.elapsed("receipt_wait", before)
                with self.changed:
                    self.checked = stop
                    visible = self.visible
                self.info.update(rows=stop, pages=self.info["pages"] + 1, digest=hexdigest)
                # Evidence only. A partial trace is never a recovery credential.
                if timing:
                    before = timing.now()
                trace.write(_encode(dict(run=self.run, contract=self.contract, epoch=self.stage["epoch"],
                                         pid=worker.process.pid, rows=stop, visible=visible,
                                         digest=hexdigest, checked_at=clock())) + b"\n")
                trace.flush()
                if timing:
                    timing.elapsed("receipt_write", before)
                    record(timing, stop, stop - after)
            proof = worker.finish(digest.hexdigest())
            os.fsync(trace.fileno())
        self.info["finished_at"] = clock()
        return proof

    @asynccontextmanager
    async def running(self):
        if self.task is not None:
            raise RuntimeError("incremental audit already started")
        self.info["started_at"] = clock()
        ready = asyncio.Event()
        async with asyncio.TaskGroup() as tasks:
            self.task = tasks.create_task(_settled(self._work, asyncio.get_running_loop(), ready,
                                                   interrupt=self._interrupt))
            await ready.wait()
            try:
                yield self
            finally:
                self._interrupt()
            if "audit_digest" not in self.stage:
                raise RuntimeError("incremental audit not reconciled")

    async def drain(self):
        if self.task is None or "checked_at_seal" not in self.info or "drain_ms" in self.info:
            raise RuntimeError("invalid incremental audit drain")
        before = clock()
        proof = await self.task
        self.info["drain_ms"] = (clock() - before) * 1000
        if (self.checked != self.end or proof["rows"] != self.end or proof["exitcode"] != 0
                or proof["digest"] != self.info["digest"] or proof["pages"] != self.info["pages"]
                or proof["pid"] <= 0 or proof["pid"] == os.getpid()):
            raise ValueError("incomplete incremental audit proof")
        return proof
