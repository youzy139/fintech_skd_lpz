"""One resident, private model per run and lease. No broker or persistence handles."""
from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from hashlib import sha256
import multiprocessing as mp
from multiprocessing.connection import wait
import os
import pickle
from time import perf_counter as clock, process_time

from .model_ipc import BatchChannel, make_slot
from .preview_batch import BatchPreview
from .preview_commit import _infer


def _pack_bootstrap(ctx, *objects):
    """Only trusted in-process state. Never put large histories on spawn's startup pipe.

    On POSIX the parent also owns a reader until Process.start() returns.
    A child that dies during import can leave a large startup write blocked.
    Pass only an anonymous shared buffer descriptor and its digest instead.
    """
    raw = pickle.dumps(objects, protocol=pickle.HIGHEST_PROTOCOL)
    block = ctx.RawArray("B", len(raw))
    memoryview(block).cast("B")[:] = raw
    return block, sha256(raw).digest()


def _unpack_bootstrap(bootstrap):
    block, expected = bootstrap
    # Detach every unpickled object before the parent's allocator can reuse
    # the original block after the ready handshake.
    raw = bytes(memoryview(block).cast("B"))
    if sha256(raw).digest() != expected:
        raise ValueError("damaged private worker bootstrap")
    return pickle.loads(raw)


def _memory():
    if os.name == "nt":
        return None
    import resource
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss


async def _settled(function, *args, interrupt=None):
    """Retain ownership until the underlying thread exits, even on repeated cancellation."""
    work = asyncio.get_running_loop().run_in_executor(None, function, *args)
    try:
        return await asyncio.shield(work)
    except asyncio.CancelledError as cancelled:
        # Never queue the interrupt behind the very pipe reads it must unblock.
        if interrupt is not None and not work.done():
            interrupt()
        while not work.done():
            try:
                await asyncio.wait([work])
            except asyncio.CancelledError:
                continue
        if not work.cancelled():
            raise cancelled from work.exception()
        raise


def _validate(inputs, run, day, first):
    if not 1 <= len(inputs) <= 8:
        raise ValueError("expected 1..8 quotes")
    for i, (q, digest, _) in enumerate(inputs, first):
        if ((q["run_id"], q["day"], q["seq"]) != (run, day, i)
                or type(q["seq"]) is not int or len(digest) != 64):
            raise ValueError("wrong model run, day, cursor or digest")


def _check_reply(inputs, facts):
    for (quote, digest, _), fact in zip(inputs, facts, strict=True):
        if (fact["source_digest"] != digest or fact["input_offset"] != quote["seq"]
                or any(quote[k] != fact[k] for k in ("run_id", "day", "seq", "code", "revision", "value"))):
            raise ValueError("model reply differs from acknowledged quotes")


def _worker(connection, slot, bootstrap, vector=False):
    with connection:
        engine, arrived, run, cursor = _unpack_bootstrap(bootstrap)
        channel = BatchChannel(connection, slot)
        if vector:
            from .preview_vector import VectorPreview
            model = VectorPreview(engine)
        else:
            model = BatchPreview(engine)
        day = engine.day.isoformat()
        channel.send(("ready", os.getpid(), run, day, cursor))
        started = process_time()
        output_bytes = 0
        while (inputs := channel.recv()) is not None:
            _validate(inputs, run, day, cursor)
            result = _infer(model, arrived, inputs)
            cursor += len(inputs)
            output_bytes += channel.send((*result, model.fallback_count))
        channel.send(("closed", cursor, dict(result_bytes=output_bytes, peak_rss_kib=_memory(),
                                              active_cpu_s=process_time() - started, cpu_s=process_time())))


class Resident:
    """Exactly one request in flight. A partial RPC permanently invalidates this cursor."""

    def __init__(self, mode, engine, arrived, run, cursor, metrics):
        ctx = mp.get_context("spawn")
        self.parent, self.child = ctx.Pipe()
        slot = make_slot(ctx, mode)
        self.channel = BatchChannel(self.parent, slot)
        self.initial = (ctx, slot, engine, arrived)
        self.process = self.bootstrap = None
        self.run, self.day, self.cursor = run, engine.day.isoformat(), cursor
        self.metrics = metrics
        self.metrics.update(mode=mode, batches=0, input_bytes=0)
        self.ready = False
        self.fallback_count = 0

    def _start(self):
        try:
            ctx, slot, engine, arrived = self.initial
            self.initial = None
            self.bootstrap = _pack_bootstrap(ctx, engine, arrived, self.run, self.cursor)
            self.metrics["bootstrap_bytes"] = len(self.bootstrap[0])
            self.process = ctx.Process(target=_worker, args=(self.child, slot, self.bootstrap, self.metrics.get("vector", False)),
                                       daemon=True, name=f"preview-{self.run[:8]}")
            self.process.start()
        finally:
            self.child.close()

    def _handshake(self):
        # A Windows child may die before it detaches its duplicated pipe
        # handle. Waiting for pipe EOF alone can then block indefinitely.
        if self.parent not in wait([self.parent, self.process.sentinel]):
            raise EOFError("model exited before ready")
        return self.channel.recv()

    async def start(self):
        before = clock()
        await _settled(self._start)
        self.metrics["pid"] = self.process.pid
        async with asyncio.timeout(45):
            reply = await _settled(self._handshake, interrupt=self.process.kill)
        if reply != ("ready", self.process.pid, self.run, self.day, self.cursor):
            raise ValueError("wrong worker handshake")
        self.bootstrap = None
        self.metrics["startup_ms"] = (clock() - before) * 1000
        self.ready = True

    def _exchange(self, inputs):
        size = self.channel.send(inputs)
        return size, self.channel.recv()

    async def infer(self, inputs):
        if not self.ready:
            raise RuntimeError("model unavailable or busy")
        self.ready = False
        _validate(inputs, self.run, self.day, self.cursor)
        async with asyncio.timeout(15):
            size, (facts, begin, end, self.fallback_count) = await _settled(
                self._exchange, inputs, interrupt=self.process.kill)
        _check_reply(inputs, facts)
        self.cursor += len(facts)
        self.metrics["batches"] += 1
        self.metrics["input_bytes"] += size
        self.ready = True
        return facts, begin, end

    async def finish(self):
        if not self.ready:
            raise RuntimeError("model did not finish cleanly")
        self.ready = False
        async with asyncio.timeout(10):
            _, (kind, cursor, stats) = await _settled(self._exchange, None, interrupt=self.process.kill)
            if kind != "closed" or cursor != self.cursor:
                raise ValueError("worker cursor mismatch")
            self.metrics.update(stats)
            await _settled(self.process.join, 5)
            if self.process.exitcode != 0:
                raise RuntimeError("model process failed to exit cleanly")

    def close(self):
        # Terminating our private peer also wakes any timed-out blocking pipe I/O.
        self.child.close()
        if self.process is not None and self.process.pid is not None:
            if self.process.is_alive():
                self.process.terminate()
                self.process.join(3)
                if self.process.is_alive():
                    self.process.kill()
                    self.process.join(3)
            self.metrics["exitcode"] = self.process.exitcode
        self.parent.close()
        if self.process is not None:
            self.process.close()
        self.bootstrap = None


@asynccontextmanager
async def resident(mode, engine, arrived, run, first, stage, *, vector=False):
    metrics = stage["model_worker"] = {"mode": mode}
    if vector:
        if mode == "thread":
            raise ValueError("vector mode requires a separate model process")
        metrics["vector"] = True
    if mode == "thread":
        yield BatchPreview(engine)
        return
    worker = Resident(mode, engine, arrived, run, first, metrics)
    try:
        await worker.start()
        yield worker
        await worker.finish()
    finally:
        await _settled(worker.close)
