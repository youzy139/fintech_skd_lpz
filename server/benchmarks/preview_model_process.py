"""One resident, private model per run and lease. No broker or persistence handles."""
from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from copy import deepcopy
import gc
from hashlib import sha256
from math import isfinite
import multiprocessing as mp
from multiprocessing.connection import wait
import os
import pickle
from time import perf_counter as clock, process_time

from .adaptive_batch import P4_BATCH_SIZES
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


def _validate(inputs, run, day, first, batch_limit=8):
    if (type(batch_limit) is not int or batch_limit not in P4_BATCH_SIZES
            or not 1 <= len(inputs) <= batch_limit):
        raise ValueError("quote count exceeds the model batch policy or is empty")
    for i, (q, digest, _) in enumerate(inputs, first):
        if ((q["run_id"], q["day"], q["seq"]) != (run, day, i)
                or type(q["seq"]) is not int or len(digest) != 64):
            raise ValueError("wrong model run, day, cursor or digest")


def _check_reply(inputs, facts):
    for (quote, digest, _), fact in zip(inputs, facts, strict=True):
        if (fact["source_digest"] != digest or fact["input_offset"] != quote["seq"]
                or any(quote[k] != fact[k] for k in ("run_id", "day", "seq", "code", "revision", "value"))):
            raise ValueError("model reply differs from acknowledged quotes")


_WARM_BATCHES = (8, 16)


def _warm_vector(engine):
    """Exercise both shapes before ready, with no access to the live quotes or cursor."""
    from .preview_vector import VectorPreview

    before, cpu, collections = clock(), process_time(), gc.get_stats()
    # Prepare a scheduled refit from closed days only. No state ever flows
    # back from the synthetic session. _DayModel checks the live training
    # frame for exact equality before serving its private fitted estimators.
    base, live = engine._base, engine._model
    count = len(base.features)
    reuse = count >= live.minimum_history and (base.model_session.fitted is None
                                              or (count - live.minimum_history) % live.refit_interval == 0)
    if reuse:
        history = base.features.tail(live.training_window)
        if history.index.max().date() >= engine.day:
            raise ValueError("model warmup used an unexpected training prefix")
        if live._train is None:
            live._fit(history)
    trial = VectorPreview(deepcopy(engine), batch_limit=16)
    prices = [(code, float(base._closes[-1][i])) for i, code in enumerate(base._codes)
              if base._closes and all(isfinite(row[i]) and row[i] > 0 for row in base._closes)]
    if not prices:
        raise ValueError("model warmup requires a complete historical price series")
    arrived, run, day = {}, "warmup", engine.day.isoformat()
    seq = 1
    for size in _WARM_BATCHES:
        group = []
        for _ in range(size):
            revision, pos = divmod(seq - 1, len(prices))
            code, close = prices[pos]
            quote = dict(run_id=run, day=day, seq=seq, code=code, revision=revision + 1,
                         value=close * (1 + (-1 if seq % 2 else 1) * seq / 10000))
            group.append((quote, sha256(f"warmup-{seq}".encode()).hexdigest(), 0.))
            seq += 1
        facts, _, _ = _infer(trial, arrived, group)
        _check_reply(group, facts)
    if trial._session is None:
        raise ValueError("model warmup did not exercise vector inference")
    return dict(warmup_batches=list(_WARM_BATCHES), warmup_ms=(clock() - before) * 1000,
                warmup_cpu_s=process_time() - cpu, warmup_fit_reused=reuse,
                warmup_gc_collections=[new["collections"] - old["collections"]
                                       for old, new in zip(collections, gc.get_stats(), strict=True)])


def identity(contract, run, first, count):
    from .p4_decision import event_id
    return contract, first, tuple(event_id(run, contract, i) for i in range(first, first + count))


def validate_identity(reply, contract, run, inputs):
    facts, begin, end, fallback, metadata = reply
    if metadata != identity(contract, run, inputs[0][0]["seq"], len(inputs)):
        raise ValueError("unexpected batch, event or model contract")
    return facts, begin, end, fallback


def _worker(connection, slot, bootstrap, vector=False, batch_limit=8, warmup=False, timing=None, contract=None):
    with connection:
        engine, arrived, run, cursor = _unpack_bootstrap(bootstrap)
        channel = BatchChannel(connection, slot)
        stats = _warm_vector(engine) if warmup else None
        if vector:
            from .preview_vector import VectorPreview
            model = VectorPreview(engine, batch_limit=batch_limit)
        else:
            model = BatchPreview(engine)
        day = engine.day.isoformat()
        channel.send(("ready", os.getpid(), run, day, cursor, batch_limit, stats))
        started = process_time()
        output_bytes = 0
        channel.tracing = timing is not None
        while (inputs := channel.recv()) is not None:
            _validate(inputs, run, day, cursor, batch_limit)
            result = _infer(model, arrived, inputs)
            cursor += len(inputs)
            reply = (*result, model.fallback_count)
            if timing is not None:
                reply += (identity(contract, run, inputs[0][0]["seq"], len(inputs)),)
            size = channel.send(reply)
            if timing is not None:
                # Export clocks only after process exit. No extra IPC on the critical path.
                offset = (inputs[0][0]["seq"] - 1) * 3
                timing[offset:offset+3] = channel.encoded, clock(), size
            output_bytes += size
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
        self.batch_limit = metrics["batch_limit"]
        self.metrics.update(mode=mode, batches=0, input_bytes=0)
        self.trace = metrics.get("model_return")
        self.timing = ctx.RawArray("d", 3 * metrics["last_sequence"]) if self.trace else None
        self.channel.tracing = bool(self.trace)
        self.ready = False
        self.fallback_count = 0

    def _start(self):
        try:
            ctx, slot, engine, arrived = self.initial
            self.initial = None
            self.bootstrap = _pack_bootstrap(ctx, engine, arrived, self.run, self.cursor)
            self.metrics["bootstrap_bytes"] = len(self.bootstrap[0])
            self.process = ctx.Process(target=_worker, args=(self.child, slot, self.bootstrap,
                                                            self.metrics.get("vector", False), self.batch_limit,
                                                            self.metrics["warmup_enabled"], self.timing,
                                                            self.metrics.get("model_contract")),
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
        if reply[:-1] != ("ready", self.process.pid, self.run, self.day, self.cursor, self.batch_limit):
            raise ValueError("wrong worker handshake")
        stats = reply[-1]
        if self.metrics["warmup_enabled"]:
            if not isinstance(stats, dict) or stats.get("warmup_batches") != list(_WARM_BATCHES):
                raise ValueError("model warmup not confirmed")
            self.metrics.update(stats)
        elif stats is not None:
            raise ValueError("unexpected model warmup")
        self.bootstrap = None
        self.metrics["startup_ms"] = (clock() - before) * 1000
        self.ready = True

    def _exchange(self, inputs):
        size = self.channel.send(inputs)
        reply = self.channel.recv()
        if self.trace and inputs is not None:
            reply = validate_identity(reply, self.metrics["model_contract"], self.run, inputs)
        return size, reply

    async def infer(self, inputs):
        if not self.ready:
            raise RuntimeError("model unavailable or busy")
        self.ready = False
        _validate(inputs, self.run, self.day, self.cursor, self.batch_limit)
        async with asyncio.timeout(15):
            size, (facts, begin, end, self.fallback_count) = await _settled(
                self._exchange, inputs, interrupt=self.process.kill)
        if self.trace:
            self.resumed = clock()
        _check_reply(inputs, facts)
        self.cursor += len(facts)
        self.metrics["batches"] += 1
        self.metrics["input_bytes"] += size
        self.ready = True
        if self.trace:
            self.ticks = self.channel.received, self.channel.decoded, self.resumed, clock()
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
async def resident(mode, engine, arrived, run, first, stage, *, vector=False, batch_limit=8, warmup=False, trace=None, last_sequence=None, contract=None):
    if (type(batch_limit) is not int or batch_limit not in P4_BATCH_SIZES
            or batch_limit > 8 and not vector):
        raise ValueError("invalid model batch limit or missing vector mode")
    if type(warmup) is not bool or warmup and (not vector or batch_limit != 16):
        raise ValueError("model warmup requires vector mode and a batch limit of 16")
    metrics = stage["model_worker"] = {"mode": mode, "warmup_enabled": warmup}
    if vector:
        if mode == "thread":
            raise ValueError("vector mode requires a separate model process")
        metrics["vector"] = True
    if mode == "thread":
        yield BatchPreview(engine)
        return
    metrics["batch_limit"] = batch_limit
    if trace:
        if mode != "pipe" or trace not in ("sync", "direct") or not first <= last_sequence <= 999_000:
            raise ValueError("invalid model return probe")
        metrics.update(model_return=trace, last_sequence=last_sequence, model_contract=contract)
    worker = Resident(mode, engine, arrived, run, first, metrics)
    try:
        await worker.start()
        yield worker
        await worker.finish()
    finally:
        await _settled(worker.close)
