"""Isolated model return clocks. One private pipe per lane, one inference at a time."""
from __future__ import annotations

import asyncio
from collections import deque
from threading import Condition
from time import perf_counter as clock

from .adaptive_batch import adaptive_group, choose_batch_size
from .preview_model_process import _check_reply, _settled, _validate
from .p4_decision import event_id


async def publish(stream, start, inputs, strategy, dispatched, reply, ticks):
    facts, begin, end = reply
    read, decoded, resumed, matched = ticks
    if not dispatched <= begin <= end <= read <= decoded <= resumed <= matched:
        raise ValueError("invalid model return clocks")
    for row, (_, _, ready) in zip(stream.samples[start:start+len(inputs)], inputs, strict=True):
        row.update(batch=len(inputs), strategy=strategy, batch_wait_ms=0., queue_ms=(begin-ready)*1000,
                   dispatch_ms=(begin-dispatched)*1000, response_ms=(matched-end)*1000,
                   model_overhead_ms=((matched-end)+(begin-dispatched))*1000, model_ms=(end-begin)*1000)
    await stream.predictions.put((start, facts, end))
    stream.samples[start].update(model_begin=begin, model_end=end, result_read=read, decoded=decoded,
                                 resumed=resumed, matched=matched, distributed=clock())


async def measure(stream):
    i = stream.start
    if stream.config.model_return == "direct":
        return await direct(stream)
    if stream.config.model_return != "sync":
        raise ValueError("unknown return experiment")
    while i < stream.end:
        group, _, strategy = await adaptive_group(stream.pending, None, i, stream.end, stream.policy)
        inputs = [(q, digest, ready) for (q, digest), ready in group]
        dispatched = clock()
        reply = await stream.model.infer(inputs)
        await publish(stream, i, inputs, strategy, dispatched, reply, stream.model.ticks)
        i += len(inputs)
    await stream.predictions.put(None)


def seal_trace(stream):
    """Read child-only clocks after join. The reader can finish before send_bytes returns."""
    model, i = stream.model, stream.start
    batches = size = 0
    while i < stream.end:
        row = stream.samples[i]
        encoded, written, length = model.timing[i*3:i*3+3]
        count = row["batch"]
        if (not row["model_end"] <= encoded <= written or encoded > row["result_read"]
                or length <= 0 or not 0 < count <= 16 or i + count > stream.end):
            raise ValueError("missing or inconsistent worker clocks")
        row.update(encoded=encoded, written=written, result_bytes=int(length), batch_id=i+1,
                   model_version=stream.service.contract,
                   event_ids=[event_id(stream.run, stream.service.contract, seq)
                              for seq in range(i+1, i+count+1)])
        size += int(length)
        batches += 1
        i += count
    if size != model.metrics["result_bytes"] or batches != model.metrics["batches"]:
        raise ValueError("incomplete model capture")


class Dispatch:
    """32 verified inputs. Only the private pump touches the pipe during exchange."""
    maxsize = 32

    def __init__(self):
        self.loop = asyncio.get_running_loop()
        self.lock = Condition()
        self.items = deque()
        self.space = asyncio.Event()
        self.available = asyncio.Event()
        self.stopped = self.busy = False
        self.result = None
        self.peak = 0

    def qsize(self):
        with self.lock:
            return len(self.items)

    async def put_group(self, rows):
        if not 1 <= len(rows) <= self.maxsize:
            raise ValueError("invalid source group")
        while True:
            with self.lock:
                if self.stopped:
                    raise RuntimeError("model dispatcher closed")
                if len(self.items) + len(rows) <= self.maxsize:
                    self.items.extend(rows)
                    self.lock.notify()
                    return
                self.space.clear()
            await self.space.wait()

    def take(self, policy, remaining):
        with self.lock:
            self.lock.wait_for(lambda: self.items or self.stopped)
            if self.stopped:
                raise InterruptedError("model dispatcher closed")
            size, strategy = choose_batch_size(min(len(self.items), remaining), policy)
            group = [self.items.popleft() for _ in range(size)]
        self.loop.call_soon_threadsafe(self.space.set)
        return [(q, digest, ready) for (q, digest), ready in group], strategy

    def deliver(self, result):
        with self.lock:
            if self.busy or self.stopped:
                raise RuntimeError("model return slot unavailable")
            self.result, self.busy, self.peak = result, True, 1
        self.loop.call_soon_threadsafe(self.available.set)

    async def receive(self):
        await self.available.wait()
        self.available.clear()
        with self.lock:
            if self.result is None:
                raise RuntimeError("missing model result")
            result, self.result = self.result, None
            return result

    def release(self):
        with self.lock:
            if not self.busy or self.result is not None:
                raise RuntimeError("invalid model acknowledgement")
            self.busy = False
            self.lock.notify()

    def interrupt(self, model):
        with self.lock:
            self.stopped = True
            self.lock.notify_all()
        self.space.set()
        model.process.kill()

    def pump(self, model, policy, end):
        from .preview_model_process import validate_identity
        if not model.ready or policy.max_wait_ms != 0:
            raise ValueError("invalid model session")
        model.ready = False
        while model.cursor <= end:
            i = model.cursor - 1
            inputs, strategy = self.take(policy, end - i)
            dispatched = clock()
            _validate(inputs, model.run, model.day, i + 1, model.batch_limit)
            size = model.channel.send(inputs)
            # N is in the parent's one-slot handoff. N+1 may compute, but
            # cannot fill that slot or authorize N+2 until N is dispatched.
            with self.lock:
                self.lock.wait_for(lambda: not self.busy or self.stopped)
                if self.stopped:
                    raise InterruptedError("return cancelled")
            admitted = clock()
            if not model.parent.poll(15):
                raise TimeoutError("model response timeout")
            facts, begin, finished, fallback = validate_identity(
                model.channel.recv(), model.metrics["model_contract"], model.run, inputs)
            _check_reply(inputs, facts)
            checked = clock()
            model.cursor += len(facts)
            model.fallback_count = fallback
            model.metrics["batches"] += 1
            model.metrics["input_bytes"] += size
            self.deliver((i, inputs, strategy, dispatched, (facts, begin, finished),
                          model.channel.received, model.channel.decoded, checked, admitted))
        model.metrics.update(handoff_peak=self.peak)
        model.ready = True


async def direct(stream):
    inbox, model = stream.pending, stream.model
    i = stream.start
    async with asyncio.TaskGroup() as tasks:
        tasks.create_task(_settled(inbox.pump, model, stream.policy, stream.end,
                                   interrupt=lambda: inbox.interrupt(model)))
        while i < stream.end:
            async with asyncio.timeout(30):
                first, inputs, strategy, dispatched, reply, read, decoded, checked, admitted = await inbox.receive()
            resumed = clock()
            if first != i or not decoded <= checked <= resumed:
                raise ValueError("out-of-order model handoff")
            await publish(stream, i, inputs, strategy, dispatched, reply, (read, decoded, resumed, clock()))
            stream.samples[i].update(reply_checked=checked, read_admitted=admitted)
            inbox.release()
            i += len(inputs)
    await stream.predictions.put(None)
