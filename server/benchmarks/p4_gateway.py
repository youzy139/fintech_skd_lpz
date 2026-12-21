"""One private driver per isolated stack. Both the load client and result reader use Nginx."""
from __future__ import annotations

import asyncio
from contextlib import AsyncExitStack, asynccontextmanager, closing
import gc
from hashlib import sha256
from http.client import HTTPConnection
import json
from time import perf_counter as clock
from time import time_ns
import urllib.request

from fastapi import WebSocket
import uvicorn
import websockets

from .adaptive_batch import adaptive_group
from .p4_decision import check_delivery
from .p4_kafka_batch import send_batch, send_pipeline
from .p4_merge import merged
from .p4_model_inbox import ModelInbox
from .p4_partitioned import verify_quote
from .preview_commit import _infer
from .preview_result_service import create_app
from .preview_stream import _encode
from .realtime_features import distribution, verify_features


_ENTRY = "http://gateway:8080"
_LANES = tuple(f"{_ENTRY}/lane/{i}" for i in range(8))


def lane_url(base: str, lane: int) -> str:
    if base != _ENTRY or type(lane) is not int or not 0 <= lane < len(_LANES):
        raise ValueError("expected the private Nginx entry and lane 0..7")
    return _LANES[lane]


def _lane(base: str) -> str | None:
    if base == _ENTRY:
        return None
    if base not in _LANES:
        raise ValueError("unknown private Nginx entry")
    return base[-1]


def require_entry(headers, lane=None):
    def values(name):
        if hasattr(headers, "get_all"):
            return headers.get_all(name) or []
        return [headers[name]] if name in headers else []

    if values("X-MarketLens-Entry") != ["p4-nginx-v1"]:
        raise RuntimeError("expected private Nginx gateway")
    if values("X-MarketLens-Lane") != ([] if lane is None else [lane]):
        raise RuntimeError("wrong private Nginx lane")


def page_session(base):
    _lane(base)
    return closing(HTTPConnection("gateway", 8080, timeout=10))


def page(base, run, kind, after=0, *, fast=False, session=None):
    lane = _lane(base)
    url = f"{base}/results/{run}?kind={kind}&after={after}&limit=100"
    if fast:
        url += "&compact=true"
    if session is not None:
        session.request("GET", url.removeprefix(_ENTRY))
        with session.getresponse() as response:
            require_entry(response.headers, lane)
            if response.status != 200:
                raise RuntimeError(f"result page returned HTTP {response.status}")
            return json.load(response)
    with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(url, timeout=10) as response:
        require_entry(response.headers, lane)
        return json.load(response)


@asynccontextmanager
async def gateway(services, streams, *, port=8001):
    if type(port) is not int or not (port == 8001 or 8100 <= port <= 8107):
        raise ValueError("expected a private driver port")
    # The read-only result app has no write endpoint. Only this isolated harness
    # accepts an exact, predeclared workload, once, on the internal network.
    app = create_app(services)

    @app.websocket("/ingest/{run}")
    async def ingest(socket: WebSocket, run: str):
        await socket.accept()
        stream = streams.pop(run, None)
        if stream is None:
            await socket.close(1008)
            return
        try:
            async with asyncio.timeout(stream.timeout):
                await stream.ingest(socket)
            await socket.send_json({"acknowledged": stream.end})
            await socket.close()
        except Exception as exc:
            stream.failure = exc
            stream.ingress_failed.set()
            await socket.close(1011)

    server = uvicorn.Server(uvicorn.Config(app, host="0.0.0.0", port=port, ws="websockets",
                                          access_log=False, log_level="warning", timeout_graceful_shutdown=5))
    task = asyncio.create_task(server.serve())
    try:
        async with asyncio.timeout(10):
            while not server.started:
                if task.done():
                    await task
                    raise RuntimeError("result API exited before startup")
                await asyncio.sleep(0.02)
        yield
    finally:
        server.should_exit = True
        await task


@asynccontextmanager
async def connect(base, path):
    lane = _lane(base)
    async with websockets.connect("ws" + base[4:] + path, proxy=None, open_timeout=10,
                                  compression=None, max_queue=32, close_timeout=3) as socket:
        require_entry(socket.response.headers, lane)
        yield socket


def check_item(item, run, contract, seq, kind, source):
    if (item.get("kind"), item.get("run_id"), item.get("contract"), item.get("seq"),
            item.get("source_seq"), item["payload"]["seq"]) != (kind, run, contract, seq, source, source):
        raise ValueError("unmatched WebSocket result")


class Stream:
    """One phase. Bounded admission, ordered per-run inference and mandatory Flink join."""
    def __init__(self, client, service, lease, policy, quotes, samples, start, end, prefix, model, config,
                 *, lane=0, spool=None):
        self.client, self.run = client, client.run
        self.service, self.lease, self.policy = service, lease, policy
        self.quotes, self.samples, self.start, self.end = quotes, samples, start, end
        self.arrived, self.digest = prefix
        self.model = model
        self.config = config
        self.spool = spool
        self.offset_ms = config.interval_ms * lane / config.runs if config.stagger else 0
        self.source_groups = self.source_peak = 0
        self.sends = self.commits = self.merged_commits = self.max_commit = 0
        self.peak_inflight = 1
        self.send_epoch = None
        self.timeout = config.seconds + 90
        self.pipeline = getattr(config, "source_pipeline", False)
        self.pending = ModelInbox() if self.pipeline else asyncio.Queue(32)
        self.predictions = asyncio.Queue(4)
        self.acknowledged = asyncio.Queue(64)
        self.admission = asyncio.BoundedSemaphore(128)
        self.failure = None
        self.ingress_failed = asyncio.Event()
        self.online_audit = None
        self.delivery_proof = None
        self.credit_trace = None
        self.business = getattr(config, "business_commit", False)
        self.provisional = getattr(config, "provisional", False)
        self.early_received = start
        self.unpaired = {}
        self.delivered = self.released = start
        self.sent = self.received = start
        self.max_backlog = 0
        self.max_oldest_ms = 0
        self.raw = []
        self.visible = [] if spool is None else spool.visible
        self.verified = asyncio.Queue(4)

    async def batches(self, socket):
        cursor = self.start
        while cursor < self.end:
            # Never wait for the next scheduled burst to complete a send group.
            stop = min(cursor + self.config.kafka_batch, self.end,
                       (cursor // self.config.burst + 1) * self.config.burst)
            batch = []
            for i in range(cursor, stop):
                raw = await socket.receive_bytes()
                if getattr(self, "credit_trace", None) is not None and i < 128:
                    self.samples[i]["gateway_read_at"] = clock()
                quote = self.quotes[i]
                if raw != _encode(quote):
                    raise ValueError("input differs from the planned run")
                batch.append(quote)
            yield batch
            cursor = stop

    async def acknowledge(self, cursor, stop):
        self.sends += 1
        now = clock()
        for i in range(cursor, stop):
            self.samples[i]["ack_ms"] = (now - self.samples[i]["sent"]) * 1000
            await self.acknowledged.put(i)

    async def ingest(self, socket):
        if self.config.kafka_inflight > 1:
            self.peak_inflight = await send_pipeline(
                self.client, self.batches(socket), self.acknowledge, self.config.kafka_inflight)
            return
        cursor = self.start
        async for batch in self.batches(socket):
            if cursor == self.start and hasattr(self, "checkpoint_deployment"):
                deployment = self.checkpoint_deployment
                deployment["first_gateway_ms"] = time_ns() // 1_000_000
                print(f"ML_FIRST_INGRESS {self.run} {deployment['first_gateway_ms']}", flush=True)
            if getattr(self, "credit_trace", None) is not None and cursor < 128:
                started = clock()
                for row in self.samples[cursor:min(128, cursor + len(batch))]:
                    row["produce_at"] = started
            if self.config.kafka_batch == 1:
                await self.client.offer(batch[0])
            else:
                await send_batch(self.client, batch)
            await self.acknowledge(cursor, cursor + len(batch))
            cursor += len(batch)

    async def send(self, socket, barrier):
        if self.config.stagger and self.config.isolation == "process":
            # Every lane uses the last arrival, not its own wake-up time.
            # Late wake-ups count toward plan lag, including the first burst.
            self.send_epoch = await barrier.start_time(clock())
        else:
            await barrier.wait()
            self.send_epoch = clock()
        if getattr(self, "credit_trace", None) is not None:
            self.credit_trace.update(wall_ns=time_ns(), at=clock(), ready_epoch=self.send_epoch)
            if self.credit_trace["mode"] == "idle":
                self.send_epoch += 5
        origin = self.send_epoch + self.offset_ms / 1000
        for i in range(self.start, self.end):
            due = clock()
            if not self.config.restore:
                due = origin + (i // self.config.burst) * self.config.interval_ms / 1000
                if due > clock():
                    await asyncio.sleep(due - clock())  # pacing only, never used to assert delivery
            waiting = clock()
            await self.admission.acquire()
            now = clock()
            self.samples[i].update(sent=now, admission_ms=(now - waiting) * 1000,
                                   schedule_lag_ms=0 if self.config.restore else (now - due) * 1000)
            self.sent += 1
            self.max_backlog = max(self.max_backlog, self.sent - self.received)
            await socket.send(_encode(self.quotes[i]))
        if json.loads(await socket.recv()) != {"acknowledged": self.end}:
            raise ValueError("incomplete ingress")

    async def source(self):
        # Validate the exact Kafka bytes and the source position before any Journal append.
        limit = getattr(self.config, "source_batch", 1)
        if limit > 1:
            await self._source_batches(limit)
            return
        for i in range(self.start, self.end):
            if await self.acknowledged.get() != i:
                raise ValueError("unexpected ACK order")
            q = self.quotes[i]
            p, offset = self.client.positions[i + 1]
            await self.client.read_through(p, offset)
            self.digest = sha256(self.digest + _encode(q)).digest()
            now = clock()
            self.samples[i].update(source_ms=(now - self.samples[i]["sent"]) * 1000,
                                   partition=p, offset=offset, depth=self.pending.qsize())
            await self.pending.put(((q, self.digest.hex()), now))

    async def _source_batches(self, limit):
        first = self.start
        while first < self.end:
            if await self.acknowledged.get() != first:
                raise ValueError("unexpected ACK order")
            stop = min(first + 1 + self.acknowledged.qsize(), first + limit, self.end)
            for i in range(first + 1, stop):
                if self.acknowledged.get_nowait() != i:
                    raise ValueError("unexpected ACK order")
            taken = clock()
            quotes = [self.quotes[i] for i in range(first, stop)]
            records = await self.client.read_batch(first, stop, quotes)
            verified = clock()
            if len(records) != len(quotes):
                raise ValueError("incomplete Kafka input batch")
            self.source_groups += 1
            self.source_peak = max(self.source_peak, stop - first)
            batch = []
            pipeline = getattr(self, "pipeline", False)
            for i, (q, (p, offset, raw)) in enumerate(zip(quotes, records, strict=True), first):
                self.digest = sha256(self.digest + raw).digest()
                now = clock()
                row = self.samples[i]
                row.update(source_ms=(now - row["sent"]) * 1000, partition=p, offset=offset,
                           depth=self.pending.qsize(), source_rows=stop - first,
                           source_take_ms=(taken - row["sent"]) * 1000,
                           source_verify_ms=(verified - taken) * 1000,
                           source_fetch_ms=getattr(self.client, "last_fetch_wait_ms", 0.0))
                item = ((q, self.digest.hex()), now)
                if pipeline:
                    batch.append(item)
                else:
                    await self.pending.put(item)
                    row["source_put_ms"] = (clock() - now) * 1000
            if pipeline:
                await self.pending.put_group(batch)
                entered = clock()
                for i, (_, ready) in enumerate(batch, first):
                    self.samples[i]["source_put_ms"] = (entered - ready) * 1000
                    if getattr(self, "credit_trace", None) is not None and i < 128:
                        self.samples[i]["model_enqueued_at"] = entered
            first = stop

    async def watch_ingress(self):
        # Waiting for admission can prevent the client from reaching recv()
        # after a broker failure. Abort the exchange even with 128 outstanding.
        await self.ingress_failed.wait()
        raise RuntimeError("ingress failed") from self.failure

    async def infer(self):
        i = self.start
        while i < self.end:
            if getattr(self, "diagnostic", False):
                if i != 0 or self.end != 16:
                    raise ValueError("expected exactly one diagnostic model batch")
                before = clock()
                group = [await self.pending.get() for _ in range(16)]
                waited, strategy = (clock() - before) * 1000, "diagnostic"
            else:
                group, waited, strategy = await adaptive_group(self.pending, None, i, self.end, self.policy)
            inputs = [(q, digest, ready) for (q, digest), ready in group]
            dispatched = clock()
            if self.config.model == "thread":
                facts, begin, end = await asyncio.to_thread(_infer, self.model, self.arrived, inputs)
            else:
                facts, begin, end = await self.model.infer(inputs)
            returned = clock()
            if not dispatched <= begin <= end <= returned:
                raise ValueError("invalid model worker clock")
            for row, (_, _, ready) in zip(self.samples[i:i + len(group)], inputs, strict=True):
                row.update(batch=len(group), strategy=strategy, batch_wait_ms=waited, queue_ms=(begin - ready) * 1000,
                           dispatch_ms=(begin - dispatched) * 1000, response_ms=(returned - end) * 1000,
                           model_overhead_ms=((returned - end) + (begin - dispatched)) * 1000,
                           model_ms=(end - begin) * 1000)
            if getattr(self, "credit_trace", None) is not None and i < 128:
                for row in self.samples[i:min(128, i + len(group))]:
                    row.update(model_batch_first=i + 1, model_started_at=begin,
                               model_done_at=end, model_return_at=returned)
            await self.predictions.put((i, facts, end))
            i += len(group)
        await self.predictions.put(None)

    async def capture(self, preview):
        part = self.client.outputs[0 if preview else 1]
        values = [] if self.spool is None else (self.spool.preview if preview else self.spool.committed)
        for i in range(self.start, self.end):
            record = await self.client.next_record(part)
            now = clock()
            if not preview and getattr(self, "pipeline", False):
                # Preserve the original receive clock without bringing a checkpoint's
                # cold rows back through the event loop's live sample cache.
                self.samples.transaction_received(i, now)
            else:
                row = self.samples[i]
                row["preview_ms" if preview else "transaction_ms"] = (now - row["sent"]) * 1000
            if preview:
                await self.windows.put(record.value)
            values.append(record.value)
        return values

    async def check_batches(self):
        while (chunk := await self.predictions.get()) is not None:
            first, facts, computed = chunk
            for i, fact in enumerate(facts, first):
                pos = self.client.positions[i + 1]
                window = verify_quote(await self.windows.get(), self.quotes[i], pos)
                verify_features(window["features"], fact["features"])
                fact.update(features=window["features"], kafka_partition=pos[0], kafka_offset=pos[1])
                self.samples[i]["feature_compute_ms"] = window["compute_ns"] / 1e6
            checked = clock()
            for row in self.samples[first:first + len(facts)]:
                row["checked"] = checked
            if self.provisional:
                self.service.provisional(facts)
            if self.config.merge_rows:
                await self.verified.put(chunk)
            else:
                await self.write_group([chunk])
        if self.config.merge_rows:
            await self.verified.put(None)

    async def commit(self):
        async for group in merged(self.verified, self.config.merge_rows, self.config.merge_ms, self.samples,
                                  batch_limit=self.config.limit):
            await self.write_group(group)

    async def write_group(self, group):
        facts = [fact for _, batch, _ in group for fact in batch]
        begin = clock()
        if self.business:
            windows = [self.spool.preview[f["seq"] - 1] for f in facts]
            added, started, durable = await self.service.lane.call(
                self.service.append_verified, self.lease.owner, self.lease.epoch, facts, windows)
            if not begin <= started <= durable <= clock():
                raise ValueError("invalid decision clock")
        else:
            added, started, durable = await self.service.lane.timed(
                self.service.append_preview, self.lease.owner, self.lease.epoch, facts)
        resumed = clock()
        if added != len(facts):
            raise ValueError("unexpected duplicate journal append")
        self.commits += 1
        self.merged_commits += int(len(group) > 1)
        self.max_commit = max(self.max_commit, added)
        for first, batch, computed in group:
            for row in self.samples[first:first + len(batch)]:
                row.update(durable=durable, join_ms=(begin - computed) * 1000, journal_ms=(durable - started) * 1000,
                           commit_rows=added, verified_wait_ms=(begin - row["checked"]) * 1000,
                           journal_queue_ms=(started - begin) * 1000, journal_resume_ms=(resumed - durable) * 1000,
                           durable_ms=(durable - row["sent"]) * 1000)

    async def receive(self, socket):
        proof = self.delivery_proof
        for i in range(self.start, self.end):
            raw = await socket.recv()
            now = clock()
            item = json.loads(raw)
            if proof is not None:
                proof.expect("PREVIEW", item)
            check_item(item, self.run, self.service.contract, i + 1, "PREVIEW", i + 1)
            row = self.samples[i]
            row.update(visible=now, input_to_visible_ms=(now - row["sent"]) * 1000)
            payload = _encode(item["payload"])
            if proof is not None:
                proof.accept("PREVIEW", item, payload)
            digest = sha256(payload).digest()
            self.visible.append(digest)
            if self.provisional:
                self.pair_preview(i, digest)
            if getattr(self, "credit_trace", None) is not None and i < 128:
                row["preview_checked_at"] = clock()
            self.received += 1
            if self.online_audit is not None:
                self.online_audit.advance(self.received)
            self.release_received()

    def pair_preview(self, i, digest):
        if i in self.unpaired:
            if self.unpaired.pop(i) != digest:
                raise ValueError("provisional result differs from durable preview")
        else:
            self.unpaired[i] = digest

    async def receive_provisional(self, socket):
        for i in range(self.start, self.end):
            raw = await socket.recv()
            now = clock()
            item = json.loads(raw)
            check_item(item, self.run, self.service.contract, i + 1, "PROVISIONAL", i + 1)
            if (item.get("durable") is not False or type(item.get("epoch")) is not int
                    or item["epoch"] != self.lease.epoch):
                raise ValueError("invalid provisional subscription")
            self.pair_preview(i, sha256(_encode(item["payload"])).digest())
            row = self.samples[i]
            row.update(provisional_at=now, provisional_ms=(now - row["sent"]) * 1000)
            self.early_received += 1
            self.release_received()

    def release_received(self):
        # Keep raw arrival clocks. A COMMITTED received first is buffered until
        # the earlier state is verified. All streams share one admission limit.
        end = min(self.received, self.delivered) if self.business else self.received
        if self.provisional:
            end = min(end, self.early_received)
        while self.released < end:
            if self.business:
                row = self.samples[self.released]
                row["ordered_commit_ms"] = (clock() - row["sent"]) * 1000
            self.released += 1
            self.admission.release()

    async def receive_decisions(self, socket):
        proof = self.delivery_proof
        for i in range(self.start, self.end):
            raw = await socket.recv()
            now = clock()
            item = json.loads(raw)
            if proof is not None:
                proof.expect("COMMITTED", item)
            check_item(item, self.run, self.service.contract, i + 1, "COMMITTED", i + 1)
            check_delivery(item, self.run, self.service.contract, i + 1)
            if item["commit_epoch"] != self.lease.epoch:
                raise ValueError("stale decision subscription")
            if proof is not None:
                proof.accept("COMMITTED", item, _encode(item["payload"]))
            self.spool.decisions.append(sha256(_encode(item)).digest())
            self.samples[i]["committed_at"] = now
            if getattr(self, "credit_trace", None) is not None and i < 128:
                self.samples[i]["committed_checked_at"] = clock()
            self.delivered += 1
            self.release_received()

    async def monitor_loop(self, done, stage):
        """Timer overshoot on the shared event loop, independent of admission backpressure."""
        lags = []
        try:
            while not done.is_set():
                due = clock() + 0.010
                await asyncio.sleep(0.010)
                now = clock()
                lag = max(0.0, (now - due) * 1000)
                lags.append(lag)
                if getattr(self, "credit_trace", None) is not None and (self.send_epoch is None or now < self.send_epoch + 3):
                    self.credit_trace.setdefault("loop", []).append((now, lag))
        finally:
            if lags:
                stage.update(loop_lag_ms=distribution(lags), loop_probes=len(lags))

    async def observe(self, done, trace):
        while not done.is_set():
            now = clock()
            oldest = (now - self.samples[self.received]["sent"]) * 1000 if self.sent > self.received else 0
            self.max_oldest_ms = max(oldest, self.max_oldest_ms)
            trace.write(json.dumps(dict(at=now, sent=self.sent, visible=self.received,
                                        backlog=self.sent - self.received, oldest_ms=oldest,
                                        model_queue=self.pending.qsize(), predictions=self.predictions.qsize(),
                                        verified_queue=self.verified.qsize(),
                                        gc_collections=[g["collections"] for g in gc.get_stats()],
                                        audit_checked=self.online_audit.checked if self.online_audit else None)) + "\n")
            try:
                await asyncio.wait_for(done.wait(), 0.25)
            except TimeoutError:
                continue

    async def observe_group(self, done, stage):
        # A separate task keeps the 250 ms queue trace independent of Kafka RPC time.
        samples = stage["input_group_lag"] = []
        while not done.is_set():
            started = clock()
            try:
                async with asyncio.timeout(3):
                    lag = await self.client.group_lag()
                samples.append(dict(at=started, lag=lag, rpc_ms=(clock() - started) * 1000))
            except Exception as exc:
                # No inference from missing telemetry. Never substitute a source
                # read cursor or an old offset for a failed broker observation.
                samples.append(dict(at=started, error=type(exc).__name__))
            try:
                await asyncio.wait_for(done.wait(), 1)
            except TimeoutError:
                continue

    def finish_samples(self):
        # Read only after all WebSocket and transaction callbacks have settled.
        if self.provisional and (self.early_received != self.end or self.unpaired):
            raise ValueError("incomplete provisional delivery")
        if self.spool is not None:
            self.spool.verify_outputs()
            if len(self.spool.preview) != self.end:
                raise ValueError("missing spooled output")
        for row in self.samples[self.start:self.end]:
            row["websocket_ms"] = (row["visible"] - row["durable"]) * 1000
            row["planned_to_visible_ms"] = row["schedule_lag_ms"] + row["input_to_visible_ms"]
            if self.business:
                if not row["sent"] <= row["durable"] <= row["committed_at"]:
                    raise ValueError("business delivery before commit")
                if self.provisional and not row["checked"] <= row["provisional_at"]:
                    raise ValueError("unverified provisional delivery")
                elapsed = (row["committed_at"] - row["sent"]) * 1000
                if row["ordered_commit_ms"] < max(elapsed, row["input_to_visible_ms"], row.get("provisional_ms", 0)):
                    raise ValueError("out-of-order decision release")
                row.update(committed_ms=elapsed, planned_to_committed_ms=elapsed + row["schedule_lag_ms"],
                           decision_write_ms=row["journal_ms"])

    def record_startup(self, stage):
        # Use already captured timestamps, including the first real quote.
        # Keep launch-to-visible separate from the input-to-visible latency.
        stop = min(self.end, (self.start // self.config.burst + 1) * self.config.burst)
        rows = self.samples[self.start:stop]
        first = rows[0]
        keys = ("ack_ms", "source_ms", "preview_ms", "queue_ms", "model_ms", "input_to_visible_ms")
        burst = {key: distribution([row[key] for row in rows]) for key in keys}
        burst.update(rows=len(rows), source_after_ack_ms=distribution(
            [row["source_ms"] - row["ack_ms"] for row in rows]))
        stage.update(first_visible_ms=(first["visible"] - stage["phase_start"]) * 1000,
                     first_burst=burst)

    async def exchange(self, base, barrier, stage, trace, *, before_send=None):
        self.windows = asyncio.Queue(64)
        done = asyncio.Event()
        try:
            async with (asyncio.timeout(self.timeout), connect(base, f"/ingest/{self.run}") as writer,
                        connect(base, f"/ws/{self.run}?after={self.start}") as reader,
                        AsyncExitStack() as sockets, asyncio.TaskGroup() as group):
                if self.business:
                    decisions = await sockets.enter_async_context(
                        connect(base, f"/ws/{self.run}?kind=COMMITTED&after={self.start}"))
                    if self.delivery_proof is not None:
                        reader = self.delivery_proof.resumable("PREVIEW", reader, sockets, base)
                        decisions = self.delivery_proof.resumable("COMMITTED", decisions, sockets, base)
                    delivery = group.create_task(self.receive_decisions(decisions))
                if before_send is not None:
                    # Both business subscriptions stay open during the separate diagnostic exchange.
                    await before_send()
                if self.provisional:
                    early = await sockets.enter_async_context(
                        connect(base, f"/ws/{self.run}?kind=PROVISIONAL&after={self.start}"))
                    early_delivery = group.create_task(self.receive_provisional(early))
                group.create_task(self.observe(done, trace))
                if self.business and not self.config.restore:
                    group.create_task(self.observe_group(done, stage))
                watchdog = group.create_task(self.watch_ingress())
                group.create_task(self.monitor_loop(done, stage))
                for work in (self.source(), self.infer(), self.check_batches(), self.send(writer, barrier)):
                    group.create_task(work)
                if self.config.merge_rows:
                    group.create_task(self.commit())
                preview = group.create_task(self.capture(True))
                committed = group.create_task(self.capture(False))
                await self.receive(reader)
                if self.business:
                    await delivery
                if self.provisional:
                    await early_delivery
                watchdog.cancel()
                done.set()
            if self.spool is None:
                if preview.result() != committed.result():
                    raise ValueError("transactional Kafka output differs from preview")
                self.finish_samples()
            self.raw = preview.result()
            self.record_startup(stage)
            if self.source_groups:
                stage.update(source_groups=self.source_groups, source_peak=self.source_peak,
                             source_pipeline=self.pipeline, split_fetch=self.client.source_consumer is not None)
            stage.update(matched=self.end - self.start, scalar=self.model.fallback_count, backlog_max=self.max_backlog,
                         ingress_groups=self.sends, peak_inflight_groups=self.peak_inflight,
                         send_epoch=self.send_epoch, commits=self.commits, merged_commits=self.merged_commits,
                         largest_commit=self.max_commit, offset_ms=self.offset_ms,
                         backlog_final=self.sent - self.received, oldest_observed_ms=self.max_oldest_ms)
        except BaseException as exc:
            if self.failure:
                raise self.failure from exc
            raise
