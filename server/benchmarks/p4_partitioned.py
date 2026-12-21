"""Transport for the private, per-run Flink quote benchmark."""
from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager, AsyncExitStack
from datetime import date, datetime, timedelta, timezone
from hashlib import sha256
import json
from time import perf_counter as clock, time_ns
from types import SimpleNamespace

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from aiokafka.errors import GroupCoordinatorNotAvailableError

from app.services.flink import FlinkJobManager
from .asset_ticks import partition_for
from .preview_stream import _encode
from .realtime_features import BROKER, check_drained, finish_job, verify_features

SESSION = "rt-incremental-partitioned-v1"
ENTRY = "com.marketlens.flink.PartitionedIncrementalJob"


async def _settle_job_call(command):
    """Cancelling an await cannot stop Flink's blocking REST call in its thread."""
    task = asyncio.create_task(command)
    cancelled = None
    while not task.done():
        try:
            await asyncio.wait([task])
        except asyncio.CancelledError as exc:
            cancelled = exc
    return task.result(), cancelled


class QuotePlan:
    """Random access to deterministic revisions without materializing the entire run."""
    def __init__(self, base, size):
        if not base or not len(base) <= size <= 999_000:
            raise ValueError("invalid quote count")
        self.base, self.indices = base, range(size)

    def __len__(self):
        return len(self.indices)

    def __getitem__(self, key):
        if isinstance(key, slice):
            return (self[i] for i in self.indices[key])
        i = self.indices[key]
        cycle, pos = divmod(i, len(self.base))
        item = self.base[pos]
        factor = 1 if not cycle or i + len(self.base) >= len(self) else 1 + (cycle % 11 - 5) / 10000
        # Simulated exchange clock, not a claim about the source files.
        stamp = datetime.fromisoformat(item["day"] + "T09:30:00+00:00")
        stamp += timedelta(milliseconds=i ^ 1)
        return dict(item, seq=i + 1, revision=cycle + 1, value=item["value"] * factor,
                    event_time=stamp.isoformat(timespec="milliseconds").replace("+00:00", "Z"))


def workload(base, size):
    """Synthetic updates around a real daily panel. Last revision restores actual closes."""
    if size > 100_000:
        raise ValueError("invalid quote count")
    yield from QuotePlan(base, size)


class Job(FlinkJobManager):
    def _program_args(self, session_id, run_id, kafka):
        args = dict(sessionId=session_id, runId=run_id, bootstrapServers=BROKER,
                    checkpointDir=self.settings["checkpoint_dir"], checkpointInterval=5000,
                    groupId=f"marketlens-flink-partitioned-{run_id}", inputTopic=kafka["topic"],
                    previewTopic=self.settings["preview"], outputTopic=self.settings["out"],
                    partitionCount=self.settings["partitions"], parallelism=2, bufferMs=self.settings["buffer"])
        if self.settings.get("source_commit", "stock") != "stock":
            args["sourceCommit"] = self.settings["source_commit"]
        if self.settings.get("deployment_token"):
            args["deploymentToken"] = self.settings["deployment_token"]
        if self.settings.get("first_credit"):
            args["firstCreditTrace"] = "true"
        if self.settings.get("diagnostic_run"):
            args["diagnosticRun"] = self.settings["diagnostic_run"]
        return [part for key, value in args.items() for part in (f"--{key}", str(value))]

    def _start_sync(self, session_id, run_id, kafka, savepoint_path=None):
        if not self.settings.get("deployment_token"):
            return super()._start_sync(session_id, run_id, kafka, savepoint_path)
        payload = dict(parallelism=1, programArgsList=self._program_args(session_id, run_id, kafka))
        if savepoint_path:
            payload["savepointPath"] = savepoint_path
        return self._request_sync(f"/jars/{self._jar_id_sync()}/run", payload)["jobid"]

    def _request_sync(self, path, payload=None, method=None):
        if path.startswith("/jars/") and path.endswith("/run"):
            payload = {**payload, "entryClass": ENTRY}
        return super()._request_sync(path, payload, method)


class _SealJob(FlinkJobManager):
    """Run the standard final checkpoint, retaining the *requested* ID for the probe."""
    def __init__(self, job, stage):
        super().__init__(job.settings)
        self.request = job._request_sync
        self.proof = stage["seal_checkpoint"]
        self.path = f"/jobs/{stage['job']}/checkpoints"

    def _request_sync(self, path, payload=None, method=None):
        if path == self.path and method == "POST":
            self.proof["requested_at"] = clock()
        result = self.request(path, payload, method)
        if path == self.path and method == "POST":
            self.proof["request_id"] = result.get("request-id")
        elif path == self.path + "/" + str(self.proof.get("request_id")):
            status = result.get("status")
            if (status.get("id") if isinstance(status, dict) else status) == "COMPLETED":
                operation = result.get("operation") or {}
                cid = operation.get("checkpointId")
                if operation.get("failureCause") is not None or type(cid) is not int or cid <= 0:
                    raise RuntimeError("failed seal checkpoint operation")
                self.proof.update(checkpoint_id=cid, completed_at=clock())
        return result


def verify_quote(raw, quote, position):
    item = json.loads(raw)
    expected = {k: v for k, v in quote.items() if k != "kind"}
    expected.update(complete=False, partition=position[0], offset=position[1])
    if (not isinstance(item, dict) or item.keys() != expected.keys() | {"compute_ns", "features"}
            or any(type(item[k]) is not type(v) or item[k] != v for k, v in expected.items())
            or type(item["compute_ns"]) is not int or item["compute_ns"] < 0
            or type(item["features"].get("sample_count")) is not int):
        raise ValueError("Flink result differs from the acknowledged input")
    return item


class Partitioned:
    """Exactly one new group and one set of topics for the lifetime of a run."""
    def __init__(self, seed, buffer_ms):
        self.run, self.day = seed["run_id"], seed["day"]
        self.parts = seed["partitions"]
        self.topics = {k: f"marketlens.rt.{self.run}.inc-partitioned-{k}" for k in ("in", "preview", "out")}
        self.manager = Job(dict(rest_url="http://jobmanager:8081", checkpoint_dir="file:///opt/flink/checkpoints",
                                partitions=len(self.parts), buffer=buffer_ms, **self.topics))
        self.targets = dict.fromkeys(self.parts, 0)
        self.counts = dict.fromkeys(self.parts, 0)
        self.tails = dict.fromkeys(self.parts, -1)
        self.hashes = [sha256() for _ in self.parts]
        self.positions = {}
        self._source_cursor = 0
        self._source_state = None
        self._source_partitions = {}
        self.source_consumer = None
        self.seal_marker = None
        self.last_fetch_wait_ms = 0.0
        self.audit = {p: [] for p in self.parts}
        self.outputs = [TopicPartition(self.topics[k], 0) for k in ("preview", "out")]
        self.inputs = [TopicPartition(self.topics["in"], p) for p in self.parts]

    async def open(self, stack: AsyncExitStack, *, split=False, shared=None, wait_topics=False):
        if shared is None:
            self.admin = AIOKafkaAdminClient(bootstrap_servers=BROKER)
            self.producer = AIOKafkaProducer(bootstrap_servers=BROKER, acks="all", enable_idempotence=True)
            for client, stop in ((self.admin, self.admin.close), (self.producer, self.producer.stop)):
                stack.push_async_callback(stop)
                await client.start()
        else:
            self.admin, self.producer = shared.admin, shared.producer
            self._input_group = shared.input_group
        days = (datetime.now(timezone.utc).date() - date.fromisoformat(self.day)).days
        configs = {"retention.ms": str((max(0, days) + 7) * 86400000)}
        created = await self.admin.create_topics([
            NewTopic(t, len(self.parts) if k == "in" else 1, 1, topic_configs=configs)
            for k, t in self.topics.items()])
        if any(error[1] for error in created.topic_errors):
            raise RuntimeError("dedicated topic creation failed")

        if wait_topics or shared is not None:
            from .p4_first_checkpoint import healthy_topics
            topics = {topic: len(self.parts) if kind == "in" else 1 for kind, topic in self.topics.items()}
            async with asyncio.timeout(15):
                while not healthy_topics(await self.admin.describe_topics(list(topics)), topics):
                    await asyncio.sleep(.05)

        async def reader(partitions):
            consumer = AIOKafkaConsumer(bootstrap_servers=BROKER, group_id=None, enable_auto_commit=False,
                                        isolation_level="read_committed", auto_offset_reset="earliest",
                                        fetch_max_wait_ms=10)
            stack.push_async_callback(consumer.stop)
            await consumer.start()
            consumer.assign(partitions)
            await consumer.seek_to_beginning()
            return consumer

        # Assign and seek once per run, never when re-entering a Savepoint phase.
        self.consumer = await reader(self.outputs if split else self.inputs + self.outputs)
        if split:
            self.source_consumer = await reader(self.inputs)

    @property
    def input_group(self):
        return getattr(self, "_input_group", "marketlens-flink-partitioned-" + self.run)

    async def wait_seed_commit(self, stage):
        """Admit a fresh run only once a normal Flink checkpoint covers all seeds."""
        target = dict.fromkeys(self.parts, 1)
        if not target or self.targets != target or self.read != target or self.positions:
            raise ValueError("expected verified seeds only")
        start = clock()
        attempts = 0
        async with asyncio.timeout(35):
            while True:
                attempts += 1
                try:
                    offsets = await self.admin.list_consumer_group_offsets(self.input_group)
                except GroupCoordinatorNotAvailableError:
                    offsets = {}
                current = {tp.partition: offsets[tp].offset for tp in self.inputs if tp in offsets}
                if self.targets != target or self.positions or any(v > 1 for v in current.values()):
                    raise ValueError("input advanced before admission")
                if current == target:
                    break
                await asyncio.sleep(0.25)
        ready = clock()
        stage.update(seed_ready_ms=(ready - start) * 1000, seed_ready_at=ready, seed_barrier_ns=time_ns(),
                     seed_ready_offsets=current, seed_ready_polls=attempts)

    async def group_lag(self):
        """Committed group lag, not an estimate of the source operator queue."""
        offsets = await self.admin.list_consumer_group_offsets(self.input_group)
        reader = self.source_consumer if self.source_consumer is not None else self.consumer
        ends = await reader.end_offsets(self.inputs)
        return [ends[tp] - offsets[tp].offset if tp in offsets and offsets[tp].offset >= 0 else None
                for tp in self.inputs]

    async def barrier(self, stage, *, manager=None):
        async def offsets(group):
            for attempt in range(6):
                started = clock()
                try:
                    current = await self.admin.list_consumer_group_offsets(group)
                    stage.setdefault("offset_polls", []).append(dict(
                        at=started, rpc_ms=(clock() - started) * 1000,
                        remaining=[self.targets[tp.partition] - current[tp].offset if tp in current else None
                                   for tp in self.inputs]))
                    return current
                except GroupCoordinatorNotAvailableError:
                    stage["coordinator_retries"] = attempt + 1
                    if attempt == 5:
                        raise
                    await asyncio.sleep(0.1 * 2**attempt)

        admin = SimpleNamespace(list_consumer_group_offsets=offsets)
        await finish_job(manager or self.manager, self.job, admin, "partitioned-" + self.run,
                         self.topics["in"], self.targets.copy(), stage)
        stage["offset_barrier_ns"] = time_ns()
        if stage["input_committed"] != self.targets:
            raise ValueError("unexpected committed partition vector")
        state = await asyncio.to_thread(self.manager._request_sync, f"/jobs/{self.job}/checkpoints")
        stage["checkpoints"] = state["counts"]
        if state["counts"]["failed"]:
            raise RuntimeError("failed checkpoint")
        return state

    async def _confirm_seal(self, stage):
        """A verified seven-way fast seal arms the existing final barrier exactly once."""
        from .p4_seal_checkpoint import record_checkpoint
        expected, self.seal_marker = self.seal_marker, None
        if self.read != self.targets or stage["job"] != self.job:
            raise ValueError("unverified source at seal checkpoint")

        async def receive():
            record = await self.consumer.getone(self.outputs[1])
            stage["seal_at"]["transaction_marker"] = clock()
            stage["seal_checkpoint"].update(marker_ns=time_ns(), marker_offset=record.offset)
            if (record.topic != self.outputs[1].topic or record.partition != 0
                    or record.offset < len(self.positions) or record.value != expected):
                raise ValueError("unconfirmed seal")

        # Observe actual read_committed arrival, even if the broker publishes it
        # before the next REST status poll or a regular checkpoint wins the race.
        receiver = asyncio.create_task(receive())
        try:
            state, cancelled = await _settle_job_call(self.barrier(stage, manager=_SealJob(self.manager, stage)))
            if cancelled is not None:
                raise cancelled
            if not receiver.done():
                async with asyncio.timeout(30):
                    await receiver
                state = await asyncio.to_thread(self.manager._request_sync, f"/jobs/{self.job}/checkpoints")
                stage["checkpoints"] = state["counts"]
            await receiver
            stage["seal_checkpoint"]["barrier_checked_ns"] = time_ns()
            record_checkpoint(stage, state)
        finally:
            receiver.cancel()
            await asyncio.gather(receiver, return_exceptions=True)

    @asynccontextmanager
    async def phase(self, stage, savepoint=None):
        begin = clock()
        stage["phase_start"] = begin
        self.job, cancelled = await _settle_job_call(
            self.manager.start(SESSION, self.run, {"topic": self.topics["in"]}, savepoint))
        stage.update(job=self.job, ready_ms=(clock() - begin) * 1000)
        deployment = stage.get("first_checkpoint_deployment")
        if deployment is not None:
            deployment["submitted_ms"] = time_ns() // 1_000_000
        try:
            if cancelled is not None:
                raise cancelled  # We now own the job ID and can stop it in finally.
            details = await asyncio.to_thread(self.manager._request_sync, f"/jobs/{self.job}")
            stage["vertices"] = {v["name"]: v["parallelism"] for v in details["vertices"]}
            if 2 not in stage["vertices"].values():
                raise RuntimeError("parallel source not running")
            yield
            if self.seal_marker is None:
                await self.barrier(stage)
            else:
                await self._confirm_seal(stage)
            if savepoint and not stage["checkpoints"].get("restored", 0):
                raise RuntimeError("Flink did not report restoring the supplied Savepoint")
        finally:
            begin = clock()
            if deployment is not None and deployment.get("first", {}).get("status") != "COMPLETED":
                _, interrupted = await _settle_job_call(
                    asyncio.to_thread(self.manager._cancel_sync, self.job))
                saved = None
            else:
                saved, interrupted = await _settle_job_call(self.manager.stop(self.job))
            stage.update(savepoint=saved, stop_ms=(clock() - begin) * 1000)
            if interrupted is not None:
                raise interrupted
        if not stage["savepoint"]:
            raise RuntimeError("missing Savepoint")
        if self.source_consumer is None:
            stage["tails"] = await check_drained(self.consumer, self.inputs + self.outputs)
        else:
            inputs = await check_drained(self.source_consumer, self.inputs)
            outputs = await check_drained(self.consumer, self.outputs)
            stage["tails"] = inputs | outputs

    async def send(self, message, p, *, unique=False):
        if getattr(self, "_batch_state", None) is not None:
            raise RuntimeError(f"Kafka batch {self._batch_state}")
        raw = _encode(message)
        key = message["code"].encode() if "code" in message else None
        meta = await self.producer.send_and_wait(self.topics["in"], raw, key=key, partition=p)
        if (meta.partition, meta.offset) != (p, self.targets[p]):
            raise ValueError("unexpected source offset")
        self.targets[p] += 1
        self.audit[p].append((key, raw))
        if unique:
            self.positions[message["seq"]] = (p, meta.offset)
            self.counts[p] += 1
            self.tails[p] = meta.offset
            self.hashes[p].update(raw)

    async def offer(self, quote):
        p = partition_for(quote["code"], len(self.parts))
        await self.send(quote, p, unique=True)

    async def read_through(self, p, offset):
        if self._source_state is not None:
            raise RuntimeError(f"Kafka input audit {self._source_state}")
        while self.read[p] <= offset:
            key, raw = self.audit[p][self.read[p]]
            record = await self.next_record(self.inputs[p])
            if (record.offset, record.key, record.value) != (self.read[p], key, raw):
                raise ValueError("Kafka input audit failed")
            self.read[p] += 1

    async def _read_partition(self, part, size):
        """Read only this partition's ACKed prefix, leaving later records to their owners."""
        records = []
        if getattr(self, "queues", None) is not None:
            # The drain pump owns getmany, including PREVIEW and transactional outputs.
            queue = self.queues[part]
            while len(records) < size:
                if queue.empty():
                    begin = clock()
                    records.append(await queue.get())
                    self.last_fetch_wait_ms += (clock() - begin) * 1000
                ready = min(queue.qsize(), size - len(records))
                for _ in range(ready):
                    records.append(queue.get_nowait())
        else:
            while len(records) < size:
                remaining = size - len(records)
                reader = self.source_consumer if self.source_consumer is not None else self.consumer
                chunk = await reader.getmany(part, timeout_ms=100, max_records=remaining)
                if not chunk:
                    continue
                if len(chunk) != 1 or part not in chunk or not 1 <= len(chunk[part]) <= remaining:
                    raise ValueError("unexpected Kafka partition batch")
                records.extend(chunk[part])
        return records

    async def read_batch(self, start: int, stop: int, planned: list[dict]) -> list[tuple[int, int, bytes]]:
        """Verify the zero-based ACK range [start, stop) and return original bytes in logical order.

        No source cursor advances until every record checks out. The consumer itself may
        have advanced on failure, so this client cannot resume or fall back to single reads.
        """
        if self._source_state is not None:
            raise RuntimeError(f"Kafka input audit {self._source_state}")
        self._source_state = "in progress"
        self.last_fetch_wait_ms = 0.0
        try:
            if (type(start) is not int or type(stop) is not int or start != self._source_cursor
                    or not 1 <= stop - start <= 32 or stop > len(self.positions)
                    or not isinstance(planned, list) or len(planned) != stop - start
                    or getattr(self, "_batch_state", None) == "failed"):
                raise ValueError("invalid Kafka ACK range")
            groups = {}
            for i in range(start, stop):
                p, offset = self.positions[i + 1]
                quote = planned[i - start]
                if (type(p) is not int or p not in self.read or type(offset) is not int
                        or not isinstance(quote, dict) or quote.get("kind") != "quote" or quote.get("run_id") != self.run
                        or quote.get("day") != self.day or type(quote.get("seq")) is not int
                        or quote["seq"] != i + 1 or not isinstance(quote.get("code"), str)
                        or not quote["code"]):
                    raise ValueError("invalid Kafka input position")
                code = quote["code"]
                expected = self._source_partitions.get(code)
                if expected is None:
                    expected = partition_for(code, len(self.parts))
                    if len(self._source_partitions) < 256:
                        self._source_partitions[code] = expected
                if p != expected:
                    raise ValueError("unexpected asset partition")
                indices = groups.setdefault(p, [])
                # Offset zero is the seed. Recovery duplicates are separately audited
                # by verify_source before restoring the next set of unique quotes.
                if offset != max(1, self.read[p]) + len(indices) or offset >= self.targets[p]:
                    raise ValueError("noncontiguous Kafka input position")
                indices.append(i - start)

            ordered = [None] * (stop - start)
            async with asyncio.timeout(30):
                for p, indices in groups.items():
                    first = self.read[p]
                    part = self.inputs[p]
                    records = await self._read_partition(part, len(indices) + (first == 0))
                    for offset, record in enumerate(records, first):
                        key, raw = self.audit[p][offset]
                        if (record.topic != part.topic or type(record.partition) is not int
                                or record.partition != p or type(record.offset) is not int
                                or record.offset != offset or record.key != key or record.value != raw):
                            raise ValueError("Kafka input audit failed")
                        if offset:
                            index = indices[offset - max(first, 1)]
                            quote = planned[index]
                            if key != quote["code"].encode() or raw != _encode(quote):
                                raise ValueError("Kafka input differs from quote plan")
                            ordered[index] = (p, offset, record.value)
            if getattr(self, "_batch_state", None) == "failed":
                raise RuntimeError("Kafka batch failed")
            for p, indices in groups.items():
                self.read[p] = max(1, self.read[p]) + len(indices)
            self._source_cursor = stop
        except BaseException:
            self._source_state = "failed"
            raise
        self._source_state = None
        return ordered

    async def next_record(self, part):
        if getattr(self, "queues", None) is None:
            if self.source_consumer is not None and part in self.inputs:
                return await self.source_consumer.getone(part)
            return await self.consumer.getone(part)
        return await self.queues[part].get()

    @asynccontextmanager
    async def fetching(self, mode):
        if mode == "ordered":
            yield
            return
        # Drain the broker's ready partitions together. A pending record for a different
        # partition can otherwise hold the same broker's prefetch backoff for 100 ms.
        self.queues = {part: asyncio.Queue(160) for part in self.inputs + self.outputs}

        async def pump(reader, assigned):
            while True:
                batches = await reader.getmany(timeout_ms=100, max_records=128)
                # getmany already advanced the consumer position. If shutdown
                # interrupts a full queue, the undispatched suffix is a failure.
                try:
                    for part, messages in batches.items():
                        if part not in assigned:
                            raise ValueError("unexpected prefetched partition")
                        for message in messages:
                            await self.queues[part].put(message)
                except asyncio.CancelledError as exc:
                    raise ValueError("unread prefetched batch") from exc

        async with asyncio.TaskGroup() as tasks:
            if self.source_consumer is None:
                readers = [tasks.create_task(pump(self.consumer, self.queues))]
            else:
                readers = [tasks.create_task(pump(self.source_consumer, self.inputs)),
                           tasks.create_task(pump(self.consumer, self.outputs))]
            try:
                yield
            finally:
                for task in readers:
                    task.cancel()
        if any(not q.empty() for q in self.queues.values()):
            raise ValueError("unread prefetched record")
        self.queues = None

    async def verify_source(self):
        if self._source_cursor and self._source_cursor != len(self.positions):
            self._source_state = "failed"
            raise ValueError("incomplete Kafka batch audit")
        await asyncio.gather(*(self.read_through(p, self.targets[p] - 1) for p in self.parts))
        if self.read != self.targets:
            raise ValueError("input tail not reached")

    async def initialize(self, seed):
        self.read = dict.fromkeys(self.parts, 0)
        await asyncio.gather(*(self.send(seed, p) for p in self.parts))

    async def prime(self, stage):
        """Validate the existing per-partition seed before the shared send barrier."""
        begin = clock()
        if (not self.parts or self.positions or self.targets != dict.fromkeys(self.parts, 1)
                or self.read != dict.fromkeys(self.parts, 0)
                or any(len(self.audit[p]) != 1 for p in self.parts)):
            raise ValueError("priming requires fresh, seeded partitions")
        key, raw = self.audit[self.parts[0]][0]
        seed = json.loads(raw)
        if (key is not None or seed.get("kind") != "seed" or seed.get("seq") != 0
                or seed.get("run_id") != self.run or seed.get("day") != self.day
                or seed.get("partitions") != self.parts
                or any(self.audit[p][0] != (None, raw) for p in self.parts)):
            raise ValueError("invalid partition seed")
        # No business producers are active yet. Limit the read to offset zero
        # even if a caller accidentally advances the live target vector.
        async with asyncio.timeout(30):
            for p in self.parts:
                await self.read_through(p, 0)
        end = clock()
        if self.read != self.targets or self.positions:
            raise ValueError("input advanced during seed verification")
        stage.update(seed_prime_ms=(end - begin) * 1000, seed_prime_at=end, seed_prime_offsets=self.read.copy())

    async def seal(self, stage, fault):
        async def close(p):
            message = dict(schema_version=1, kind="seal", run_id=self.run, day=self.day, partition=p,
                           count=self.counts[p], last_offset=self.tails[p], digest=self.hashes[p].hexdigest())
            await self.send(message, p)
        remaining = self.parts.copy()
        if fault:
            p = partition_for(fault["code"], len(self.parts))
            remaining.remove(p)
            await close(p)
            await self.send(dict(fault, seq=len(self.positions) + 1, revision=fault["revision"] + 1), p)
            stage["post_seal_barrier"] = {}
            await self.barrier(stage["post_seal_barrier"])
        if "seal_checkpoint" in stage:
            stage["seal_checkpoint"]["seal_send_started_ns"] = time_ns()
        await asyncio.gather(*(close(p) for p in remaining))
        stage["partition_quotes"] = self.counts.copy()

    def marker(self, raw, latest, recovery):
        item = json.loads(raw)
        verify_features(item.pop("features"), latest)
        expected = dict(schema_version=1, run_id=self.run, day=self.day, kind="final", complete=True,
                        partition_count=len(self.parts), accepted_quotes=len(self.positions),
                        duplicates=int(recovery), late=int(recovery))
        if _encode(item) != _encode(expected):
            raise ValueError("incomplete or inconsistent partition proof")
        return item
