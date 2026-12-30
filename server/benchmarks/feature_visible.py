"""Isolated Kafka -> Flink incremental features -> readable Redis benchmark.

The endpoint is FEATURE_VISIBLE. Model inference, alerts and durable business delivery are
explicitly excluded. Notifications are accepted only after the sink pipelines SET before
PUBLISH; every payload is subsequently read back by its content-addressed Redis key.
"""
from __future__ import annotations

import argparse
from array import array
import asyncio
from bisect import bisect_left
from concurrent.futures import ProcessPoolExecutor
from contextlib import AsyncExitStack
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from hashlib import sha256
import json
import math
import multiprocessing
import os
from pathlib import Path
from time import monotonic, process_time
from uuid import uuid4

from aiokafka import AIOKafkaProducer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from aiokafka.errors import GroupCoordinatorNotAvailableError
import redis.asyncio as redis_async

from app.services.flink import FlinkJobManager
from app.services.feature_visible_profiles import PROFILES, resolve_workload
from .realtime_features import BROKER, distribution
from .preview_stream import _encode

ENTRY = "com.marketlens.flink.FeatureVisibleJob"
SESSION = "rt-feature-visible-v1"
DAY = date(2020, 4, 20)
FEATURES = {"market_return", "volatility", "momentum", "trend", "correlation", "sample_count"}
_WORKER_BARRIER = None
_WORKER_START = None


class FeatureJob(FlinkJobManager):
    def _program_args(self, session_id, run_id, kafka):
        args = dict(sessionId=session_id, runId=run_id, bootstrapServers=BROKER,
                    checkpointDir=self.settings["checkpoint_dir"], checkpointInterval=5000,
                    groupId=f"marketlens-flink-{run_id}", inputTopic=kafka["topic"],
                    redisHost=self.settings["redis_host"], redisPort=self.settings["redis_port"],
                    redisBatch=self.settings["redis_batch"])
        return [part for key, value in args.items() for part in (f"--{key}", str(value))]

    def _request_sync(self, path, payload=None, method=None):
        if path.startswith("/jars/") and path.endswith("/run"):
            payload = {**payload, "entryClass": ENTRY}
        return super()._request_sync(path, payload, method)


def redis_prefix(run: str) -> str:
    return f"marketlens:feature-visible:{run}"


def redis_channel(run: str) -> str:
    return redis_prefix(run) + ":events"


def redis_key(run: str, payload: bytes) -> str:
    return redis_prefix(run) + ":" + sha256(payload).hexdigest()


def quote(run: str, seq: int, assets: int) -> dict:
    index = (seq - 1) % assets
    value = 50.0 + index + ((seq * 17) % 1000) / 10000
    if seq % 1009 == 0:
        value = -13.1
    return dict(schema_version=1, run_id=run, day=DAY.isoformat(), seq=seq, kind="quote",
                code=f"ASSET{index:03d}", revision=(seq - 1) // assets + 1, value=value)


def encode_quote(run: str, seq: int, assets: int) -> bytes:
    index, revision = (seq - 1) % assets, (seq - 1) // assets + 1
    value = 50.0 + index + ((seq * 17) % 1000) / 10000
    if seq % 1009 == 0:
        value = -13.1
    # Canonical compact JSON matching _encode(quote(...)); avoids per-record dict sorting.
    return (
        '{"code":"ASSET%03d","day":"%s","kind":"quote","revision":%d,"run_id":"%s",'
        '"schema_version":1,"seq":%d,"value":%s}'
        % (index, DAY.isoformat(), revision, run, seq, repr(value))
    ).encode()


def seed(run: str, assets: int) -> dict:
    codes = [f"ASSET{i:03d}" for i in range(assets)]
    history = []
    for offset in range(60, 0, -1):
        prices = {code: 40.0 + i + ((60 - offset) * (i + 3)) % 17 / 10
                  for i, code in enumerate(codes)}
        history.append(dict(date=(DAY - timedelta(days=offset)).isoformat(), prices=prices))
    return dict(schema_version=1, run_id=run, day=DAY.isoformat(), seq=0,
                kind="seed", codes=codes, history=history)


def validate_payload(lane: "Lane", seq: int, raw: bytes, item: dict | None = None) -> None:
    if not 1 <= seq <= lane.count or lane.received_at[seq] != 0 or seq != lane.received_count + 1:
        raise ValueError("duplicate, unsent or reordered feature notification")
    item = json.loads(raw) if item is None else item
    expected = quote(lane.run, seq, lane.assets)
    expected.pop("kind")
    if (not isinstance(item, dict) or set(item) != set(expected) | {"features", "compute_ns"}
            or any(item.get(key) != value for key, value in expected.items())
            or type(item["compute_ns"]) is not int or item["compute_ns"] < 0):
        raise ValueError("feature identity or source payload mismatch")
    features = item["features"]
    if not isinstance(features, dict) or set(features) != FEATURES or type(features["sample_count"]) is not int:
        raise ValueError("invalid feature schema")
    for name, value in features.items():
        if name != "sample_count" and value is not None and (
                type(value) not in (int, float) or not math.isfinite(value)):
            raise ValueError(f"non-finite feature {name}")
    lane.keys[seq] = redis_key(lane.run, raw)
    lane.compute_ns[seq] = item["compute_ns"]


@dataclass
class Lane:
    index: int
    assets: int
    count: int
    run: str = field(default_factory=lambda: uuid4().hex)
    job: str | None = None
    manager: FeatureJob | None = None
    sent_at: list[float] = field(init=False)
    ack_at: list[float] = field(init=False)
    received_at: list[float] = field(init=False)
    compute_ns: list[int] = field(init=False)
    keys: list[str | None] = field(init=False)
    received_count: int = 0
    schedule_lag_ms: array = field(default_factory=lambda: array("d"))
    savepoint: str | None = None

    def __post_init__(self):
        self.sent_at = [0.0] * (self.count + 1)
        self.ack_at = [0.0] * (self.count + 1)
        self.received_at = [0.0] * (self.count + 1)
        self.compute_ns = [0] * (self.count + 1)
        self.keys = [None] * (self.count + 1)

    @property
    def topic(self) -> str:
        return f"marketlens.rt.{self.run}.feature-in"


async def produce_lane(lane: Lane, producer: AIOKafkaProducer, start: float, rate: int) -> None:
    pending = []
    for seq in range(1, lane.count + 1):
        planned = start + ((seq - 1) // 16) * 16 / rate
        if (seq - 1) % 16 == 0:
            await asyncio.sleep(max(0.0, planned - monotonic()))
        sent = monotonic()
        lane.sent_at[seq] = sent
        lane.schedule_lag_ms.append((sent - planned) * 1000)
        future = await producer.send(lane.topic, encode_quote(lane.run, seq, lane.assets), partition=0)
        future.add_done_callback(lambda _result, index=seq: lane.ack_at.__setitem__(index, monotonic()))
        pending.append((seq, future))
        if len(pending) >= 512 or seq == lane.count:
            for (index, _), meta in zip(pending, await asyncio.gather(*(f for _, f in pending)), strict=True):
                if meta.partition != 0 or meta.offset != index:
                    raise ValueError("unexpected Kafka source position")
            pending.clear()


async def receive(lanes: list[Lane], pubsub) -> None:
    expected = sum(lane.count for lane in lanes)
    by_run = {lane.run: lane for lane in lanes}
    async for message in pubsub.listen():
        if message.get("type") != "message":
            continue
        observed = monotonic()
        raw = message["data"]
        if not isinstance(raw, bytes):
            raise ValueError("Redis notification must be binary")
        try:
            item = json.loads(raw)
            seq, run = item["seq"], item["run_id"]
        except (ValueError, KeyError, TypeError) as error:
            raise ValueError("invalid Redis feature notification") from error
        lane = by_run.get(run)
        if lane is None:
            raise ValueError("unexpected benchmark run")
        validate_payload(lane, seq, raw, item)
        lane.received_at[seq] = observed
        lane.received_count += 1
        if sum(item.received_count for item in lanes) == expected:
            return


async def readback(client, lanes: list[Lane]) -> dict:
    started = monotonic()
    checked = 0
    for lane in lanes:
        for begin in range(1, lane.count + 1, 1000):
            keys = lane.keys[begin:min(begin + 1000, lane.count + 1)]
            if any(key is None for key in keys):
                raise ValueError("missing content key")
            values = await client.mget(keys)
            if len(values) != len(keys):
                raise ValueError("Redis readback count mismatch")
            for key, value in zip(keys, values, strict=True):
                if not isinstance(value, bytes) or redis_key(lane.run, value) != key:
                    raise ValueError("Redis readback content mismatch")
                checked += 1
    return dict(records=checked, elapsed_ms=(monotonic() - started) * 1000)


def summarize(lanes: list[Lane], start: float, seconds: int) -> dict:
    total = sum(lane.count for lane in lanes)
    first_sent = min(lane.sent_at[1] for lane in lanes)
    last_sent = max(lane.sent_at[-1] for lane in lanes)
    last_received = max(lane.received_at[-1] for lane in lanes)
    latencies, acks, compute, schedule = (array("d") for _ in range(4))
    for lane in lanes:
        latencies.extend((lane.received_at[i] - lane.sent_at[i]) * 1000 for i in range(1, lane.count + 1))
        acks.extend((lane.ack_at[i] - lane.sent_at[i]) * 1000 for i in range(1, lane.count + 1))
        compute.extend(value / 1e6 for value in lane.compute_ns[1:])
        schedule.extend(lane.schedule_lag_ms)
    buckets = []
    for second in range(seconds + 1):
        boundary = start + second
        sent = sum(bisect_left(lane.sent_at, boundary, 1) - 1 for lane in lanes)
        visible = sum(bisect_left(lane.received_at, boundary, 1) - 1 for lane in lanes)
        buckets.append(dict(second=second, sent=sent, visible=visible, backlog=sent - visible))
    result = dict(records=total, offered_per_s=total / (last_sent - first_sent),
                  feature_visible_per_s=total / (last_received - first_sent),
                  elapsed_s=last_received - first_sent, send_s=last_sent - first_sent,
                  drain_s=max(0.0, last_received - start - seconds),
                  input_to_feature_visible_ms=distribution(latencies), kafka_ack_ms=distribution(acks),
                  feature_compute_ms=distribution(compute), schedule_lag_ms=distribution(schedule),
                  max_backlog=max(row["backlog"] for row in buckets), timeline=buckets)
    if seconds >= 20:
        steady_start = start + 10
        steady_end = start + seconds

        def at(boundary):
            sent = sum(bisect_left(lane.sent_at, boundary, 1) - 1 for lane in lanes)
            visible = sum(bisect_left(lane.received_at, boundary, 1) - 1 for lane in lanes)
            return sent, visible

        steady_latencies = array("d")
        steady_sent = steady_visible = 0
        for lane in lanes:
            steady_sent += bisect_left(lane.sent_at, steady_end, 1) - bisect_left(lane.sent_at, steady_start, 1)
            steady_visible += (bisect_left(lane.received_at, steady_end, 1)
                               - bisect_left(lane.received_at, steady_start, 1))
            steady_latencies.extend((lane.received_at[i] - lane.sent_at[i]) * 1000
                                    for i in range(1, lane.count + 1) if lane.sent_at[i] >= steady_start)
        start_sent, start_visible = at(steady_start)
        end_sent, end_visible = at(steady_end)
        backlog_start, backlog_end = start_sent - start_visible, end_sent - end_visible
        result["steady"] = dict(excluded_warmup_s=10, duration_s=seconds - 10,
                                offered_per_s=steady_sent / (seconds - 10),
                                feature_visible_per_s=steady_visible / (seconds - 10),
                                input_to_feature_visible_ms=distribution(steady_latencies),
                                backlog_at_start=backlog_start,
                                backlog_at_end=backlog_end,
                                backlog_change=backlog_end - backlog_start,
                                remaining_records_after_window=total - end_visible)
        result["reference_targets"] = dict(
            throughput_over_100k=result["steady"]["feature_visible_per_s"] > 100_000,
            p95_under_100ms=result["steady"]["input_to_feature_visible_ms"]["p95"] < 100,
            backlog_not_growing=backlog_end <= backlog_start)
    return result


async def finish_feature_job(lane: Lane, admin: AIOKafkaAdminClient, stage: dict) -> None:
    started = monotonic()
    await lane.manager.ensure_running(lane.job)
    await lane.manager.final_checkpoint(lane.job)
    checkpoint = monotonic()
    stage["final_checkpoint_ms"] = (checkpoint - started) * 1000
    target = lane.count + 1
    part = TopicPartition(lane.topic, 0)
    async with asyncio.timeout(60):
        attempt = 0
        while True:
            try:
                offsets = await admin.list_consumer_group_offsets(f"marketlens-flink-{lane.run}")
            except GroupCoordinatorNotAvailableError:
                attempt += 1
                stage["coordinator_retries"] = attempt
                if attempt > 6:
                    raise
                await asyncio.sleep(0.1 * 2 ** (attempt - 1))
                continue
            committed = offsets[part].offset if offsets.get(part) is not None else -1
            if committed >= target:
                break
            await asyncio.sleep(0.25)
    stage.update(input_target=target, input_committed=committed,
                 commit_wait_ms=(monotonic() - checkpoint) * 1000)


async def cleanup_job(lane: Lane, report: dict) -> None:
    if lane.job is None or lane.savepoint is not None:
        return
    try:
        lane.savepoint = await lane.manager.stop(lane.job)
        if lane.savepoint:
            report.setdefault("cleanup_savepoints", []).append({"run": lane.run, "savepoint": True})
    except Exception as exc:
        report.setdefault("cleanup_errors", []).append(f"{type(exc).__name__}: {exc}")


def initialize_worker(barrier, start) -> None:
    global _WORKER_BARRIER, _WORKER_START
    _WORKER_BARRIER, _WORKER_START = barrier, start


async def drive_worker(index: int, assets: int, count: int, run: str, rate: int,
                       redis_host: str, redis_port: int) -> dict:
    lane = Lane(index, assets, count, run)
    cpu_started = process_time()
    producer = AIOKafkaProducer(bootstrap_servers=BROKER, acks="all", enable_idempotence=True,
                                max_batch_size=262144, linger_ms=1)
    redis = redis_async.Redis(host=redis_host, port=redis_port, decode_responses=False,
                              socket_connect_timeout=5, socket_timeout=30)
    pubsub = redis.pubsub(ignore_subscribe_messages=True)
    async with AsyncExitStack() as stack:
        stack.push_async_callback(producer.stop)
        stack.push_async_callback(pubsub.close)
        stack.push_async_callback(redis.close)
        await producer.start()
        await redis.ping()
        await pubsub.subscribe(redis_channel(run))
        meta = await producer.send_and_wait(lane.topic, _encode(seed(run, assets)), partition=0)
        if meta.partition != 0 or meta.offset != 0:
            raise ValueError("unexpected seed position")
        # Every worker has subscribed and acknowledged its seed before a common start exists.
        await asyncio.to_thread(_WORKER_BARRIER.wait)
        if index == 0:
            _WORKER_START.value = monotonic() + 0.5
        await asyncio.to_thread(_WORKER_BARRIER.wait)
        start = _WORKER_START.value
        if start <= 0:
            raise RuntimeError("missing common worker start")
        async with asyncio.TaskGroup() as tasks:
            tasks.create_task(receive([lane], pubsub))
            tasks.create_task(produce_lane(lane, producer, start, rate))
        await asyncio.sleep(0)
        if any(value <= 0 for value in lane.ack_at[1:]):
            raise RuntimeError("missing Kafka acknowledgement clock")
        result = await readback(redis, [lane])
    return dict(lane=lane, start=start, readback=result, cpu_s=process_time() - cpu_started)


def drive_worker_process(*args) -> dict:
    return asyncio.run(drive_worker(*args))


async def measure(args, report: dict) -> None:
    redis_host = os.getenv("REDIS_HOST", "redis")
    redis_port = int(os.getenv("REDIS_PORT", "6379"))
    lanes = [Lane(i, args.assets, args.seconds * args.rate_per_lane) for i in range(args.lanes)]
    report["runs"] = [lane.run for lane in lanes]
    admin = AIOKafkaAdminClient(bootstrap_servers=BROKER)
    redis = redis_async.Redis(host=redis_host, port=redis_port, decode_responses=False,
                              socket_connect_timeout=5, socket_timeout=30)
    async with AsyncExitStack() as stack:
        stack.push_async_callback(admin.close)
        stack.push_async_callback(redis.close)
        await admin.start()
        await redis.ping()
        created = await admin.create_topics([NewTopic(lane.topic, 1, 1) for lane in lanes])
        if any(row[1] for row in created.topic_errors):
            raise RuntimeError("feature benchmark topic creation failed")
        for lane in lanes:
            lane.manager = FeatureJob(dict(rest_url="http://jobmanager:8081",
                                           checkpoint_dir="file:///opt/flink/checkpoints",
                                           redis_host=redis_host, redis_port=redis_port,
                                           redis_batch=args.redis_batch))
            begin = monotonic()
            lane.job = await lane.manager.start(SESSION, lane.run, dict(topic=lane.topic))
            stack.push_async_callback(cleanup_job, lane, report)
            report.setdefault("job_ready_ms", []).append((monotonic() - begin) * 1000)
        context = multiprocessing.get_context("spawn")
        barrier = context.Barrier(args.lanes)
        shared_start = context.Value("d", 0.0)
        params = [(lane.index, lane.assets, lane.count, lane.run, args.rate_per_lane,
                   redis_host, redis_port) for lane in lanes]
        async with asyncio.timeout(args.seconds + 120):
            with ProcessPoolExecutor(args.lanes, mp_context=context, initializer=initialize_worker,
                                     initargs=(barrier, shared_start)) as pool:
                loop = asyncio.get_running_loop()
                workers = await asyncio.gather(
                    *(loop.run_in_executor(pool, drive_worker_process, *param) for param in params))
        starts = {worker["start"] for worker in workers}
        if len(starts) != 1:
            raise RuntimeError("worker start clocks differ")
        start = starts.pop()
        completed = [worker["lane"] for worker in workers]
        report["measurement_start_utc"] = (datetime.now(timezone.utc)
                                           - timedelta(seconds=monotonic() - start)).isoformat()
        report["worker_cpu_s"] = [worker["cpu_s"] for worker in workers]
        report.update(summarize(completed, start, args.seconds))
        report["readback"] = dict(records=sum(worker["readback"]["records"] for worker in workers),
                                  elapsed_ms=max(worker["readback"]["elapsed_ms"] for worker in workers),
                                  per_lane=[worker["readback"] for worker in workers])
        report["finalization"] = []
        for lane in lanes:
            stage = {}
            await finish_feature_job(lane, admin, stage)
            checkpoints = await asyncio.to_thread(lane.manager._request_sync, f"/jobs/{lane.job}/checkpoints")
            stage["checkpoints"] = checkpoints["counts"]
            if checkpoints["counts"]["failed"]:
                raise RuntimeError("checkpoint failure")
            lane.savepoint = await lane.manager.stop(lane.job)
            if not lane.savepoint:
                raise RuntimeError("missing Savepoint")
            stage["savepoint"] = True
            report["finalization"].append(stage)


def parse_workload(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--profile", choices=("custom", *PROFILES), default="custom",
        help="latency=8x5000 with Redis batch 256; throughput=8x13000 with Redis batch 256; "
             "custom uses the default 8x12500 batch 256 or explicit options. "
             "Explicit workload options override profile values.",
    )
    parser.add_argument("--lanes", type=int)
    parser.add_argument("--seconds", type=int)
    parser.add_argument("--rate-per-lane", type=int)
    parser.add_argument("--assets", type=int)
    parser.add_argument("--redis-batch", type=int)
    args = parser.parse_args(argv)
    workload = resolve_workload(args.profile, lanes=args.lanes, seconds=args.seconds,
                                rate_per_lane=args.rate_per_lane, assets=args.assets,
                                redis_batch=args.redis_batch)
    for name, value in workload.items():
        setattr(args, name, value)
    if (not 1 <= args.lanes <= 16 or not 1 <= args.seconds <= 120
            or not 1 <= args.rate_per_lane <= 100_000 or not 1 <= args.assets <= 39
            or not 1 <= args.redis_batch <= 1024
            or not 2 <= args.seconds * args.rate_per_lane <= 1_000_000):
        parser.error("require <=16 lanes, <=1M quotes/lane, 1..39 assets and Redis batch 1..1024")
    return args


def main() -> None:
    args = parse_workload()
    identifier = uuid4().hex
    cpu_started = process_time()
    root = Path(os.getenv("RESULTS_ROOT", "/results")) / identifier
    root.mkdir(parents=True, exist_ok=False)
    report = dict(complete=False, benchmark="FEATURE_VISIBLE", run=identifier,
                  workload=vars(args), checkpoint_ms=5000, image=os.getenv("RT_FLINK_IMAGE"),
                  driver_sha256=sha256(Path(__file__).read_bytes()).hexdigest(),
                  started_utc=datetime.now(timezone.utc).isoformat(),
                  excludes=["model_inference", "alerts", "durable_business_delivery"])
    print(root, flush=True)
    try:
        asyncio.run(measure(args, report))
        report["complete"] = True
    except BaseException as exc:
        report["error"] = f"{type(exc).__name__}: {exc}"
        raise
    finally:
        report["driver_cpu_s"] = process_time() - cpu_started
        with (root / "report.json").open("x", encoding="utf-8") as stream:
            json.dump(report, stream, indent=2, allow_nan=False)
        print(json.dumps({key: value for key, value in report.items() if key != "timeline"}, ensure_ascii=False),
              flush=True)


if __name__ == "__main__":
    main()
