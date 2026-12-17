"""One close per Kafka message. Isolated point-return probe, not a daily window benchmark."""
from __future__ import annotations

import argparse
from array import array
import asyncio
from concurrent.futures import ProcessPoolExecutor
from contextlib import AsyncExitStack
from datetime import date, datetime, timezone
from hashlib import sha256
import json
import math
import multiprocessing
import os
from pathlib import Path
from time import monotonic
from uuid import uuid4

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from aiokafka.partitioner import murmur2

from app.services.flink import FlinkJobManager
from .realtime_features import BROKER, check_drained, competition_days, distribution, finish_job

TICK = "market.benchmark.tick.v1"
END = "market.benchmark.cycle-end.v1"


class TickJob(FlinkJobManager):
    def _program_args(self, session_id, run_id, kafka):
        return super()._program_args(session_id, run_id, kafka) + [
            "--benchmarkTickParallelism", str(self.settings["parallelism"])
        ]


def point(run, cycle, index, code, stamp, value, kind=TICK):
    return dict(schema_version=1, event_type=kind, event_id=f"{run}:{cycle}:{code}:{index}",
                run_id=run, cycle=cycle, code=code, event_date=stamp, value=value)


def partition_for(code, partitions):
    # Match the Kafka Java producer's keyed output partition.
    return (murmur2(code.encode()) & 0x7fffffff) % partitions


def template(batches, partitions=1, worker=0, workers=1):
    rows, prior, first, previous_index = [], {}, {}, {}
    for batch in batches:
        for item in batch.observations:
            code = item.code
            if partition_for(code, partitions) % workers != worker:
                continue
            prev = prior.get(code)
            ret = math.log(item.value / prev) if prev and prev > 0 and item.value > 0 else None
            first.setdefault(code, len(rows))
            rows.append((code, item.event_date.isoformat(), item.value, ret, previous_index.get(code)))
            prior[code], previous_index[code] = item.value, len(rows) - 1
    # Negative indices link each asset's first tick to its last in the preceding cycle.
    for code, index in first.items():
        rows[index] = (*rows[index][:-1], previous_index[code] - len(rows))
    return rows, {code: partition_for(code, partitions) for code in first}


def verify_point(event, run, rows, sent_count, last):
    cycle = event["cycle"]
    index = int(event["event_id"].rsplit(":", 1)[1])
    serial = cycle * len(rows) + index
    if cycle < 0 or not 0 <= index < len(rows) or serial >= sent_count:
        raise ValueError("unsent observation")
    code, stamp, price, expected, previous_index = rows[index]
    predecessor = cycle * len(rows) + previous_index
    if last.get(code) != (predecessor if predecessor >= 0 else None):
        raise ValueError("duplicate or reordered observation")
    actual = event.pop("log_return")
    count = event.pop("sample_count")
    if event != point(run, cycle, index, code, stamp, price):
        raise ValueError("point identity or price mismatch")
    if count != int(expected is not None) or (expected is None) != (actual is None):
        raise ValueError("invalid return eligibility")
    if expected is not None and not math.isclose(actual, expected, abs_tol=1e-12, rel_tol=0):
        raise ValueError("incorrect point return")
    last[code] = serial
    return serial


async def stream(args, report, log, producer, consumer, source, rows, codes):
    run = report["run"]
    sent, latency = array("d"), array("d")
    targets, last = {}, {}
    done = asyncio.Event()
    pending = []
    start = monotonic()
    report.update(start_s=start, verified=0, cycles=0, controls=0, max_backlog=0)
    last_seen = start
    counters = [0] * args.partitions

    def sample():
        elapsed = monotonic() - start
        backlog = len(sent) - len(latency)
        report["max_backlog"] = max(report["max_backlog"], backlog)
        log.write(json.dumps(dict(seconds=elapsed, submitted=len(sent), verified=len(latency),
                                  backlog=backlog, targets=targets)) + "\n")

    async def flush():
        for meta in await asyncio.gather(*pending):
            targets[meta.partition] = meta.offset + 1
        pending.clear()
        await asyncio.sleep(0)

    async def submit(event, partition):
        payload = json.dumps(event, separators=(",", ":"), allow_nan=False).encode()
        if event["event_type"] == TICK:
            sent.append(monotonic())
        pending.append(await producer.send(source, payload, key=event["code"].encode(), partition=partition))
        if len(pending) >= 1024:
            await flush()

    async def produce():
        while not report["cycles"] or monotonic() - start < args.seconds:
            cycle = report["cycles"]
            for index, (code, stamp, price, _, _) in enumerate(rows):
                await submit(point(run, cycle, index, code, stamp, price), codes[code])
            for slot, (code, partition) in enumerate(codes.items()):
                await submit(point(run, cycle, len(rows) + slot, code, rows[-1][1], 0.0, END),
                             partition)
            await flush()
            report["cycles"] += 1
            report["controls"] += len(codes)
            sample()
        if set(targets) != set(codes.values()):
            raise RuntimeError("input partition missing acknowledgements")
        report.update(sent=len(sent), send_s=monotonic() - start)
        done.set()

    async def consume():
        nonlocal last_seen
        while not done.is_set() or len(latency) < len(sent):
            records = await consumer.getmany(timeout_ms=250, max_records=2048)
            observed = monotonic()
            for part, messages in records.items():
                for msg in messages:
                    event = json.loads(msg.value)
                    if codes.get(event["code"]) != part.partition:
                        raise ValueError("unexpected output partition")
                    serial = verify_point(event, run, rows, len(sent), last)
                    latency.append((observed - sent[serial]) * 1000)
                    counters[part.partition] += 1
                    last_seen = observed
            report["verified"] = len(latency)

    async with asyncio.TaskGroup() as tasks:
        tasks.create_task(consume())
        tasks.create_task(produce())
    sample()
    if len(latency) != len(sent) or sum(targets.values()) != len(sent) + report["controls"]:
        raise RuntimeError("incomplete accounting")
    elapsed = max(last_seen - start, report["send_s"])
    report.update(elapsed_s=elapsed, committed_per_s=len(sent) / elapsed,
                  submitted_per_s=len(sent) / report["send_s"], committed_ms=distribution(latency),
                  output_counts=counters, drain_s=elapsed - report["send_s"])
    report["targets"] = targets
    return latency


def output_reader():
    return AIOKafkaConsumer(bootstrap_servers=BROKER, isolation_level="read_committed",
                            auto_offset_reset="earliest", enable_auto_commit=False, group_id=None)


async def drive(args, root, run, worker, source, output, rows, codes):
    parts = [TopicPartition(output, p) for p in range(worker, args.partitions, args.workers)]
    result = dict(run=run, worker=worker, assets=len(codes), observations_per_cycle=len(rows))
    async with asyncio.timeout(args.seconds + 120), AsyncExitStack() as stack:
        producer = AIOKafkaProducer(bootstrap_servers=BROKER, acks="all", enable_idempotence=True,
                                    max_batch_size=65536)
        consumer = output_reader()
        for client in (producer, consumer):
            stack.push_async_callback(client.stop)
            await client.start()
        consumer.assign(parts)
        await consumer.seek_to_beginning(*parts)
        with (root / f"cycles-{worker}.jsonl").open("x", buffering=1) as log:
            latency = await stream(args, result, log, producer, consumer, source, rows, codes)
        result["positions"] = {p.partition: await consumer.position(p) for p in parts}
        return result, latency


def drive_process(*params):
    return asyncio.run(drive(*params))


def combine(results, partitions):
    drivers, latencies = zip(*results)
    targets, positions = {}, {}
    for driver in drivers:
        owned = set(driver["targets"])
        if owned.intersection(targets) or owned != set(driver["positions"]):
            raise ValueError("overlapping or mismatched partitions")
        targets.update(driver["targets"])
        positions.update(driver["positions"])
    if set(targets) != set(range(partitions)):
        raise ValueError("missing partition")
    start = min(d["start_s"] for d in drivers)
    ends = [d["start_s"] + d["send_s"] for d in drivers]
    overlap = min(ends) - max(d["start_s"] for d in drivers)
    send = max(ends) - start
    elapsed = max(d["start_s"] + d["elapsed_s"] for d in drivers) - start
    count = sum(d["verified"] for d in drivers)
    samples = array("d")
    for values in latencies:
        samples.extend(values)
    if count != len(samples) or count != sum(d["sent"] for d in drivers):
        raise ValueError("incomplete verification")
    return dict(drivers=drivers, sent=count, verified=count, controls=sum(d["controls"] for d in drivers),
                send_s=send, overlap_s=max(0, overlap), elapsed_s=elapsed, drain_s=elapsed - send,
                submitted_per_s=count / send, committed_per_s=count / elapsed,
                committed_ms=distribution(samples)), targets, positions


async def measure(args, report, root):
    run = report["run"]
    batches = competition_days(Path("/data/competition"), date.fromisoformat(args.real_start), args.days)
    rows, codes = template(batches, args.partitions)
    if set(codes.values()) != set(range(args.partitions)):
        raise ValueError("need at least one mapped asset per input partition")
    report.update(assets=len(codes), observations_per_cycle=len(rows), first_day=str(batches[0].event_date),
                  last_day=str(batches[-1].event_date), input_sha256=sha256(repr(batches).encode()).hexdigest())
    source, output = (f"marketlens.rt.{run}.ticks-{suffix}" for suffix in ("in", "out"))
    manager = TickJob(dict(rest_url="http://jobmanager:8081", checkpoint_interval_ms=5000,
                           checkpoint_dir="file:///opt/flink/checkpoints", output_topic=output,
                           late_topic="unused", parallelism=args.parallelism))
    partitions = [TopicPartition(output, n) for n in range(args.partitions)]
    async with AsyncExitStack() as stack:
        admin = AIOKafkaAdminClient(bootstrap_servers=BROKER)
        stack.push_async_callback(admin.close)
        await admin.start()
        result = await admin.create_topics([NewTopic(t, args.partitions, 1) for t in (source, output)])
        if any(row[1] for row in result.topic_errors):
            raise RuntimeError("benchmark topic creation failed")
        begin = monotonic()
        job = await manager.start("rt-ticks-v1", run, {"topic": source, "bootstrap_servers": BROKER})
        try:
            report.update(job=job, ready_ms=(monotonic() - begin) * 1000)
            details = await asyncio.to_thread(manager._request_sync, f"/jobs/{job}")
            report["vertex_parallelism"] = [vertex["parallelism"] for vertex in details["vertices"]]
            if not report["vertex_parallelism"] or set(report["vertex_parallelism"]) != {args.parallelism}:
                raise RuntimeError("unexpected job parallelism")
            params = [(args, root, run, i, source, output, *template(batches, args.partitions, i, args.workers))
                      for i in range(args.workers)]
            if args.workers == 1:
                results = [await drive(*params[0])]
            else:
                loop = asyncio.get_running_loop()
                with ProcessPoolExecutor(args.workers, mp_context=multiprocessing.get_context("spawn")) as pool:
                    results = await asyncio.gather(*(loop.run_in_executor(pool, drive_process, *p) for p in params))
            summary, targets, positions = combine(results, args.partitions)
            report.update(summary)
            await finish_job(manager, job, admin, run, source, targets, report)
            report["vertices"] = (await asyncio.to_thread(manager._request_sync, f"/jobs/{job}"))["vertices"]
        finally:
            stop = monotonic()
            report.update(savepoint=await manager.stop(job), stop_ms=(monotonic() - stop) * 1000)
        if not report["savepoint"]:
            raise RuntimeError("no Savepoint")
        consumer = output_reader()
        stack.push_async_callback(consumer.stop)
        await consumer.start()
        consumer.assign(partitions)
        for part in partitions:
            consumer.seek(part, positions[part.partition])
        report["output_end_offsets"] = await check_drained(consumer, partitions)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--real-start", default="2020-01-01")
    parser.add_argument("--days", type=int, default=180)
    parser.add_argument("--seconds", type=int, default=60)
    parser.add_argument("--partitions", type=int, default=1)
    parser.add_argument("--parallelism", type=int, default=1)
    parser.add_argument("--workers", type=int, choices=(1, 2), default=1)
    args = parser.parse_args()
    if args.workers > args.partitions:
        parser.error("workers must not exceed partitions")
    if not (1 <= args.parallelism <= args.partitions <= 8 and 0 <= args.seconds <= 120 and 8 <= args.days <= 1300):
        parser.error("require 1 <= parallelism <= partitions <= 8, 0..120 seconds and 8..1300 days")
    run = uuid4().hex
    root = Path(__file__).resolve().parents[1] / "data" / "realtime" / run
    root.mkdir(parents=True, exist_ok=False)
    report = dict(run=run, started=datetime.now(timezone.utc).isoformat(), complete=False, workload=vars(args),
                  image=os.getenv("RT_FLINK_IMAGE"), driver_sha256=sha256(Path(__file__).read_bytes()).hexdigest())
    print(root, flush=True)
    try:
        asyncio.run(measure(args, report, root))
        report["complete"] = True
    except BaseException as exc:
        report["error"] = str(exc)
        raise
    finally:
        with (root / "report.json").open("x") as file:
            json.dump(report, file, indent=2, allow_nan=False)
        print(json.dumps({k: v for k, v in report.items() if k != "vertices"}))


if __name__ == "__main__":
    main()
