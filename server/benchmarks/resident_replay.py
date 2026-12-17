"""Two preassigned runs with independent event time in one benchmark job."""
from __future__ import annotations

import asyncio
from contextlib import AsyncExitStack
from datetime import date, datetime, timedelta, timezone
import json
from pathlib import Path
from time import monotonic
from uuid import uuid4

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient, NewTopic

from app.services.flink import FlinkJobManager
from app.services.replay import ReplayDataCatalog
from app.services.replay_feed import advance_checked
from app.services.replay_shadow import ReplayFeatureShadow
from .realtime_features import BROKER, check_drained, verify_window
from .transaction_visibility import TransactionProbe, epoch_ms
from .transaction_delivery import DeliveryCoordinator
from market_core.domain.events import MarketDayEvent
from market_core.ingestion.assets import AssetRepository

SESSION = "rt-resident-v1"
DAYS = 16
SPLIT = 8


class ResidentManager(FlinkJobManager):
    def _program_args(self, session_id, run_id, kafka):
        args = [*super()._program_args(session_id, run_id, kafka), "--benchmarkSecondRun", self.settings["second"]]
        if self.settings.get("visibility"):
            args.extend(["--benchmarkTransactionVisibility", "true"])
        if self.settings.get("chain_windows"):
            if not self.settings.get("visibility"):
                raise ValueError("forwarding requires a transaction probe")
            args.extend(["--benchmarkChainWindows", "true"])
        return args


class Lane:
    def __init__(self, catalog, config, start):
        self.run = uuid4().hex
        self.source, self.output, self.late = [f"marketlens.resident.{self.run}.{s}" for s in ("in", "out", "late")]
        self.engine = catalog.build_engine(config["model"], config["alerts"], start)
        shadow = ReplayFeatureShadow(self.engine, start, True)
        self.shadow = shadow
        self.events = []
        self.messages = []
        self.sent_at = {}
        self.sent_ms = {}
        days = catalog.dates_between(start, start + timedelta(days=DAYS - 1))
        if len(days) != DAYS:
            raise ValueError("This watermark probe requires consecutive calendar dates")
        for day in days:
            event = MarketDayEvent.from_batch(SESSION, self.run, catalog.read(day))
            raw = event.to_dict()
            raw["payload"]["observations"].sort(key=lambda item: item["code"])
            self.events.append(raw)
            data = event.to_dict()
            shadow.attach(event, data["payload"])
            self.messages.append(json.dumps(data, ensure_ascii=False).encode())
        self.control = json.dumps(MarketDayEvent.end_of_input(SESSION, self.run, days[-1]).to_dict()).encode()
        self.report = dict(run=self.run, first=str(start), days=0, alerts=0, late=0, sent_bytes=0, input_target=0)

    async def send(self, producer, raw):
        self.report["sent_bytes"] += len(raw)
        if self.report["sent_bytes"] > 4 * 1024 * 1024:
            raise ValueError("Exceeded 4 MiB per run")
        meta = await producer.send_and_wait(self.source, raw, partition=0)
        self.report["input_target"] = meta.offset + 1

    async def burst(self, producer, start, stop):
        order = list(range(start, stop))
        if start == 0:
            order[2:4] = [3, 2]  # one day out of order, within the two-day watermark
            order.insert(5, 4)  # duplicate in an open window
        for index in order:
            self.sent_at.setdefault(index, monotonic())
            self.sent_ms.setdefault(index, epoch_ms())
            await self.send(producer, self.messages[index])
        if stop == DAYS:
            self.sent_ms[DAYS] = epoch_ms()
            await self.send(producer, self.control)

    async def receive(self, consumer, count, log, captured=None):
        async with asyncio.timeout(40):
            while self.report["days"] < count:
                if captured is not None:
                    message, received = next(captured)
                else:
                    message = await consumer.getone(TopicPartition(self.output, 0))
                    received = monotonic()
                index = self.report["days"]
                raw = json.loads(message.value)
                verify_window(raw, self.events[index])
                batch = MarketDayEvent.from_dict(raw).to_batch()
                result, check = advance_checked(self.engine, batch, self.shadow, raw.get("shadow_features"))
                if check["source"] != "flink":
                    raise ValueError(f"unexpected fallback {self.run} {index}: {check}")
                delay = (received - self.sent_at[index]) * 1000
                if not index:
                    self.report["first_ms"] = delay
                self.report["days"] += 1
                self.report["alerts"] += len(result.alerts)
                print(json.dumps(dict(run=self.run, day=result.event_time, offset=message.offset,
                                      input_to_committed_ms=delay, check=check)), file=log, flush=True)

    async def verify_late(self, consumer):
        async with asyncio.timeout(30):
            message = await consumer.getone(TopicPartition(self.late, 0))
            received = monotonic()
        # The late side output bypasses DailyDedupWindow's observation sort.
        expected = MarketDayEvent.from_dict(json.loads(self.messages[0]))
        if MarketDayEvent.from_dict(json.loads(message.value)) != expected:
            raise ValueError("wrong event in late output")
        self.report["late"] += 1
        return received


async def barrier(manager, job, admin, lanes, stats):
    await manager.ensure_running(job)
    start = monotonic()
    await manager.final_checkpoint(job)
    checkpoint = monotonic()
    stats["final_checkpoint_ms"] = (checkpoint - start) * 1000
    stats["offsets"] = {}
    stats["offset_samples"] = []
    async with asyncio.timeout(60):
        for lane in lanes:
            target = lane.report["input_target"]
            if target <= 0:
                raise ValueError("missing acknowledged input")
            while True:
                lookup = monotonic()
                offsets = await admin.list_consumer_group_offsets("marketlens-flink-" + lane.run)
                offset = offsets.get(TopicPartition(lane.source, 0))
                stats["offset_samples"].append(dict(run=lane.run, target=target, offset=offset.offset if offset else None,
                                                    lookup_ms=(monotonic() - lookup) * 1000,
                                                    elapsed_ms=(monotonic() - checkpoint) * 1000))
                if offset and offset.offset >= target:
                    stats["offsets"][lane.run] = [target, offset.offset]
                    break
                await asyncio.sleep(0.25)
    stats["wait_ms"] = (monotonic() - checkpoint) * 1000


async def receive_batches(consumer, lanes, count, log, probe, coordinator=None):
    # Capture both tail partitions before either lane blocks on Python checks.
    readers = {}
    if probe:
        async with asyncio.timeout(40), asyncio.TaskGroup() as group:
            for lane in lanes:
                readers[lane.run] = group.create_task(probe.capture(consumer, lane, count))
            if coordinator:
                batch = "tail" if count == DAYS else f"first-{lanes[0].run}"
                parts = {TopicPartition(l.output, 0): (readers[l.run], count - l.report["days"]) for l in lanes}
                group.create_task(coordinator.observe(consumer, batch, parts))
    for lane in lanes:
        await lane.receive(consumer, count, log, iter(readers[lane.run].result()) if probe else None)


async def receive_late(consumer, lanes, coordinator):
    async with asyncio.TaskGroup() as group:
        parts = {TopicPartition(l.late, 0): (group.create_task(l.verify_late(consumer)), 1) for l in lanes}
        if coordinator:
            group.create_task(coordinator.observe(consumer, "late", parts))
    return max(reader.result() for reader, _ in parts.values())


def isolated_topics(lanes, visibility, today):
    topics = []
    for lane in lanes:
        topics.append(NewTopic(lane.source, 1, 1))
        configs = {}
        if visibility:
            # Flink's Kafka CreateTime is historical event time. Preserve it
            # and allow seven days from this probe, even for the oldest day.
            first = date.fromisoformat(lane.report["first"])
            retention = (max(0, (today - first).days) + 7) * 86_400_000
            configs["retention.ms"] = str(retention)
            lane.report["output_retention_ms"] = retention
        topics.extend(NewTopic(topic, 1, 1, topic_configs=configs) for topic in (lane.output, lane.late))
    return topics


async def measure(lanes, restore, report, log, trace=None):
    newer, older = lanes
    manager = ResidentManager(dict(rest_url="http://jobmanager:8081", output_topic=newer.output, late_topic=newer.late,
                                   checkpoint_interval_ms=5000, checkpoint_dir="file:///opt/flink/checkpoints",
                                   replay_shadow=True, replay_rolling=True, second=older.run, visibility=bool(trace),
                                   chain_windows=report.get("chain_windows", False)))
    admin = AIOKafkaAdminClient(bootstrap_servers=BROKER)
    producer = AIOKafkaProducer(bootstrap_servers=BROKER, acks="all", enable_idempotence=True)
    consumer = AIOKafkaConsumer(bootstrap_servers=BROKER, group_id=None, enable_auto_commit=False,
                                isolation_level="read_committed", auto_offset_reset="earliest",
                                **({"fetch_max_wait_ms": 25} if trace else {}))
    partitions = [TopicPartition(t, 0) for lane in lanes for t in (lane.output, lane.late)]
    async with AsyncExitStack() as stack:
        for client, close in ((admin, admin.close), (producer, producer.stop), (consumer, consumer.stop)):
            stack.push_async_callback(close)
            await client.start()
        created = await admin.create_topics(isolated_topics(lanes, bool(trace), datetime.now(timezone.utc).date()))
        if any(row[1] for row in created.topic_errors):
            raise RuntimeError("Could not create six isolated topics")
        consumer.assign(partitions)
        await consumer.seek_to_beginning(*partitions)
        savepoint = None
        first = None
        for phase in (["prefix", "suffix"] if restore else ["continuous"]):
            stats = dict(phase=phase)
            report["jobs"].append(stats)
            start = monotonic()
            job = await manager.start(SESSION, newer.run, dict(bootstrap_servers=BROKER, topic=newer.source), savepoint)
            stats.update(job=job, ready_ms=(monotonic() - start) * 1000)
            coordinator = None
            try:
                mode = report.get("visibility")
                if mode in ("coordinated", "hint"):
                    coordinator = DeliveryCoordinator(manager, job, stats, first_only=mode == "hint")
                probe = TransactionProbe(manager, job, stats, None if coordinator else False, trace) if trace else None
                if phase != "suffix":
                    first = monotonic()
                    await newer.burst(producer, 0, SPLIT)
                    await receive_batches(consumer, [newer], SPLIT - 3, log, probe, coordinator)
                    # A future control for a foreign run must be filtered before watermark assignment.
                    await older.send(producer, newer.control)
                    await older.burst(producer, 0, SPLIT)
                    await receive_batches(consumer, [older], SPLIT - 3, log, probe, coordinator)
                    late = monotonic()
                    for lane in lanes:
                        await lane.send(producer, lane.messages[0])
                    received = await receive_late(consumer, lanes, coordinator)
                    stats["late_batch_ms"] = (received - late) * 1000
                if phase != "prefix":
                    tail = monotonic()
                    for lane in reversed(lanes):
                        await lane.burst(producer, SPLIT, DAYS)
                    await receive_batches(consumer, lanes[::-1], DAYS, log, probe, coordinator)
                    if probe:
                        last = max(l.sent_at[e["index"]] + e["input_to_read_ms"] / 1000
                                   for l in lanes for e in probe.events if e["run"] == l.run)
                        stats["tail_batch_ms"] = (last - tail) * 1000
                        if phase == "continuous":
                            stats["first_to_last_ms"] = (last - first) * 1000
                if coordinator:
                    await coordinator.drain()
                await barrier(manager, job, admin, lanes, stats)
                if probe:
                    await probe.summarize()
                    info = await asyncio.to_thread(manager._request_sync, f"/jobs/{job}")
                    stats["vertices"] = [v["name"] for v in info["vertices"]]
            finally:
                if coordinator:
                    await coordinator.drain()
                stop = monotonic()
                savepoint = await manager.stop(job)
                stopped = monotonic()
                stats.update(savepoint=bool(savepoint), stop_ms=(stopped - stop) * 1000)
                if first is not None:
                    stats["first_to_stop_ms"] = (stopped - first) * 1000
                if not savepoint:
                    raise RuntimeError("Missing Savepoint")
        report["end_offsets"] = await check_drained(consumer, partitions)


async def main(restore, visibility=None, chain_windows=False):
    root = Path("/results") / (("txn-" if visibility else "resident-") + uuid4().hex)
    root.mkdir(exist_ok=False)
    print(root, flush=True)
    config = json.loads(Path("/app/server/config.example.json").read_text(encoding="utf-8"))
    repo = AssetRepository(Path("/data/competition"))
    catalog = ReplayDataCatalog([repo.load(meta) for meta in repo.catalog()])
    lanes = [Lane(catalog, config, date(year, 4, 12)) for year in (2020, 2018)]
    report = dict(restore=restore, visibility=visibility, chain_windows=chain_windows, jobs=[],
                  lanes=[lane.report for lane in lanes], complete=False)
    try:
        async with AsyncExitStack() as files:
            log = files.enter_context((root / "events.jsonl").open("x"))
            trace = files.enter_context((root / "trace.jsonl").open("x")) if visibility else None
            await measure(lanes, restore, report, log, trace)
        report["complete"] = True
    finally:
        with (root / "report.json").open("x") as file:
            json.dump(report, file, indent=2)
        print(json.dumps(report))


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--restore", action="store_true")
    parser.add_argument("--visibility", choices=("periodic", "hint", "coordinated"),
                        help="periodic checkpoints, first-burst hints, or a shared bounded job coordinator")
    parser.add_argument("--chain-windows", action="store_true",
                        help="forward already partitioned single-task windows directly to rolling features")
    args = parser.parse_args()
    if args.chain_windows and not args.visibility:
        parser.error("--chain-windows requires --visibility")
    asyncio.run(main(args.restore, args.visibility, args.chain_windows))
