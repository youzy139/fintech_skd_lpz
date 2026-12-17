"""Isolated Kafka -> Flink -> committed Kafka benchmark. No replay, API or UI timers."""
from __future__ import annotations

import argparse
import asyncio
from contextlib import AsyncExitStack
from datetime import date, datetime, timedelta, timezone
from hashlib import sha256
import json
import math
import os
from pathlib import Path
from time import monotonic
from uuid import uuid4

import numpy as np
import pandas as pd
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient, NewTopic

from app.services.flink import FlinkJobManager
from market_core.domain.events import MarketDayEvent
from market_core.domain.replay import AssetObservation, ReplayDayInput
from market_core.ingestion.assets import AssetRepository
from market_core.models.features import average_correlation, build_features_from_panels

SESSION = "rt-close-v1"
SOURCE = "synthetic.close.v1"
START = date(2000, 1, 1)
BROKER = "kafka:9092"
WINDOW = 20
LOOKBACK = 60


class BenchmarkJob(FlinkJobManager):
    def _program_args(self, session_id, run_id, kafka):
        args = super()._program_args(session_id, run_id, kafka)
        if self.settings.get("full_features"):
            args.extend(["--benchmarkFullFeatures", "true"])
        elif self.settings["features"]:
            args.extend(["--benchmarkFeatures", "true"])
        return args


def workload(day, assets):
    # Vary returns across assets. Include missing and nonpositive prices.
    stamp = START + timedelta(days=day)
    return ReplayDayInput(stamp, tuple(
        AssetObservation(f"C{i:05}", stamp, -13.1 if i == 1 and day % 47 == 5
                         else 100 + ((day * (i + 7) + i) % 197) / 10)
        for i in range(assets) if i != 2 or day % 31 != 8
    ))


def competition_days(root, start, days):
    repository = AssetRepository(root)
    panels = {}
    codes = set()
    for meta in repository.catalog():
        if meta.field != "close":
            continue
        if meta.code in codes or meta.source.resolve().parent != repository.asset_root.resolve():
            raise ValueError("duplicate code or invalid source path")
        codes.add(meta.code)
        asset = repository.load(meta)
        if asset.invalid_rows or asset.duplicate_dates:
            raise ValueError("invalid price source")
        for stamp, value in asset.frame.itertuples(index=False, name=None):
            day = stamp.date()
            if day >= start:
                panels.setdefault(day, []).append(AssetObservation(meta.code, day, value))
    if len(panels) < days:
        raise ValueError("not enough close panels")
    return [ReplayDayInput(day, tuple(sorted(panels[day], key=lambda item: item.code)))
            for day in sorted(panels)[:days]]


def reference(batches, *, full=False, six_columns=False):
    close = pd.DataFrame([{item.code: item.value for item in batch.observations} for batch in batches],
                         index=pd.DatetimeIndex([batch.event_date for batch in batches]))
    positive = close.where(close > 0)
    returns = np.log(positive / positive.shift(1))
    market = returns.mean(axis=1)
    frame = pd.DataFrame({"market_return": market, "sample_count": returns.count(axis=1),
                          "volatility": market.rolling(WINDOW).std() * np.sqrt(252)})
    if six_columns:
        frame["momentum"] = (close / close.shift(LOOKBACK) - 1).mean(axis=1)
        frame["trend"] = (close / close.rolling(WINDOW).mean() - 1).mean(axis=1)
        frame["correlation"] = average_correlation(returns, LOOKBACK, close.index[0])
    # The production model omits incomplete rows, including the warm-up period.
    size = len(close) if full or six_columns else 80
    sample = build_features_from_panels(close.iloc[:size], returns.iloc[:size], WINDOW, LOOKBACK,
                                        batches[0].event_date.isoformat())
    pd.testing.assert_frame_equal(frame.loc[sample.index, frame.columns], sample[frame.columns],
                                  check_dtype=False, atol=1e-12, rtol=0)
    return frame.to_dict("records"), len(sample)


def verify_features(actual, expected):
    if set(actual) != set(expected):
        raise ValueError("unexpected feature schema")
    for key, value in expected.items():
        got = actual[key]
        if pd.isna(value):
            if got is not None:
                raise ValueError(f"{key} should be null")
        elif type(got) not in (float, int) or not math.isclose(got, value, rel_tol=0, abs_tol=1e-12):
            raise ValueError(f"{key} mismatch")


def verify_window(result, sent):
    if MarketDayEvent.from_dict(result).to_dict() != sent:
        raise ValueError("unexpected, duplicate, reordered or modified day")
    count = len(sent["payload"]["observations"])
    start = (date.fromisoformat(sent["event_time"]) - date(1970, 1, 1)).days * 86400000
    if (result["window_start"], result["window_end"], result["input_records"], result["asset_count"]) != (
            start, start + 86400000, count, count):
        raise ValueError("invalid window or asset count")


def distribution(values):
    return dict(zip(("p50", "p95", "p99", "max"), np.percentile(values, [50, 95, 99, 100]).tolist()))


async def finish_job(manager, job, admin, run, topic, target, stages):
    targets = target if isinstance(target, dict) else {0: target}
    if not targets or any(value <= 0 for value in targets.values()):
        raise ValueError("missing acknowledged input offsets")
    started = monotonic()
    await manager.ensure_running(job)
    await manager.final_checkpoint(job)
    checkpoint = monotonic()
    stages["final_checkpoint_ms"] = (checkpoint - started) * 1000
    async with asyncio.timeout(60):
        while True:
            offsets = await admin.list_consumer_group_offsets(f"marketlens-flink-{run}")
            committed = {p: offsets[TopicPartition(topic, p)].offset for p in targets
                         if offsets.get(TopicPartition(topic, p)) is not None}
            if all(committed.get(p, -1) >= value for p, value in targets.items()):
                break
            await asyncio.sleep(0.25)
    stages.update(input_target=target, input_committed=committed if isinstance(target, dict) else committed[0],
                  commit_wait_ms=(monotonic() - checkpoint) * 1000)


async def check_drained(consumer, partitions):
    ends = await consumer.end_offsets(partitions)
    async with asyncio.timeout(30):
        while True:
            records = await consumer.getmany(timeout_ms=100)
            if any(records.values()):
                raise ValueError("extra or late committed output")
            positions = {part: await consumer.position(part) for part in partitions}
            if all(positions[part] >= ends[part] for part in partitions):
                return {(part.topic if part.partition == 0 else f"{part.topic}:{part.partition}"): ends[part]
                        for part in partitions}


def burst_plan(days, count, interval, hint):
    if count == 1 and not hint:
        return [(0, days, 0.0)]
    if not 2 <= count <= min(days // 8, 100) or not 5 <= interval <= 60:
        raise ValueError("require 2..100 bursts, at least 8 days each and interval of 5..60s")
    return [(i * days // count, (i + 1) * days // count, i * interval) for i in range(count)]


def eligible_counts(batches, plan):
    # Window end is midnight after the event. With two days of allowed
    # disorder, the first qualifying observation is at least three days later.
    from bisect import bisect_right
    dates = [batch.event_date for batch in batches]
    return [len(dates) if end == len(dates) else bisect_right(dates, dates[end - 1] - timedelta(days=3))
            for _, end, _ in plan]


def window_delays(batches, sent, control_sent, received):
    next_day = 0
    waiting, remaining = [], []
    for index, batch in enumerate(batches):
        threshold = batch.event_date + timedelta(days=3)
        while next_day < len(batches) and batches[next_day].event_date < threshold:
            next_day += 1
        eligible = sent[next_day] if next_day < len(sent) else control_sent
        if received[index] < eligible:
            raise ValueError("window visible before qualifying event")
        waiting.append((eligible - sent[index]) * 1000)
        remaining.append((received[index] - eligible) * 1000)
    return distribution(waiting), distribution(remaining)


async def run_bursts(plan, counts, produce, manager, job, verified, hint, records):
    start = monotonic()
    for (begin, end, delay), eligible in zip(plan, counts, strict=True):
        await asyncio.sleep(max(0, start + delay - monotonic()))
        record = dict(begin=begin, end=end, start_lag_ms=(monotonic() - start - delay) * 1000)
        records.append(record)
        target = await produce(begin, end)
        # Three trailing daily windows can still be waiting for a later watermark.
        record["eligible"] = eligible
        if hint:
            await asyncio.sleep(0.5)
            if verified() < eligible:
                await manager.ensure_running(job)
                record["requested_at"] = monotonic()
                await manager.request_output_checkpoint(job)
    return target


async def measure(args, report, log):
    run = report["run"]
    topics = [f"marketlens.rt.{run}.{suffix}" for suffix in ("input", "output", "late")]
    source, output, late = topics
    manager = BenchmarkJob(dict(rest_url="http://jobmanager:8081", output_topic=output, late_topic=late,
                                checkpoint_interval_ms=5000, checkpoint_dir="file:///opt/flink/checkpoints",
                                features=args.features, full_features=args.full_features))
    if args.real_start:
        batches = competition_days(Path("/data/competition"), date.fromisoformat(args.real_start), args.days)
        origin = "competition.close.v1"
    else:
        batches = [workload(i, args.assets) for i in range(args.days)]
        origin = SOURCE
    report.update(source=origin, first_day=str(batches[0].event_date), last_day=str(batches[-1].event_date),
                  asset_count=len({item.code for b in batches for item in b.observations}),
                  nonpositive=sum(item.value <= 0 for b in batches for item in b.observations))
    report["observations"] = sum(len(b.observations) for b in batches)
    report["workload_sha256"] = sha256(repr(batches).encode()).hexdigest()
    partitions = [TopicPartition(topic, 0) for topic in (output, late)]
    sent, received, ack, results = [], [], [], []
    plan = burst_plan(args.days, args.bursts, args.burst_interval, args.output_hint)
    events = []
    producer = AIOKafkaProducer(bootstrap_servers=BROKER, acks="all", enable_idempotence=True)
    consumer = AIOKafkaConsumer(bootstrap_servers=BROKER, group_id=None, isolation_level="read_committed",
                                enable_auto_commit=False, auto_offset_reset="earliest")
    admin = AIOKafkaAdminClient(bootstrap_servers=BROKER)

    async def consume():
        for index in range(len(batches)):
            message = await consumer.getone()
            received.append(monotonic())
            if message.topic != output or index >= len(events):
                raise ValueError("late or unexpected output")
            result = json.loads(message.value)
            log.write(json.dumps(dict(day=index, offset=message.offset, sent=sent[index],
                                      received=received[index], features=result.get("features"),
                                      compute_ns=result.get("compute_ns"))) + "\n")
            verify_window(result, events[index])
            if args.features or args.full_features:
                results.append((result["features"], result["compute_ns"] / 1e6))
            elif "features" in result:
                raise ValueError("baseline received feature output")
            report["verified_days"] += 1

    async def produce(begin, end):
        first = monotonic()
        for index in range(begin, end):
            if args.days_per_second:
                await asyncio.sleep(max(0, first + (index - begin) / args.days_per_second - monotonic()))
            event = MarketDayEvent.from_batch(SESSION, run, batches[index]).to_dict()
            event["source"] = origin
            events.append(event)
            encoded = json.dumps(event).encode()
            sent.append(monotonic())
            meta = await producer.send_and_wait(source, encoded)
            ack.append(monotonic())
            log.write(json.dumps(dict(day=index, input_offset=meta.offset, sent=sent[-1], ack=ack[-1])) + "\n")
        if end == len(batches):
            control = MarketDayEvent.end_of_input(SESSION, run, batches[-1].event_date).to_dict()
            control["source"] = origin
            report["control_sent"] = monotonic()
            meta = await producer.send_and_wait(source, json.dumps(control).encode())
            report["control_ack"] = monotonic()
        return meta.offset + 1

    async with AsyncExitStack() as stack:
        for client, close in ((admin, admin.close), (producer, producer.stop), (consumer, consumer.stop)):
            stack.push_async_callback(close)
            await client.start()
        created = await admin.create_topics([NewTopic(topic, 1, 1) for topic in topics])
        if any(row[1] for row in created.topic_errors):
            raise RuntimeError("could not create isolated topics")
        consumer.assign(partitions)
        await consumer.seek_to_beginning(*partitions)
        resume = None
        bounds = [0, args.days // 2, args.days] if args.restore else [0, args.days]
        async with asyncio.TaskGroup() as tasks:
            reader = tasks.create_task(consume())
            for begin, end in zip(bounds, bounds[1:]):
                stages = {}
                report["jobs"].append(stages)
                started = monotonic()
                job = await manager.start(SESSION, run, {"topic": source, "bootstrap_servers": BROKER}, resume)
                stages.update(job=job, ready_ms=(monotonic() - started) * 1000)
                try:
                    paced = (end - begin) / args.days_per_second if args.days_per_second else 0
                    async with asyncio.timeout(120 + paced + plan[-1][2]):
                        if args.bursts > 1:
                            report["bursts"] = []
                            target = await run_bursts(plan, eligible_counts(batches, plan), produce, manager, job,
                                                      lambda: report["verified_days"],
                                                      args.output_hint, report["bursts"])
                        else:
                            target = await produce(begin, end)
                        if end == args.days:
                            await reader
                        else:
                            # Leave the last three event-time windows open across restore.
                            while len(received) < end - 3:
                                await asyncio.sleep(0.05)
                    await finish_job(manager, job, admin, run, source, target, stages)
                    if args.bursts > 1:
                        stats = await asyncio.to_thread(manager._request_sync, f"/jobs/{job}/checkpoints")
                        stages["checkpoint_counts"] = stats["counts"]
                finally:
                    stop = monotonic()
                    resume = await manager.stop(job)
                    stages.update(savepoint=resume, stop_ms=(monotonic() - stop) * 1000)
                if not resume:
                    raise RuntimeError("missing Savepoint")
        report["output_end_offsets"] = await check_drained(consumer, partitions)
    elapsed = received[-1] - sent[0]
    if args.bursts > 1:
        for item in report["bursts"]:
            first = item["begin"]
            item["first_ms"] = (received[first] - sent[first]) * 1000
            item["eligible_ms"] = (received[item["eligible"] - 1] - sent[first]) * 1000
            item["last_ms"] = (received[item["end"] - 1] - sent[first]) * 1000
        report["warm_first_ms"] = distribution([b["first_ms"] for b in report["bursts"][1:]])
        report["wait_for_input_ms"], report["eligible_to_visible_ms"] = window_delays(
            batches, sent, report["control_sent"], received)
    report.update(send_span_s=sent[-1] - sent[0], elapsed_s=elapsed,
                  drain_s=received[-1] - report["control_ack"],
                  observations_per_s=report["observations"] / elapsed, windows_per_s=args.days / elapsed,
                  input_ack_ms=distribution([(a - s) * 1000 for a, s in zip(ack, sent)]),
                  committed_ms=distribution([(r - s) * 1000 for r, s in zip(received, sent)]))
    if args.features or args.full_features:
        expected, model_rows = reference(batches, full=bool(args.real_start), six_columns=args.full_features)
        errors = {key: 0.0 for key in expected[0]}
        report.update(model_reference_rows=model_rows, verified_features=0, max_absolute_error=errors)
        for batch, (features, _), row in zip(batches, results, expected, strict=True):
            try:
                verify_features(features, row)
            except ValueError as exc:
                raise ValueError(f"{batch.event_date}: {exc}") from exc
            for key, value in row.items():
                if not pd.isna(value):
                    errors[key] = max(errors[key], abs(features[key] - value))
            report["verified_features"] += 1
        report["feature_operator_ms"] = distribution([duration for _, duration in results])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--days", type=int, default=100)
    data = parser.add_mutually_exclusive_group()
    data.add_argument("--assets", type=int, help="synthetic asset count (default 40)")
    data.add_argument("--real-start", help="first ISO date of read-only competition close panels")
    parser.add_argument("--days-per-second", type=int, default=0, help="0 for unpaced input")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--features", action="store_true", help="v0.7.2 three-column benchmark")
    mode.add_argument("--full-features", action="store_true", help="also compute momentum, trend and correlation")
    parser.add_argument("--restore", action="store_true")
    parser.add_argument("--bursts", type=int, default=1, help="consecutive bursts in a single resident job")
    parser.add_argument("--burst-interval", type=float, default=6.5, help="seconds between scheduled burst starts")
    parser.add_argument("--output-hint", action="store_true", help="one optional checkpoint request per stalled burst")
    args = parser.parse_args()
    if args.bursts != 1 and (args.restore or args.days_per_second or not args.full_features):
        parser.error("bursts require --full-features without restore or pacing")
    try:
        burst_plan(args.days, args.bursts, args.burst_interval, args.output_hint)
    except ValueError as exc:
        parser.error(str(exc))
    if not args.real_start and args.assets is None:
        args.assets = 40
    if not 8 <= args.days <= 20000 or (args.assets is not None and not 3 <= args.assets <= 500) or args.days_per_second < 0:
        parser.error("require 8..20000 days, 3..500 assets and nonnegative rate")
    if args.assets and args.assets * args.days > 1_000_000:
        parser.error("benchmark holds at most 1 million synthetic observations in memory")
    run = uuid4().hex
    root = Path(__file__).resolve().parents[1] / "data" / "realtime" / run
    root.mkdir(parents=True, exist_ok=False)
    report = dict(run=run, started=datetime.now(timezone.utc).isoformat(), workload=vars(args),
                  image=os.environ.get("RT_FLINK_IMAGE"), jobs=[], verified_days=0, complete=False,
                  driver_sha256=sha256(Path(__file__).read_bytes()).hexdigest(), checkpoint_ms=5000)
    print(root, flush=True)
    try:
        with (root / "events.jsonl").open("x", buffering=1) as log:
            asyncio.run(measure(args, report, log))
        report["complete"] = True
    except BaseException as exc:
        report["error"] = str(exc)
        raise
    finally:
        with (root / "report.json").open("x") as file:
            json.dump(report, file, indent=2, allow_nan=False)
        print(json.dumps(report))


if __name__ == "__main__":
    main()
