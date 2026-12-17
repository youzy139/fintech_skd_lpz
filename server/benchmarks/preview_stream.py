"""Isolated daily close quotes through a resident Flink preview and a transactional copy."""
from __future__ import annotations

import argparse
import asyncio
from contextlib import AsyncExitStack
from datetime import date, datetime, timedelta, timezone
from hashlib import sha256
import json
import math
from pathlib import Path
from time import monotonic, process_time
from uuid import uuid4

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient, NewTopic

from app.services.flink import FlinkJobManager
from app.services.replay import ReplayDataCatalog
from app.services.replay_shadow import ReplayFeatureShadow
from market_core.domain.replay import AssetObservation, ReplayDayInput
from market_core.ingestion.assets import AssetRepository
from .incremental_engine import make_incremental
from .preview_engine import PreviewEngine
from .realtime_features import BROKER, check_drained, distribution, finish_job, verify_features


SESSION = "rt-incremental-v1"
ENTRY = "com.marketlens.flink.BenchmarkIncrementalJob"


def _encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


class PreviewJob(FlinkJobManager):
    def _program_args(self, session_id, run_id, kafka):
        args = dict(sessionId=session_id, runId=run_id, bootstrapServers=BROKER,
                    checkpointDir=self.settings["checkpoint_dir"], checkpointInterval=5000,
                    groupId=f"marketlens-flink-{run_id}", inputTopic=kafka["topic"],
                    previewTopic=self.settings["preview"], outputTopic=self.settings["out"])
        return [part for key, value in args.items() for part in (f"--{key}", str(value))]

    def _request_sync(self, path, payload=None, method=None):
        # Keep the production startup checks (RUNNING + first completed checkpoint).
        if path.startswith("/jars/") and path.endswith("/run"):
            payload = {**payload, "entryClass": ENTRY}
        return super()._request_sync(path, payload, method)


def prepare(catalog, config, day, run):
    history = catalog.build_engine(config["model"], config["alerts"], day)
    shadow = ReplayFeatureShadow(history, day)
    prices = list(shadow.history)
    if (not shadow.supported or len(prices) != 60 or not 1 <= len(shadow.codes) <= 256
            or any(not row["prices"] or row["date"] >= day.isoformat() for row in prices)):
        raise ValueError("expected sixty prior market price days and supported model windows")
    header = dict(schema_version=1, run_id=run, day=day.isoformat())
    seed = dict(header, seq=0, kind="seed", codes=shadow.codes, history=prices)
    # Put assets with complete historical coverage first. No ordering by today's price.
    complete = {c for c in shadow.codes if all(row["prices"].get(c, 0) > 0 for row in prices)}
    batch = [o for o in catalog.read(day).observations if o.code in shadow.codes]
    batch.sort(key=lambda o: (o.code not in complete, o.code))
    if (not batch or len({o.code for o in batch}) != len(batch)
            or any(o.event_date != day or not math.isfinite(o.value) for o in batch)):
        raise ValueError("expected unique daily close observations")
    quotes = [dict(header, seq=i, kind="quote", code=o.code, value=o.value, revision=1)
              for i, o in enumerate(batch, 1)]
    return seed, quotes, PreviewEngine(make_incremental(history), day)


def _validate(raw, quote):
    item = json.loads(raw)
    expected = {k: v for k, v in quote.items() if k != "kind"}
    if (not isinstance(item, dict) or set(item) != set(expected) | {"features", "compute_ns"}
            or any(type(item[k]) is not type(v) or item[k] != v for k, v in expected.items())
            or type(item["compute_ns"]) is not int or item["compute_ns"] < 0
            or not isinstance(item["features"], dict)
            or type(item["features"].get("sample_count")) is not int):
        raise ValueError("modified, duplicate or out-of-order quote")
    return item


def _check(engine, arrived, item):
    start = monotonic()
    day = date.fromisoformat(item["day"])
    arrived[item["code"]] = AssetObservation(item["code"], day, item["value"])
    result = engine.preview(ReplayDayInput(day, tuple(arrived.values())))
    if (result.observed_assets != tuple(sorted(arrived)) or result.input_records != len(arrived)
            or not result.state or result.state["trained_through"] >= item["day"]):
        raise ValueError("missing state or invalid preview horizon")
    verify_features(item["features"], result.features)
    available = monotonic()
    return dict(python_ms=(available - start) * 1000, model_version=result.model_version,
                trained_through=result.state["trained_through"], alerts=len(result.alerts),
                model_digest=sha256(_encode([result.state, result.alerts])).hexdigest()), available


async def _exchange(producer, consumer, topics, seed, quotes, engine, report, *, previous=()):
    rows = report["samples"] = [dict(seq=q["seq"], code=q["code"]) for q in quotes]
    sent, copies = {}, {"preview": [], "out": []}
    queue = asyncio.Queue(maxsize=len(quotes))
    start = monotonic()

    async def produce():
        for message in (quotes if previous else [seed, *quotes]):
            seq = message["seq"]
            raw = _encode(message)
            sent[seq] = monotonic()
            ack = await producer.send_and_wait(topics["in"], raw, partition=0)
            ack_ms = (monotonic() - sent[seq]) * 1000
            if ack.partition != 0 or ack.offset != seq:
                raise ValueError("unexpected input offset")
            if seq:
                rows[seq - len(previous) - 1].update(input_offset=ack.offset, ack_ms=ack_ms)
            else:
                report["seed_ack_ms"] = ack_ms
        return ack.offset + 1

    async def capture(kind):
        part = TopicPartition(topics[kind], 0)
        for row, quote in zip(rows, quotes, strict=True):
            record = await consumer.getone(part)
            received = monotonic()
            item = _validate(record.value, quote)
            copies[kind].append(record.value)
            row[kind + "_offset"] = record.offset
            row[kind + "_ms"] = (received - sent[item["seq"]]) * 1000
            if kind == "preview":
                row["flink_compute_ms"] = item["compute_ns"] / 1e6
                row["features"] = item["features"]
                queue.put_nowait((item, row))

    async def validate():
        arrived = {q["code"]: AssetObservation(q["code"], date.fromisoformat(q["day"]), q["value"])
                   for q in previous}
        for _ in quotes:
            item, row = await queue.get()
            checked, when = await asyncio.to_thread(_check, engine, arrived, item)
            row.update(checked, checked_ms=(when - sent[item["seq"]]) * 1000)

    async with asyncio.timeout(90), asyncio.TaskGroup() as tasks:
        for kind in copies:
            tasks.create_task(capture(kind))
        tasks.create_task(validate())
        produced = tasks.create_task(produce())
    if copies["preview"] != copies["out"]:
        raise ValueError("transactional copy differs from preview")
    report.update(exchange_ms=(monotonic() - start) * 1000, matched=len(rows), fit_hits=engine.fit_hits,
                  output_sha256=sha256(b"\n".join(copies["out"])).hexdigest())
    return produced.result()


async def _measure(seed, quotes, engine, report, *, exchange=None):
    run = seed["run_id"]
    topics = {k: f"marketlens.rt.{run}.inc-{k}" for k in ("in", "preview", "out")}
    manager = PreviewJob(dict(rest_url="http://jobmanager:8081", checkpoint_dir="file:///opt/flink/checkpoints",
                              preview=topics["preview"], out=topics["out"]))
    admin = AIOKafkaAdminClient(bootstrap_servers=BROKER)
    producer = AIOKafkaProducer(bootstrap_servers=BROKER, acks="all", enable_idempotence=True)
    consumer = AIOKafkaConsumer(bootstrap_servers=BROKER, group_id=None, enable_auto_commit=False,
                                isolation_level="read_committed", auto_offset_reset="earliest", fetch_max_wait_ms=25)
    async with AsyncExitStack() as stack:
        for client, close in ((admin, admin.close), (producer, producer.stop), (consumer, consumer.stop)):
            stack.push_async_callback(close)
            await client.start()
        retention = (max(0, (datetime.now(timezone.utc).date() - date.fromisoformat(seed["day"])).days) + 7) * 86400000
        created = await admin.create_topics([NewTopic(t, 1, 1, topic_configs={"retention.ms": str(retention)})
                                             for t in topics.values()])
        if any(row[1] for row in created.topic_errors):
            raise RuntimeError("unable to create dedicated preview topics")
        parts = [TopicPartition(topics[k], 0) for k in ("preview", "out")]
        source = None
        if exchange is not None and exchange.separate:
            source = AIOKafkaConsumer(bootstrap_servers=BROKER, group_id=None, enable_auto_commit=False,
                                      isolation_level="read_committed", auto_offset_reset="earliest", fetch_max_wait_ms=25)
            stack.push_async_callback(source.stop)
            await source.start()
            source.assign([TopicPartition(topics["in"], 0)])
            await source.seek_to_beginning()
            exchange.source = source
        elif exchange is not None:
            parts.append(TopicPartition(topics["in"], 0))
        consumer.assign(parts)
        await consumer.seek_to_beginning(*parts)
        async def phase(start, end, stage, savepoint=None):
            started = monotonic()
            job = await manager.start(SESSION, run, dict(topic=topics["in"]), savepoint)
            stage.update(job=job, ready_ms=(monotonic() - started) * 1000)
            try:
                execute = exchange or _exchange
                target = await execute(producer, consumer, topics, seed, quotes[start:end], engine, stage,
                                       previous=quotes[:start])
                await finish_job(manager, job, admin, run, topics["in"], target, stage)
                if stage["input_committed"] != target:
                    raise ValueError("unexpected committed input position")
                checkpoints = await asyncio.to_thread(manager._request_sync, f"/jobs/{job}/checkpoints")
                stage["checkpoints"] = checkpoints["counts"]
                if checkpoints["counts"]["failed"]:
                    raise ValueError("checkpoint failure")
            finally:
                stop = monotonic()
                stage["savepoint"] = await manager.stop(job)
                stage["stop_ms"] = (monotonic() - stop) * 1000
            if not stage["savepoint"]:
                raise RuntimeError("missing savepoint")
            stage["end_offsets"] = await check_drained(consumer, parts)
            if source is not None:
                stage["end_offsets"].update(await check_drained(source, [TopicPartition(topics["in"], 0)]))

        if report.get("restore"):
            middle = len(quotes) // 2
            if not middle:
                raise ValueError("restore requires at least two quotes")
            before, after = report["phases"] = [{}, {}]
            await phase(0, middle, before)
            await phase(middle, len(quotes), after, before["savepoint"])
            report.update(samples=before["samples"] + after["samples"],
                          matched=before["matched"] + after["matched"], fit_hits=engine.fit_hits)
        else:
            await phase(0, len(quotes), report)


async def run(day, restore=False):
    import resource  # Linux driver container

    identifier = uuid4().hex
    directory = Path("/results") / ("preview-" + identifier)
    directory.mkdir(exist_ok=False)
    print(directory, flush=True)
    report = dict(complete=False, run_id=identifier, day=day.isoformat(), restore=restore, entry=ENTRY, checkpoint_ms=5000,
                  input_kind="daily-close-by-asset", start_utc=datetime.now(timezone.utc).isoformat())
    begin, cpu = monotonic(), process_time()
    try:
        config = json.loads(Path("/app/server/config.example.json").read_text(encoding="utf-8"))
        repo = AssetRepository(Path("/data/competition"))
        catalog = ReplayDataCatalog([repo.load(m) for m in repo.catalog()])
        seed, quotes, engine = prepare(catalog, config, day, identifier)
        report.update(history_through=seed["history"][-1]["date"], quote_count=len(quotes),
                      history_version=catalog.input_version(day - timedelta(days=1)),
                      input_sha256=sha256(_encode([seed, *quotes])).hexdigest(), setup_ms=(monotonic() - begin) * 1000)
        await _measure(seed, quotes, engine, report)
        report["timings"] = {key: distribution([row[key] for row in report["samples"]])
                             for key in ("ack_ms", "flink_compute_ms", "preview_ms", "python_ms", "checked_ms", "out_ms")}
        report["complete"] = True
    except BaseException as exc:
        report["error"] = type(exc).__name__
        raise
    finally:
        report.update(elapsed_ms=(monotonic() - begin) * 1000, driver_cpu_seconds=process_time() - cpu,
                      driver_peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
        with (directory / "report.json").open("x", encoding="utf-8") as stream:
            json.dump(report, stream, indent=2, allow_nan=False)
        print(json.dumps({k: v for k, v in report.items() if k not in ("samples", "phases")}), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--day", type=date.fromisoformat, default=date(2020, 4, 15))
    parser.add_argument("--restore", action="store_true")
    args = parser.parse_args()
    asyncio.run(run(args.day, args.restore))
