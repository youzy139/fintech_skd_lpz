"""Bounded replay transport comparison for an isolated Kafka/Flink project only."""
from __future__ import annotations

import asyncio
from dataclasses import asdict
from datetime import date
import json
from pathlib import Path
from time import monotonic
from uuid import uuid4

from aiokafka.admin import AIOKafkaAdminClient, NewTopic

from app.core.serialization import json_compatible
from app.services.flink import FlinkReplayPipeline
from app.services.replay import ReplayDataCatalog
from app.services.replay_benchmark import comparable_result, results_close
from app.services.replay_feed import advance_checked
from app.services.replay_shadow import ReplayFeatureShadow
from market_core.ingestion.assets import AssetRepository

BROKER = "kafka:9092"
START = date(2020, 3, 1)
END = date(2020, 5, 15)


class MeasuredPipeline(FlinkReplayPipeline):
    day_bytes = 0
    encode_seconds = 0.0

    def _input_value(self, event):
        started = monotonic()
        raw = super()._input_value(event)
        self.encode_seconds += monotonic() - started
        self.day_bytes += len(raw)
        if self.day_bytes > 16 * 1024 * 1024:
            raise ValueError("Day messages exceeded the per-job measurement budget")
        return raw


async def measure(catalog, config, rolling, resume, log, *, state_only=False):
    run = uuid4().hex
    topics = [f"marketlens.rolling.{run}.{name}" for name in ("in", "out", "late")]
    admin = AIOKafkaAdminClient(bootstrap_servers=BROKER)
    await admin.start()
    try:
        created = await admin.create_topics([NewTopic(name, 1, 1) for name in topics])
        if any(row[1] for row in created.topic_errors):
            raise RuntimeError("Cannot create isolated replay topics")
    finally:
        await admin.close()
    kafka = dict(enabled=True, bootstrap_servers=BROKER, topic=topics[1], produce_topic=topics[0],
                 read_committed=True, emit_end_of_input=True)
    flink = dict(rest_url="http://jobmanager:8081", output_topic=topics[1], late_topic=topics[2],
                 checkpoint_interval_ms=5000, checkpoint_dir="file:///opt/flink/checkpoints",
                 replay_shadow=True, replay_features=True, replay_rolling=rolling)
    dates = catalog.dates_between(START, END)
    if len(dates) != 76:
        raise ValueError("Expected the complete 76-day replay")
    results = []
    savepoint = None
    shadow = None
    for end in ([35 if state_only else 13, len(dates)] if resume else [len(dates)]):
        engine = catalog.build_engine(config["model"], config["alerts"], START)
        for day in dates[:len(results)]:
            engine.advance(catalog.read(day))
        remaining = dates[len(results):]
        # For the state-only probe leave three windows open. Send neither the
        # 38-day prefix nor another seed when restoring the source and operator.
        inputs = (dates[38:] if savepoint else dates[:38]) if state_only else remaining
        kafka["emit_end_of_input"] = not state_only or bool(savepoint)
        pipe = MeasuredPipeline("rt-rolling", inputs, catalog, kafka, flink)
        pipe.run_id = run
        pipe.savepoint_path = savepoint
        if shadow is None or not state_only:
            shadow = ReplayFeatureShadow(engine, remaining[0], rolling)
        pipe.shadow = shadow
        row = dict(run=run, rolling=rolling, restore=bool(savepoint), state_only=state_only,
                   begin=len(results), end=end, complete=False)
        try:
            started = monotonic()
            await pipe.start()
            if state_only and savepoint:
                # Production next() accepts only expected output dates. Three
                # outputs here belong to windows restored from the first half.
                pipe.dates = remaining
            for day in remaining[:end - len(results)]:
                batch = await pipe.next(day)
                if "first_committed_ms" not in row:
                    row["first_committed_ms"] = (monotonic() - started) * 1000
                result, check = advance_checked(engine, batch, pipe.shadow, pipe.committed_features(batch))
                if check["source"] != "flink":
                    raise ValueError(f"Unexpected fallback on {day}: {check}")
                await pipe.ack(batch)
                results.append(comparable_result(json_compatible(asdict(result))))
            row["last_ack_ms"] = (monotonic() - started) * 1000
        finally:
            closing = monotonic()
            try:
                try:
                    if state_only and "last_ack_ms" in row:
                        # The split has unequal input and output counts on both
                        # sides. Enforce the full completion barrier explicitly.
                        await pipe.jobs.final_checkpoint(pipe.flink_job_id)
                        await pipe._wait_for_input_commits()
                        row["offset_barrier"] = True
                finally:
                    await pipe.close()
                if not pipe.savepoint_path or pipe.savepoint_path == savepoint:
                    raise RuntimeError("Missing new Savepoint")
                savepoint = pipe.savepoint_path
                row["complete"] = "last_ack_ms" in row
            finally:
                row.update(job=pipe.flink_job_id, day_bytes=pipe.day_bytes, encode_ms=pipe.encode_seconds * 1000,
                           close_ms=(monotonic() - closing) * 1000, timing=pipe.timing, stats=pipe.stats)
                print(json.dumps(row), file=log, flush=True)
    return results


async def main(*, state_only=False):
    directory = Path("/results") / uuid4().hex
    directory.mkdir(exist_ok=False)
    print(directory, flush=True)
    repo = AssetRepository(Path("/data/competition"))
    catalog = ReplayDataCatalog([repo.load(item) for item in repo.catalog()])
    config = json.loads(Path("/app/server/config.example.json").read_text(encoding="utf-8"))
    reference = None
    with (directory / "jobs.jsonl").open("x") as log:
        # Reverse the second pair to reduce first-job bias. Restoration is separate.
        plan = [(False, False), (True, False), (True, False), (False, False), (True, True)]
        if state_only:
            plan = [(True, True)]
        for rolling, resume in plan:
            async with asyncio.timeout(180):
                rows = await measure(catalog, config, rolling, resume, log, state_only=state_only)
            if reference is None:
                reference = rows
            if len(rows) != 76 or not results_close(reference, rows):
                raise ValueError("Daily results diverged")
            print(rolling, resume, len(rows), sum(len(r["alerts"]) for r in rows),
                  len({r["model_version"] for r in rows}), flush=True)
    with (directory / "summary.json").open("x") as report:
        json.dump(dict(complete=True, assets=len(catalog.series), days=len(reference),
                       alerts=sum(len(r["alerts"]) for r in reference)), report)


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state-only", action="store_true", help="Restore open windows without a new seed")
    asyncio.run(main(**vars(parser.parse_args())))
