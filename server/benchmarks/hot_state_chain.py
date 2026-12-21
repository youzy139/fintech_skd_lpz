"""Isolated FEATURE_VISIBLE -> state trigger -> state -> alerts -> async SQLite chain.

Only one closed synthetic day is exercised per run. State recognition reuses the
domain walk-forward model and deterministic alert rule; no LLM or alternate rule
implementation is introduced.
"""
from __future__ import annotations

import argparse
import asyncio
from contextlib import AsyncExitStack
from dataclasses import asdict
from datetime import date, datetime, timedelta, timezone
from hashlib import sha256
import json
import math
import os
from pathlib import Path
import queue
import sqlite3
import threading
from time import monotonic
import time
from uuid import uuid4

import numpy as np
import pandas as pd
import redis.asyncio as redis_async
from aiokafka import AIOKafkaProducer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from aiokafka.errors import GroupCoordinatorNotAvailableError

from app.services.hot_state import DecisionStore, canonical
from market_core.models.alerts import alert_rule_version, generate_latest_alerts
from market_core.models.regime import WalkForwardRegimeModel, WalkForwardRegimeSession
from .feature_visible import (
    BROKER,
    DAY,
    FEATURES,
    SESSION,
    FeatureJob,
    _encode,
    redis_channel,
    redis_key,
)

ALERT_SETTINGS = {
    "volatility_quantile": 0.9,
    "correlation_quantile": 0.9,
    "minimum_history": 60,
    "regime_change_enabled": True,
}


def trigger_channel(run: str) -> str:
    return f"marketlens:feature-visible:{run}:state-triggers"


def decision_channel(run: str) -> str:
    return f"marketlens:feature-visible:{run}:state-decisions"


def trigger_payload(run: str, day: date, state_version: int, feature_seq: int) -> dict:
    return dict(schema_version=1, run_id=run, day=day.isoformat(), kind="state_trigger",
                state_version=state_version, feature_seq=feature_seq)


def seed_for_day(run: str, assets: int, day: date) -> dict:
    codes = [f"ASSET{i:03d}" for i in range(assets)]
    history = []
    for offset in range(60, 0, -1):
        stamp = day - timedelta(days=offset)
        prices = {
            code: 40.0 + i + ((offset * (i + 3) + day.toordinal()) % 17) / 10
            for i, code in enumerate(codes)
        }
        history.append(dict(date=stamp.isoformat(), prices=prices))
    return dict(schema_version=1, run_id=run, day=day.isoformat(), seq=0,
                kind="seed", codes=codes, history=history)


def quote_for_day(run: str, day: date, seq: int, assets: int) -> dict:
    index, revision = (seq - 1) % assets, (seq - 1) // assets + 1
    value = 50.0 + index + ((seq * 17 + day.toordinal()) % 1000) / 10000
    return dict(schema_version=1, run_id=run, day=day.isoformat(), seq=seq, kind="quote",
                code=f"ASSET{index:03d}", revision=revision, value=value)


def validate_feature_message(item: dict, run: str, day: date, seq: int, assets: int) -> None:
    expected = quote_for_day(run, day, seq, assets)
    expected.pop("kind")
    if (not isinstance(item, dict) or set(item) != set(expected) | {"features", "compute_ns"}
            or any(item.get(key) != value for key, value in expected.items())
            or type(item["compute_ns"]) is not int or item["compute_ns"] < 0):
        raise ValueError("feature identity or payload mismatch")
    features = item["features"]
    if not isinstance(features, dict) or set(features) != FEATURES:
        raise ValueError("invalid feature schema")
    if type(features["sample_count"]) is not int or features["sample_count"] < 0:
        raise ValueError("invalid sample count")
    for name in FEATURES - {"sample_count"}:
        value = features[name]
        if value is not None and (type(value) not in (int, float) or not math.isfinite(value)):
            raise ValueError(f"non-finite feature {name}")


def validate_trigger(item: dict, run: str, day: date | None = None) -> None:
    expected = {"schema_version", "run_id", "day", "kind", "state_version", "feature_seq", "features"}
    if not isinstance(item, dict) or set(item) != expected:
        raise ValueError("invalid state trigger schema")
    try:
        stamp = date.fromisoformat(item["day"])
    except (TypeError, ValueError) as error:
        raise ValueError("invalid state trigger day") from error
    if (item["schema_version"] != 1 or item["run_id"] != run
            or day is not None and stamp != day
            or item["kind"] != "state_trigger" or type(item["state_version"]) is not int
            or item["state_version"] < 1 or type(item["feature_seq"]) is not int
            or item["feature_seq"] < 1):
        raise ValueError("invalid state trigger identity")
    features = item["features"]
    if not isinstance(features, dict) or set(features) != FEATURES:
        raise ValueError("invalid state trigger features")
    if type(features["sample_count"]) is not int or features["sample_count"] < 0:
        raise ValueError("invalid sample count")
    for name in FEATURES - {"sample_count"}:
        value = features[name]
        if type(value) not in (int, float) or not math.isfinite(value):
            raise ValueError(f"non-finite feature {name}")


def synthetic_history(day: date, days: int = 650, seed_value: int = 42) -> pd.DataFrame:
    if not 560 <= days <= 1500:
        raise ValueError("synthetic history must contain at least 560 business days")
    index = pd.bdate_range(end=pd.Timestamp(day) - pd.offsets.BDay(1), periods=days, name="date")
    rng = np.random.default_rng(seed_value)
    return pd.DataFrame({
        "market_return": rng.normal(0, 0.006, days),
        "volatility": np.abs(rng.normal(0.18, 0.03, days)),
        "momentum": rng.normal(0.002, 0.03, days),
        "correlation": np.clip(rng.normal(0.35, 0.12, days), -0.8, 0.95),
        "trend": rng.normal(0, 0.008, days),
        "sample_count": np.full(days, 39, dtype=int),
    }, index=index)


class SyntheticStateEngine:
    """Walk-forward state and deterministic alerts over a synthetic closed prefix."""

    def __init__(self, day: date, *, history_days: int = 650, seed_value: int = 42,
                 alert_settings: dict | None = None):
        self.day = day
        self.alert_settings = dict(ALERT_SETTINGS if alert_settings is None else alert_settings)
        self.features = synthetic_history(day, history_days, seed_value)
        model = WalkForwardRegimeModel(
            minimum_history=504, training_window=756, refit_interval=63,
            cluster_count=3, random_seed=42,
        )
        self.session = WalkForwardRegimeSession(model)
        self.states: list[dict] = []
        for index in range(len(self.features)):
            state = self.session.predict_latest(self.features.iloc[:index + 1])
            if state is not None:
                self.states.append(state)
        if len(self.states) < self.alert_settings["minimum_history"] + 1:
            raise ValueError("synthetic state history is too short")
        self._applied: dict[tuple[str, int], dict] = {}
        self._day_versions: dict[str, int] = {}

    def apply(self, trigger: dict) -> dict:
        validate_trigger(trigger, trigger["run_id"])
        key = (trigger["day"], trigger["state_version"])
        if key in self._applied:
            return dict(self._applied[key], duplicate=True)
        if trigger["day"] in self._day_versions:
            raise ValueError("closed day already has a different state version")
        stamp = pd.Timestamp(date.fromisoformat(trigger["day"]))
        if stamp <= self.features.index[-1]:
            raise ValueError("closed day must follow the state prefix")
        row = dict(trigger["features"])
        row["sample_count"] = int(row["sample_count"])
        current = pd.DataFrame([row], index=pd.DatetimeIndex([stamp], name="date"),
                               columns=self.features.columns)
        combined = pd.concat([self.features, current])
        started = monotonic()
        state = self.session.predict_latest(combined)
        state_ready = monotonic()
        if state is None or state["trained_through"] >= trigger["day"]:
            raise ValueError("state was not available after the closed window")
        alerts = [asdict(item) for item in generate_latest_alerts(
            [*self.states, state],
            self.alert_settings["volatility_quantile"],
            self.alert_settings["correlation_quantile"],
            self.alert_settings["minimum_history"],
            self.alert_settings["regime_change_enabled"],
        )]
        alerts_ready = monotonic()
        self.features = combined
        self.states.append(state)
        self._day_versions[trigger["day"]] = trigger["state_version"]
        decision = {
            "schema_version": 1,
            "kind": "state_decision",
            "run_id": trigger["run_id"],
            "day": trigger["day"],
            "state_version": trigger["state_version"],
            "feature_seq": trigger["feature_seq"],
            "feature_sha256": sha256(canonical(trigger["features"])).hexdigest(),
            "rule_version": alert_rule_version(self.alert_settings),
            "state": state,
            "alerts": alerts,
        }
        self._applied[key] = decision
        return dict(decision, duplicate=False, timing={
            "received_monotonic": started,
            "state_ready_monotonic": state_ready,
            "alerts_ready_monotonic": alerts_ready,
            "state_compute_ms": (state_ready - started) * 1000,
            "alerts_compute_ms": (alerts_ready - state_ready) * 1000,
        })


class StateTriggerWorker:
    """Consumes only closed-window triggers; persistence runs off the event loop."""

    def __init__(self, run: str, day: date, redis_client, store: DecisionStore,
                 engine: SyntheticStateEngine | None = None):
        self.run, self.day = run, day
        self.redis, self.store = redis_client, store
        self.engine = engine or SyntheticStateEngine(day)
        self._pubsub = None
        self._task: asyncio.Task | None = None
        self._error: BaseException | None = None
        self.published: list[dict] = []

    async def start(self) -> None:
        self._pubsub = self.redis.pubsub(ignore_subscribe_messages=True)
        await self._pubsub.subscribe(trigger_channel(self.run))
        self._task = asyncio.create_task(self._listen())

    async def _listen(self) -> None:
        try:
            async for message in self._pubsub.listen():
                if message.get("type") == "message":
                    await self.handle(message["data"])
        except asyncio.CancelledError:
            raise
        except BaseException as exc:
            self._error = exc
            raise

    def raise_if_error(self) -> None:
        if self._error is not None:
            raise self._error

    async def handle(self, raw: bytes | str) -> dict:
        if isinstance(raw, bytes):
            raw = raw.decode("utf-8")
        item = json.loads(raw)
        validate_trigger(item, self.run)
        result = self.engine.apply(item)
        duplicate = result.pop("duplicate")
        timing = result.pop("timing", None) or {
            "duplicate": True,
            "received_monotonic": monotonic(),
            "state_ready_monotonic": monotonic(),
            "alerts_ready_monotonic": monotonic(),
            "state_compute_ms": 0.0,
            "alerts_compute_ms": 0.0,
        }
        self.store.submit(result)
        published = {**result, "timing": {**timing, "duplicated": duplicate}}
        await self.redis.publish(decision_channel(self.run), canonical(published))
        self.published.append(published)
        return published

    async def wait_persisted(self, decision: dict, timeout: float = 30.0) -> float:
        return await asyncio.to_thread(self.store.wait_for, DecisionStore.key(decision), timeout)

    async def close(self) -> None:
        if self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
        if self._pubsub is not None:
            await self._pubsub.aclose()
        self.store.close()


async def finish_chain_job(manager: FeatureJob, job: str, admin: AIOKafkaAdminClient,
                            run: str, topic: str, target: int, stage: dict) -> None:
    started = monotonic()
    await manager.ensure_running(job)
    await manager.final_checkpoint(job)
    checkpoint = monotonic()
    stage["final_checkpoint_ms"] = (checkpoint - started) * 1000
    part = TopicPartition(topic, 0)
    async with asyncio.timeout(60):
        attempt = 0
        while True:
            try:
                offsets = await admin.list_consumer_group_offsets(f"marketlens-flink-{run}")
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
    checkpoints = await asyncio.to_thread(manager._request_sync, f"/jobs/{job}/checkpoints")
    stage["checkpoints"] = checkpoints["counts"]
    if checkpoints["counts"]["failed"]:
        raise RuntimeError("checkpoint failure")
    stage["savepoint"] = bool(await manager.stop(job))
    if not stage["savepoint"]:
        raise RuntimeError("missing Savepoint")


async def run_chain(args, report: dict, root: Path) -> None:
    redis_host = os.getenv("REDIS_HOST", "redis")
    redis_port = int(os.getenv("REDIS_PORT", "6379"))
    run = report["run"]
    days = [DAY + timedelta(days=index) for index in range(args.days)]
    topic = f"marketlens.rt.{run}.feature-in"
    redis = redis_async.Redis(host=redis_host, port=redis_port, decode_responses=False,
                              socket_connect_timeout=5, socket_timeout=30)
    admin = AIOKafkaAdminClient(bootstrap_servers=BROKER)
    producer = AIOKafkaProducer(bootstrap_servers=BROKER, acks="all", enable_idempotence=True,
                                max_batch_size=262144, linger_ms=1)
    manager = FeatureJob(dict(rest_url="http://jobmanager:8081",
                              checkpoint_dir="file:///opt/flink/checkpoints",
                              redis_host=redis_host, redis_port=redis_port, redis_batch=256))
    store = None
    worker = None
    driver_pubsub = None
    listener = None
    job = None
    try:
        store = DecisionStore(root / "decisions.sqlite")
        worker = StateTriggerWorker(run, days[0], redis, store, SyntheticStateEngine(days[0]))
        await admin.start()
        await producer.start()
        await redis.ping()
        created = await admin.create_topics([NewTopic(topic, 1, 1)])
        if any(row[1] for row in created.topic_errors):
            raise RuntimeError("feature chain topic creation failed")
        started = monotonic()
        job = await manager.start(SESSION, run, dict(topic=topic))
        report["job_ready_ms"] = (monotonic() - started) * 1000
        await worker.start()
        driver_pubsub = redis.pubsub(ignore_subscribe_messages=True)
        await driver_pubsub.subscribe(redis_channel(run), decision_channel(run))
        features: dict[str, list[bytes]] = {day.isoformat(): [] for day in days}
        decisions: asyncio.Queue = asyncio.Queue()

        async def listen_driver():
            async for message in driver_pubsub.listen():
                if message.get("type") != "message":
                    continue
                raw = message["data"]
                channel = message["channel"]
                channel = channel.decode() if isinstance(channel, bytes) else channel
                if channel == redis_channel(run):
                    item = json.loads(raw)
                    if item.get("kind") == "state_trigger":
                        continue
                    day_key = item.get("day")
                    if day_key not in features:
                        raise ValueError("unexpected feature day")
                    seq = len(features[day_key]) + 1
                    validate_feature_message(item, run, date.fromisoformat(day_key), seq, args.assets)
                    features[day_key].append(raw)
                elif channel == decision_channel(run):
                    await decisions.put((raw, monotonic()))

        listener = asyncio.create_task(listen_driver())
        expected_offset = 0
        trigger_sent: dict[str, float] = {}
        for day in days:
            meta = await producer.send_and_wait(topic, _encode(seed_for_day(run, args.assets, day)), partition=0)
            if meta.partition != 0 or meta.offset != expected_offset:
                raise ValueError("unexpected seed position")
            expected_offset += 1
            for seq in range(1, args.quotes + 1):
                meta = await producer.send_and_wait(topic, _encode(quote_for_day(run, day, seq, args.assets)), partition=0)
                if meta.partition != 0 or meta.offset != expected_offset:
                    raise ValueError("unexpected quote position")
                expected_offset += 1
            trigger_raw = _encode(trigger_payload(run, day, args.state_version, args.quotes))
            trigger_sent[day.isoformat()] = monotonic()
            for _ in range(args.triggers):
                meta = await producer.send_and_wait(topic, trigger_raw, partition=0)
                if meta.partition != 0 or meta.offset != expected_offset:
                    raise ValueError("unexpected trigger position")
                expected_offset += 1
        published = []
        async with asyncio.timeout(args.timeout):
            for _ in range(args.days * args.triggers):
                raw, observed = await decisions.get()
                published.append((json.loads(raw), observed))
        worker.raise_if_error()
        async with asyncio.timeout(10):
            while any(len(features[day.isoformat()]) < args.quotes for day in days):
                worker.raise_if_error()
                await asyncio.sleep(0.001)
        report["feature_records"] = sum(len(value) for value in features.values())
        report["feature_readback"] = True
        per_day = []
        day_bases: dict[str, dict] = {}
        for day in days:
            day_key = day.isoformat()
            day_decisions = [(item, observed) for item, observed in published if item.get("day") == day_key]
            if len(day_decisions) != args.triggers:
                raise ValueError("missing state decision for day")
            first, first_observed = day_decisions[0]
            if first.get("timing", {}).get("duplicated"):
                raise ValueError("unexpected duplicate state decision")
            if first["state"]["date"] != day_key:
                raise ValueError("state decision day mismatch")
            if args.triggers > 1:
                second = day_decisions[1][0]
                if not second.get("timing", {}).get("duplicated"):
                    raise ValueError("duplicate trigger was recomputed")
                if any(second[field] != first[field]
                       for field in ("state", "alerts", "feature_sha256", "rule_version")):
                    raise ValueError("duplicate state decision differs")
            last_raw = features[day_key][-1]
            last_item = json.loads(last_raw)
            if await redis.get(redis_key(run, last_raw)) != last_raw:
                report["feature_readback"] = False
                raise ValueError("last feature not readable from Redis")
            if first["feature_sha256"] != sha256(canonical(last_item["features"])).hexdigest():
                raise ValueError("trigger features differ from last visible feature")
            if any(item.get("rule_version") != first["rule_version"] for item in first["alerts"]):
                raise ValueError("alert rule version mismatch")
            key = DecisionStore.key(first)
            persisted_at = await worker.wait_persisted(first, timeout=args.timeout)
            day_bases[key] = {k: v for k, v in first.items() if k != "timing"}
            per_day.append({
                "day": day_key,
                "decision_key": key,
                "trigger_to_decision_ms": (first_observed - trigger_sent[day_key]) * 1000,
                "trigger_to_state_ready_ms": (first["timing"]["state_ready_monotonic"] - trigger_sent[day_key]) * 1000,
                "trigger_to_alerts_ready_ms": (first["timing"]["alerts_ready_monotonic"] - trigger_sent[day_key]) * 1000,
                "state_compute_ms": first["timing"]["state_compute_ms"],
                "alerts_compute_ms": first["timing"]["alerts_compute_ms"],
                "decision_received_to_persisted_ms": (persisted_at - first_observed) * 1000,
                "rule_version": first["rule_version"],
                "alerts": len(first["alerts"]),
                "state_label": first["state"]["label"],
                "regime_id": first["state"].get("regime_id"),
                "state_version": first["state_version"],
                "feature_seq": first["feature_seq"],
                "duplicate_triggers_deduplicated": args.triggers - 1,
            })
        rows = store.read_rows()
        if len(rows["decisions"]) != args.days or len(rows["outbox"]) != args.days:
            raise ValueError("unexpected durable decision/outbox count")
        stored_map = dict(rows["decisions"])
        outbox_map = dict(rows["outbox"])
        if set(stored_map) != set(day_bases) or outbox_map != stored_map:
            raise ValueError("persisted decision or outbox differs from published state")
        if any(json.loads(stored_map[key]) != base for key, base in day_bases.items()):
            raise ValueError("persisted decision payload mismatch")
        report["chains"] = per_day
        report["chain"] = per_day[0]
        report["persistence"] = {
            "decisions": args.days, "outbox": args.days, "database": str(root / "decisions.sqlite"),
            "days": args.days,
        }
        final_stage = {}
        await finish_chain_job(manager, job, admin, run, topic, expected_offset, final_stage)
        report["finalization"] = final_stage
        job = None
    finally:
        if listener is not None:
            listener.cancel()
            await asyncio.gather(listener, return_exceptions=True)
        if driver_pubsub is not None:
            await driver_pubsub.aclose()
        if worker is not None:
            await worker.close()
        elif store is not None:
            store.close()
        if job is not None:
            try:
                report["cleanup_savepoint"] = bool(await manager.stop(job))
            except Exception as exc:
                report["cleanup_error"] = f"{type(exc).__name__}: {exc}"
        await producer.stop()
        await admin.close()
        await redis.aclose()

def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--assets", type=int, default=3)
    parser.add_argument("--quotes", type=int, default=3)
    parser.add_argument("--days", type=int, default=1)
    parser.add_argument("--state-version", type=int, default=1)
    parser.add_argument("--triggers", type=int, default=1)
    parser.add_argument("--timeout", type=float, default=60.0)
    args = parser.parse_args()
    if (not 1 <= args.assets <= 39 or not 1 <= args.quotes <= 39 or not 1 <= args.days <= 5
            or not 1 <= args.state_version <= 1000
            or not 1 <= args.triggers <= 2 or not 1 <= args.timeout <= 120):
        parser.error("invalid chain workload")
    identifier = uuid4().hex
    root = Path(os.getenv("RESULTS_ROOT", "/results")) / f"state-chain-{identifier}"
    root.mkdir(parents=True, exist_ok=False)
    report = dict(complete=False, benchmark="FEATURE_STATE_ALERTS_CHAIN", run=identifier,
                  workload=vars(args), checkpoint_ms=5000,
                  image=os.getenv("RT_FLINK_IMAGE"),
                  driver_sha256=sha256(Path(__file__).read_bytes()).hexdigest(),
                  started_utc=datetime.now(timezone.utc).isoformat(),
                  excludes=["model_training_history_is_synthetic_and_outside_feature_throughput_scope"],
                  day=DAY.isoformat(), days=[(DAY + timedelta(days=i)).isoformat() for i in range(args.days)],
                  alert_settings=ALERT_SETTINGS)
    print(root, flush=True)
    try:
        asyncio.run(run_chain(args, report, root))
        report["complete"] = True
    except BaseException as exc:
        report["error"] = f"{type(exc).__name__}: {exc}"
        raise
    finally:
        with (root / "report.json").open("x", encoding="utf-8") as stream:
            json.dump(report, stream, indent=2, allow_nan=False, ensure_ascii=False)
        print(json.dumps({k: v for k, v in report.items() if k != "alert_settings"},
                         ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
