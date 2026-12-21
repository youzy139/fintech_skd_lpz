from __future__ import annotations

import asyncio
from dataclasses import asdict
import json

import pytest

from market_core.models.alerts import generate_latest_alerts
from server.benchmarks.hot_state_chain import (
    ALERT_SETTINGS,
    DAY,
    DecisionStore,
    StateTriggerWorker,
    SyntheticStateEngine,
    canonical,
    decision_channel,
    trigger_channel,
    trigger_payload,
    validate_trigger,
)


def _trigger(features: dict | None = None, version: int = 1, seq: int = 3, day=DAY) -> dict:
    payload = trigger_payload("a" * 32, day, version, seq)
    payload["features"] = features or {
        "market_return": 0.02,
        "volatility": 0.8,
        "momentum": 0.08,
        "trend": 0.02,
        "correlation": 0.7,
        "sample_count": 3,
    }
    return payload


def _decision(version: int = 1, state: dict | None = None) -> dict:
    return {
        "schema_version": 1, "kind": "state_decision", "run_id": "a" * 32,
        "day": DAY.isoformat(), "state_version": version, "feature_seq": 3,
        "feature_sha256": "b" * 64, "rule_version": "rules-test",
        "state": state or {"date": DAY.isoformat(), "label": "测试状态"},
        "alerts": [],
    }


def test_synthetic_engine_runs_one_closed_window_and_deduplicates_trigger():
    engine = SyntheticStateEngine(DAY)
    prefix = list(engine.states)
    assert len(prefix) >= 61
    assert all(item["trained_through"] < DAY.isoformat() for item in prefix)
    trigger = _trigger()
    result = engine.apply(trigger)
    assert result["duplicate"] is False
    assert result["state"]["date"] == DAY.isoformat()
    assert result["state"]["regime_identity"] == "centroid-alignment-v1"
    assert result["alerts"] == [asdict(item) for item in generate_latest_alerts(
        [*prefix, result["state"]],
        ALERT_SETTINGS["volatility_quantile"],
        ALERT_SETTINGS["correlation_quantile"],
        ALERT_SETTINGS["minimum_history"],
        ALERT_SETTINGS["regime_change_enabled"],
    )]
    assert result["rule_version"].startswith("rules-")
    assert result["timing"]["state_compute_ms"] >= 0
    assert result["timing"]["alerts_compute_ms"] >= 0
    length = len(engine.features)
    duplicate = engine.apply(trigger)
    assert duplicate["duplicate"] is True
    assert duplicate["state"] == result["state"]
    assert duplicate["alerts"] == result["alerts"]
    assert len(engine.features) == length
    with pytest.raises(ValueError, match="different state version"):
        engine.apply(_trigger(version=2))
    next_day = DAY + __import__("datetime").timedelta(days=1)
    next_result = engine.apply(_trigger(day=next_day))
    assert next_result["state"]["date"] == next_day.isoformat()
    assert next_result["state"]["date"] > result["state"]["date"]
    assert engine.states[-1]["date"] == next_day.isoformat()
    assert len(engine.features) > length


def test_trigger_validation_rejects_missing_and_non_finite_features():
    valid = _trigger()
    validate_trigger(valid, "a" * 32, DAY)
    for key in ("schema_version", "run_id", "day", "kind", "state_version", "feature_seq", "features"):
        broken = dict(valid)
        broken.pop(key)
        with pytest.raises(ValueError):
            validate_trigger(broken, "a" * 32, DAY)
    bad = _trigger()
    bad["features"]["volatility"] = float("nan")
    with pytest.raises(ValueError, match="non-finite"):
        validate_trigger(bad, "a" * 32, DAY)
    bad = _trigger()
    bad["features"]["sample_count"] = "3"
    with pytest.raises(ValueError, match="sample count"):
        validate_trigger(bad, "a" * 32, DAY)


def test_decision_store_persists_once_with_outbox_and_rejects_conflicts(tmp_path):
    store = DecisionStore(tmp_path / "state.sqlite")
    try:
        decision = _decision()
        key = store.submit(decision)
        assert key == f"{'a' * 32}:{DAY.isoformat()}:1"
        persisted_at = store.wait_for(key, timeout=5)
        assert persisted_at > 0
        assert store.submit(decision) == key
        store.flush()
        rows = store.read_rows()
        assert rows["decisions"] == [(key, canonical(decision))]
        assert rows["outbox"] == [(key, canonical(decision))]
        store.submit(_decision(state={"date": DAY.isoformat(), "label": "冲突"}))
        with pytest.raises(ValueError, match="conflicting decision"):
            store.wait_for(key, timeout=5)
    finally:
        try:
            store.close()
        except Exception:
            pass


def test_worker_publishes_decision_and_deduplicates_duplicate_trigger(tmp_path):
    class FakeRedis:
        def __init__(self):
            self.published = []

        async def publish(self, channel, raw):
            self.published.append((channel, raw))

    async def run():
        store = DecisionStore(tmp_path / "worker.sqlite")
        fake = FakeRedis()
        engine = SyntheticStateEngine(DAY)
        worker = StateTriggerWorker("a" * 32, DAY, fake, store, engine)
        first = await worker.handle(canonical(_trigger()))
        second = await worker.handle(canonical(_trigger()))
        assert first["timing"]["duplicated"] is False
        assert second["timing"]["duplicated"] is True
        assert first["state"] == second["state"]
        assert first["alerts"] == second["alerts"]
        assert len(fake.published) == 2
        assert fake.published[0][0] == decision_channel("a" * 32)
        assert trigger_channel("a" * 32).endswith(":state-triggers")
        await worker.wait_persisted(first, timeout=5)
        rows = store.read_rows()
        assert len(rows["decisions"]) == 1 and len(rows["outbox"]) == 1
        assert json.loads(rows["decisions"][0][1]) == {k: v for k, v in first.items() if k != "timing"}
        store.close()

    asyncio.run(run())
