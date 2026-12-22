from __future__ import annotations

from dataclasses import asdict
from datetime import timedelta
from copy import copy
import json

from market_core.models.alerts import generate_latest_alerts
from server.app.services.hot_state import HotStateEngine, HotStateRuntime, DecisionStore, canonical
from server.benchmarks.hot_state_chain import (
    ALERT_SETTINGS,
    DAY,
    SyntheticStateEngine,
    trigger_payload,
)


def _engine_and_trigger(version: int = 1, day=DAY):
    base = SyntheticStateEngine(DAY)
    engine = HotStateEngine(base.features.copy(), copy(base.session), list(base.states),
                            ALERT_SETTINGS)
    trigger = trigger_payload("a" * 32, day, version, 3)
    trigger["features"] = {
        "market_return": 0.02, "volatility": 0.8, "momentum": 0.08,
        "trend": 0.02, "correlation": 0.7, "sample_count": 3,
    }
    return engine, trigger


def test_hot_state_engine_uses_formal_history_and_deduplicates():
    engine, trigger = _engine_and_trigger()
    prefix = list(engine.states)
    result = engine.apply(trigger)
    assert result["duplicate"] is False
    assert result["state"]["date"] == DAY.isoformat()
    assert result["state"]["regime_identity"] == "centroid-alignment-v1"
    expected = [asdict(item) for item in generate_latest_alerts(
        [*prefix, result["state"]],
        ALERT_SETTINGS["volatility_quantile"], ALERT_SETTINGS["correlation_quantile"],
        ALERT_SETTINGS["minimum_history"], ALERT_SETTINGS["regime_change_enabled"],
        rule_version=result["rule_version"],
    )]
    assert result["alerts"] == expected
    length = len(engine.features)
    duplicate = engine.apply(trigger)
    assert duplicate["duplicate"] is True
    assert duplicate["state"] == result["state"]
    assert len(engine.features) == length
    next_day = DAY + timedelta(days=1)
    next_trigger = trigger_payload("a" * 32, next_day, 1, 3)
    next_trigger["features"] = trigger["features"]
    second = engine.apply(next_trigger)
    assert second["state"]["date"] == next_day.isoformat()
    assert len(engine.features) == length + 1


def test_hot_state_leader_lock_allows_one_worker_and_releases_token(tmp_path):
    class FakeLeaderRedis:
        def __init__(self):
            self.values = {}
            self.published = []

        def publish(self, channel, raw):
            self.published.append((channel, raw))

        def set(self, key, value, nx=False, px=None):
            if nx and key in self.values:
                return False
            self.values[key] = value
            return True

        def eval(self, script, numkeys, key, token, *args):
            if "pexpire" in script:
                return int(self.values.get(key) == token)
            if "del" in script:
                if self.values.get(key) == token:
                    del self.values[key]
                    return 1
                return 0
            return 0

        def close(self):
            pass

    fake = FakeLeaderRedis()
    first_engine, _ = _engine_and_trigger()
    second_engine, _ = _engine_and_trigger()
    first = HotStateRuntime(None, engine=first_engine, store=DecisionStore(tmp_path / "a.sqlite"), redis_client=fake)
    second = HotStateRuntime(None, engine=second_engine, store=DecisionStore(tmp_path / "b.sqlite"), redis_client=fake)
    try:
        first.leader_election = second.leader_election = True
        assert first._acquire_leadership() is True
        assert second._acquire_leadership() is False
        assert first._renew_leadership() is True
        first._release_leadership()
        assert second._acquire_leadership() is True
    finally:
        first.leader_election = False
        second.leader_election = False
        first.close()
        second.close()


def test_hot_state_runtime_publishes_and_persists_only_one_outbox(tmp_path):
    class FakeRedis:
        def __init__(self):
            self.published = []

        def publish(self, channel, raw):
            self.published.append((channel, raw))

    engine, trigger = _engine_and_trigger()
    store = DecisionStore(tmp_path / "hot.sqlite")
    fake = FakeRedis()
    runtime = HotStateRuntime(None, engine=engine, store=store, redis_client=fake)
    try:
        first = runtime.handle_trigger(canonical(trigger))
        second = runtime.handle_trigger(canonical(trigger))
        assert first["timing"]["duplicated"] is False
        assert second["timing"]["duplicated"] is True
        assert len(fake.published) == 2
        assert fake.published[0][0].endswith(":state-decisions")
        key = DecisionStore.key(first)
        assert store.wait_for(key, timeout=5) > 0
        rows = store.read_rows()
        assert len(rows["decisions"]) == 1 and len(rows["outbox"]) == 1
        assert json.loads(rows["decisions"][0][1]) == {k: v for k, v in first.items() if k != "timing"}
        assert runtime.decisions(10) == [json.loads(rows["decisions"][0][1])]
        assert runtime.status()["handled"] == 2
    finally:
        runtime.close()
