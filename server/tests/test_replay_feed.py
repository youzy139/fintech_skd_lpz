from __future__ import annotations

import asyncio
from copy import deepcopy
import json
from types import SimpleNamespace

import pytest

from app.services.flink import FlinkReplayPipeline
from app.services.replay import ReplayDataCatalog, ReplaySession
from app.services.replay_feed import advance_checked
from app.services.replay_shadow import ReplayFeatureShadow
from market_core.domain.events import MarketDayEvent
from market_core.models.replay import HistoricalMarketReplay
from test_replay import ALERT_SETTINGS, MODEL_SETTINGS, sample_series


@pytest.fixture
def prepared():
    catalog = ReplayDataCatalog(sample_series(160))
    day = catalog.dates[140]
    settings = dict(MODEL_SETTINGS, volatility_window=20, momentum_window=60)
    engine = HistoricalMarketReplay(catalog.series, settings, ALERT_SETTINGS, day)
    batch = catalog.read(day)
    reference = deepcopy(engine).advance(batch)
    actual = dict(reference.features)
    actual["sample_count"] = int(actual["sample_count"])
    return engine, batch, ReplayFeatureShadow(engine, day), actual, reference


def test_flink_row_drives_state_and_alert_input_but_does_not_change_training_history(prepared, monkeypatch):
    engine, batch, shadow, actual, reference = prepared
    actual["trend"] += 1e-14
    seen = []

    def capture(states, *args):
        seen.append(states[-1]["features"]["trend"])
        from market_core.models.alerts import generate_latest_alerts
        return generate_latest_alerts(states, *args)

    monkeypatch.setattr("app.services.replay_feed.generate_latest_alerts", capture)
    result, check = advance_checked(engine, batch, shadow, actual)
    assert check["source"] == "flink" and check["status"] == "matched"
    assert result.features["trend"] == result.state["features"]["trend"] == actual["trend"]
    assert seen == [actual["trend"]]
    assert engine.states[-1]["features"]["trend"] == reference.features["trend"] != actual["trend"]


@pytest.mark.parametrize("change", [None, {"momentum": 888}, {"market_return": float("inf")},
                                    {"trend": True}, {"sample_count": 2.0}, {"extra": 1}])
def test_fallback_uses_original_python_result_once(prepared, change):
    engine, batch, shadow, actual, reference = prepared
    count = len(engine.features)
    output, evidence = advance_checked(engine, batch, shadow, None if change is None else {**actual, **change})
    assert evidence["source"] == "python"
    assert (output.features, output.state, output.alerts) == (reference.features, reference.state, reference.alerts)
    assert len(engine.features) == count + 1


def test_unsafe_state_delta_reverts_to_canonical_model(prepared):
    engine, batch, shadow, actual, reference = prepared
    actual["market_return"] += 5e-13
    result, check = advance_checked(engine, batch, shadow, actual)
    assert check["status"] == "matched" and check["reason"] == "state_mismatch"
    assert check["source"] == "python" and result.state == reference.state


def test_alert_divergence_reverts_without_changing_reference(prepared, monkeypatch):
    engine, batch, shadow, actual, reference = prepared
    monkeypatch.setattr("app.services.replay_feed.generate_latest_alerts", lambda *args: [])
    if not reference.alerts:
        from dataclasses import dataclass

        @dataclass
        class Stub:
            rule: str = "test"

        monkeypatch.setattr("app.services.replay_feed.generate_latest_alerts", lambda *args: [Stub()])
    result, check = advance_checked(engine, batch, shadow, actual)
    assert check["reason"] == "alert_mismatch"
    assert result.alerts == reference.alerts


def test_pending_event_identity_must_match(prepared):
    _, batch, _, actual, _ = prepared
    event = MarketDayEvent.from_batch("session", "run", batch)
    pipe = FlinkReplayPipeline("session", (batch.event_date,), None, {}, {"rest_url": "http://jobmanager"})
    pipe.run_id = "run"
    message = {**event.to_dict(), "shadow_features": actual}
    for override in ({}, {"run_id": "other"}, {"session_id": "other"}, {"event_id": "wrong"},
                     {"event_time": "2030-01-01"}):
        pipe.pending[event.event_id] = SimpleNamespace(value=json.dumps({**message, **override}).encode())
        assert pipe.committed_features(event.to_batch()) == (None if override else actual)


def test_engine_failure_drains_job_preparation_before_cleanup():
    async def exercise():
        events = []

        async def prepare_job():
            await asyncio.sleep(0)
            events.append("started")

        async def compute(fn):
            raise ValueError("invalid pinned inputs")

        session = SimpleNamespace(_build_engine=lambda: None, compute=compute)
        with pytest.raises(ValueError, match="pinned"):
            await ReplaySession._prepare_feed(session, SimpleNamespace(prepare_job=prepare_job))
        assert events == ["started"]

    asyncio.run(exercise())
