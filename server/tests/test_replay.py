from __future__ import annotations

from dataclasses import asdict
from datetime import date
import json
from pathlib import Path
from types import SimpleNamespace
import time

import numpy as np
import pandas as pd
import pytest
from fastapi.testclient import TestClient

from app.main import create_app
from app.services.replay import ReplayDataCatalog
from market_core.domain.market import AssetMeta, AssetSeries
from market_core.domain.replay import AssetObservation, ReplayClock, ReplayDayInput
from market_core.models.alerts import generate_alerts
from market_core.models.features import build_market_features, build_price_panels
from market_core.models.regime import WalkForwardRegimeModel
from market_core.models.replay import HistoricalMarketReplay


MODEL_SETTINGS = {
    "analysis_start": "2024-01-01",
    "minimum_history": 5,
    "training_window": 10,
    "refit_interval": 3,
    "volatility_window": 3,
    "momentum_window": 20,
    "cluster_count": 2,
    "random_seed": 42,
}
ALERT_SETTINGS = {"volatility_quantile": 0.9, "correlation_quantile": 0.9}


def sample_series(days: int = 80) -> list[AssetSeries]:
    dates = pd.bdate_range("2024-01-01", periods=days)
    result = []
    for code, values in (("A", np.linspace(100, 150, days) + np.sin(np.arange(days))), ("B", np.linspace(80, 110, days) + np.cos(np.arange(days)))):
        meta = AssetMeta("测试", code, code, "close", "测试", dates[0].date(), dates[-1].date(), days, Path(f"{code}.csv"))
        result.append(AssetSeries(meta, pd.DataFrame({"date": dates, "value": values})))
    return result


def test_clock_controls_and_rejects_invalid_transitions():
    clock = ReplayClock((date(2024, 1, 1), date(2024, 1, 2)))
    with pytest.raises(ValueError):
        clock.pause()
    clock.start()
    clock.pause()
    assert clock.status == "paused"
    with pytest.raises(ValueError):
        clock.advance()
    clock.resume()
    clock.set_speed(5)
    assert clock.advance() == date(2024, 1, 1)
    assert clock.current_date == date(2024, 1, 1)
    assert clock.advance() == date(2024, 1, 2)
    assert clock.status == "running"
    clock.complete()
    assert clock.status == "completed"
    clock.restart()
    assert clock.status == "pending"
    assert clock.position == 0
    with pytest.raises(ValueError):
        ReplayClock((date(2024, 1, 1),), speed=3)


def test_daily_input_uses_only_the_requested_event_date():
    catalog = ReplayDataCatalog(sample_series())
    day = catalog.dates[30]
    batch = catalog.read(day)
    assert batch.observations
    assert {item.event_date for item in batch.observations} == {day}
    assert {item.code for item in batch.observations} == {"A", "B"}
    assert catalog.read(date(2024, 1, 6)).observations == ()


def test_replay_matches_full_walk_forward_without_future_data():
    series = sample_series()
    catalog = ReplayDataCatalog(series)
    days = catalog.dates_between(catalog.dates[45], catalog.dates[49])
    engine = HistoricalMarketReplay(series, MODEL_SETTINGS, ALERT_SETTINGS, days[0])
    actual = []
    for day in days:
        result = engine.advance(catalog.read(day))
        expected_alerts = generate_alerts(engine.states, 0.9, 0.9)
        assert list(result.alerts) == [asdict(item) for item in expected_alerts if item.date == day.isoformat()]
        actual.append(result)

    full_features = build_market_features(series, 3, 20, "2024-01-01")
    model = WalkForwardRegimeModel(5, 10, 3, 2, 42)
    expected = {item["date"]: item for item in model.predict(full_features)}
    for result in actual:
        assert result.input_end == result.event_time
        assert result.state == expected[result.event_time]
        assert result.state["trained_through"] < result.event_time


def test_cached_panels_do_not_create_price_rows_for_yield_only_days():
    series = sample_series()
    yield_series = AssetSeries(
        AssetMeta("测试", "Y", "Y", "yield", "测试", date(2024, 1, 1), date(2024, 4, 1), 80, Path("Y.csv")),
        pd.DataFrame({"date": pd.bdate_range("2024-01-01", periods=80), "value": np.linspace(2, 3, 80)}),
    )
    series.append(yield_series)
    catalog = ReplayDataCatalog(series)
    days = catalog.dates[45:48]
    engine = HistoricalMarketReplay(series, MODEL_SETTINGS, ALERT_SETTINGS, days[0])
    first = engine.advance(catalog.read(days[0]))
    yield_only = engine.advance(ReplayDayInput(days[1], (AssetObservation("Y", days[1], 2.5),)))
    third = engine.advance(catalog.read(days[2]))

    full = WalkForwardRegimeModel(5, 10, 3, 2, 42).predict(build_market_features(series, 3, 20, "2024-01-01"))
    expected = {item["date"]: item for item in full}
    assert first.state == expected[first.event_time]
    assert yield_only.features == {} and yield_only.state is None
    assert yield_only.alerts == ()

    expected_close, _ = build_price_panels(engine.history)
    pd.testing.assert_frame_equal(engine._close, expected_close, check_exact=True, check_freq=False)
    expected_features = build_market_features(engine.history, 3, 20, "2024-01-01", third.event_time)
    assert third.features == {name: float(value) for name, value in expected_features.iloc[0].items()}
    assert third.state is not None


def test_extending_future_records_does_not_change_replayed_day():
    series = sample_series()
    truncated = [AssetSeries(item.meta, item.frame.iloc[:46].copy()) for item in series]
    day = ReplayDataCatalog(series).dates[45]
    full_engine = HistoricalMarketReplay(series, MODEL_SETTINGS, ALERT_SETTINGS, day)
    short_engine = HistoricalMarketReplay(truncated, MODEL_SETTINGS, ALERT_SETTINGS, day)
    full = asdict(full_engine.advance(ReplayDataCatalog(series).read(day)))
    short = asdict(short_engine.advance(ReplayDataCatalog(truncated).read(day)))
    full.pop("replay_time")
    short.pop("replay_time")
    assert full == short


def test_prewarm_cache_reuses_history_but_clones_all_session_state(monkeypatch):
    series = sample_series()
    catalog = ReplayDataCatalog(series)
    day = catalog.dates[45]
    expected_engine = HistoricalMarketReplay(series, MODEL_SETTINGS, ALERT_SETTINGS, day)
    expected = asdict(expected_engine.advance(catalog.read(day)))
    expected.pop("replay_time")
    calls = 0
    original_init = HistoricalMarketReplay.__init__

    def counted_init(self, *args, **kwargs):
        nonlocal calls
        calls += 1
        original_init(self, *args, **kwargs)

    monkeypatch.setattr(HistoricalMarketReplay, "__init__", counted_init)
    first = catalog.build_engine(MODEL_SETTINGS, ALERT_SETTINGS, day)
    second = catalog.build_engine(dict(reversed(list(MODEL_SETTINGS.items()))), ALERT_SETTINGS, day)
    assert calls == 1
    assert first is not second
    assert first.history[0] is not second.history[0]
    assert first.history[0].frame is not second.history[0].frame
    assert first.features is not second.features
    assert first._close is not second._close and first._returns is not second._returns
    assert first.states is not second.states
    assert first.model_session is not second.model_session
    assert first.model_session.fitted is not second.model_session.fitted
    assert first.model_session.fitted[0] is not second.model_session.fitted[0]
    feature_days = len(first.features)
    state_days = len(first.states)

    for engine in (first, second):
        actual = asdict(engine.advance(catalog.read(day)))
        actual.pop("replay_time")
        assert actual == expected

    third = catalog.build_engine(MODEL_SETTINGS, ALERT_SETTINGS, day)
    assert calls == 1
    assert third.last_event_date is None
    assert len(third.features) == feature_days
    assert len(third.states) == state_days
    assert len(catalog.prewarm_cache) == 1


def test_prewarm_cache_key_excludes_future_but_tracks_history_and_parameters():
    series = sample_series()
    catalog = ReplayDataCatalog(series, prewarm_cache_capacity=8)
    day = catalog.dates[45]
    catalog.build_engine(MODEL_SETTINGS, ALERT_SETTINGS, day)
    catalog.build_engine(MODEL_SETTINGS, ALERT_SETTINGS, day)
    assert len(catalog.prewarm_cache) == 1

    catalog.build_engine({**MODEL_SETTINGS, "random_seed": 43}, ALERT_SETTINGS, day)
    catalog.build_engine(MODEL_SETTINGS, {**ALERT_SETTINGS, "volatility_quantile": 0.8}, day)
    catalog.build_engine(MODEL_SETTINGS, ALERT_SETTINGS, catalog.dates[46])
    assert len(catalog.prewarm_cache) == 4

    series[0].frame.loc[60, "value"] += 100
    catalog.build_engine(MODEL_SETTINGS, ALERT_SETTINGS, day)
    assert len(catalog.prewarm_cache) == 4

    series[0].frame.loc[20, "value"] += 1
    catalog.input_versions.clear()
    catalog.build_engine(MODEL_SETTINGS, ALERT_SETTINGS, day)
    assert len(catalog.prewarm_cache) == 5


def test_prewarm_cache_is_bounded_and_requires_positive_capacity():
    with pytest.raises(ValueError, match="缓存容量"):
        ReplayDataCatalog(sample_series(), prewarm_cache_capacity=0)
    catalog = ReplayDataCatalog(sample_series(), prewarm_cache_capacity=1)
    catalog.build_engine(MODEL_SETTINGS, ALERT_SETTINGS, catalog.dates[45])
    first_key = next(iter(catalog.prewarm_cache))
    catalog.build_engine(MODEL_SETTINGS, ALERT_SETTINGS, catalog.dates[46])
    assert len(catalog.prewarm_cache) == 1
    assert first_key not in catalog.prewarm_cache


def test_replay_rest_websocket_pause_resume_and_reconnect():
    series = sample_series()
    catalog = ReplayDataCatalog(series)
    start = catalog.dates[45].isoformat()
    end = catalog.dates[47].isoformat()
    with TestClient(create_app(SimpleNamespace(series=series), initialize=False)) as http:
        assert http.get("/api/replay/calendar").json()["suggested_end"] == catalog.dates[-1].isoformat()
        created = http.post("/api/replay/sessions", json={"start_date": start, "end_date": end, "speed": 10})
        assert created.status_code == 201
        session_id = created.json()["id"]
        with http.websocket_connect(f"/ws/replay/{session_id}") as websocket:
            assert websocket.receive_json()["type"] == "replay_snapshot"
            assert http.post(f"/api/replay/sessions/{session_id}/start").json()["status"] == "running"
            assert websocket.receive_json()["type"] == "replay_status"
            while True:
                day = websocket.receive_json()
                if day["type"] == "replay_day":
                    break
            assert day["sequence"] == 1
            assert day["result"]["input_end"] == day["result"]["event_time"]
            paused = http.post(f"/api/replay/sessions/{session_id}/pause").json()
            assert paused["status"] == "paused"
            position = paused["processed_days"]
            time.sleep(0.08)
            assert http.get(f"/api/replay/sessions/{session_id}").json()["processed_days"] == position
            assert http.post(f"/api/replay/sessions/{session_id}/speed", json={"speed": 2}).json()["speed"] == 2
            assert http.post(f"/api/replay/sessions/{session_id}/resume").json()["status"] == "running"
            while True:
                message = websocket.receive_json()
                if message["type"] == "replay_day" and message["session"]["status"] == "completed":
                    break
        current = http.get("/api/replay/sessions/current").json()
        assert current["status"] == "completed"
        assert current["processed_days"] == 3
        assert current["latest_result"]["event_time"] == end
        with http.websocket_connect(f"/ws/replay/{session_id}") as websocket:
            snapshot = websocket.receive_json()
            assert snapshot["session"]["latest_result"]["event_time"] == end
        assert http.post(f"/api/replay/sessions/{session_id}/restart").json()["processed_days"] == 0
        assert http.post(f"/api/replay/sessions/{session_id}/pause").json()["status"] == "paused"
        assert http.get("/api/replay/sessions/missing").status_code == 404
        assert http.post("/api/replay/sessions", json={"start_date": end, "end_date": start}).status_code == 422


def test_single_day_completion_always_includes_the_daily_result():
    series = sample_series()
    day = ReplayDataCatalog(series).dates[45].isoformat()
    with TestClient(create_app(SimpleNamespace(series=series), initialize=False)) as http:
        session = http.post("/api/replay/sessions", json={"start_date": day, "end_date": day, "speed": 10}).json()
        session_id = session["id"]
        http.post(f"/api/replay/sessions/{session_id}/start")
        for _ in range(100):
            current = http.get(f"/api/replay/sessions/{session_id}").json()
            if current["status"] == "completed":
                break
            time.sleep(0.02)
        assert current["status"] == "completed"
        assert current["latest_result"] is not None
        assert current["latest_result"]["event_time"] == day
        assert current["run_id"]
        timing = current["timing"]
        assert timing["processed_days"] == 1
        assert timing["engine_start_ms"] >= 0
        assert timing["pipeline_start_ms"] >= 0
        assert timing["last_day"]["event_date"] == day
        assert timing["last_day"]["input_ms"] >= 0
        assert timing["last_day"]["model_ms"] >= 0
        assert timing["last_day"]["ack_ms"] >= 0
        assert timing["last_day"]["total_ms"] >= timing["last_day"]["model_ms"]


def test_early_history_non_finite_values_are_null_across_replay_transports(monkeypatch):
    series = sample_series(80)
    catalog = ReplayDataCatalog(series)
    original_advance = HistoricalMarketReplay.advance

    def advance_with_incomplete_windows(self, batch):
        result = original_advance(self, batch)
        if result.features:
            result.features["momentum"] = float("nan")
            result.features["correlation"] = float("inf")
        return result

    monkeypatch.setattr(HistoricalMarketReplay, "advance", advance_with_incomplete_windows)
    start = catalog.dates[65].isoformat()
    end = catalog.dates[67].isoformat()
    with TestClient(create_app(SimpleNamespace(series=series), initialize=False)) as http:
        created = http.post("/api/replay/sessions", json={"start_date": start, "end_date": end, "speed": 10}).json()
        session_id = created["id"]
        with http.websocket_connect(f"/ws/replay/{session_id}") as websocket:
            assert websocket.receive_json()["type"] == "replay_snapshot"
            started = http.post(f"/api/replay/sessions/{session_id}/start")
            assert started.status_code == 200
            json.dumps(started.json(), allow_nan=False)
            while True:
                day = websocket.receive_json()
                if day["type"] == "replay_error":
                    raise AssertionError(day["session"]["error"])
                if day["type"] == "replay_day" and "momentum" in day["result"]["features"]:
                    break
            json.dumps(day, allow_nan=False)
            assert day["result"]["state"] is None
            assert day["result"]["features"]["momentum"] is None
            assert day["result"]["features"]["correlation"] is None
            assert day["result"]["features"]["sample_count"] == 2

            paused = http.post(f"/api/replay/sessions/{session_id}/pause")
            assert paused.status_code == 200
            assert paused.json()["status"] == "paused"
            json.dumps(paused.json(), allow_nan=False)

        current = http.get("/api/replay/sessions/current")
        detail = http.get(f"/api/replay/sessions/{session_id}")
        results = http.get(f"/api/replay/sessions/{session_id}/results?after=0&limit=100")
        for response in (current, detail, results):
            assert response.status_code == 200
            json.dumps(response.json(), allow_nan=False)
        latest = results.json()["results"][-1]["result"]
        assert latest["features"]["momentum"] is None
        assert latest["features"]["correlation"] is None
        assert latest["state"] is None
