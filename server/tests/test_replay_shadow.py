from __future__ import annotations

from datetime import date
import json
from types import SimpleNamespace

import pandas as pd
import pytest

from app.services.flink import FlinkReplayPipeline
from app.services.replay_shadow import ReplayFeatureShadow
from market_core.domain.events import MarketDayEvent
from market_core.domain.replay import AssetObservation, ReplayDayInput


def shadow_engine():
    def series(code, field):
        frame = pd.DataFrame({"date": pd.date_range("2020-01-01", periods=70), "value": range(70)})
        return SimpleNamespace(frame=frame, meta=SimpleNamespace(code=code, field=field))

    return SimpleNamespace(history=[series("A", "close"), series("B", "yield")],
                           model_settings=dict(analysis_start="2020-01-01", volatility_window=20, momentum_window=60))


def event(stamp, code="A"):
    batch = ReplayDayInput(stamp, (AssetObservation(code, stamp, 90.0),))
    return MarketDayEvent.from_batch("s", "r", batch)


def test_shadow_only_uses_prior_price_dates_and_current_day_is_not_forward_filled():
    first = date(2020, 3, 5)
    shadow = ReplayFeatureShadow(shadow_engine(), first)
    payload = {}
    shadow.attach(event(first), payload)
    context = json.loads(payload["shadow_context"])
    assert context["codes"] == ["A"]
    assert len(context["history"]) == 60
    assert context["history"][-1] == {"date": "2020-03-04", "prices": {"A": 63}}
    shadow.attach(event(date(2020, 3, 6), "B"), payload)
    shadow.attach(event(date(2020, 3, 7)), payload)
    assert json.loads(payload["shadow_context"])["history"][-1] == {"date": "2020-03-05", "prices": {"A": 90}}
    with pytest.raises(ValueError, match="precede"):
        shadow.attach(event(first), payload)


COLUMNS = dict(market_return=0.01, momentum=0.3, trend=0.4, correlation=0.5, volatility=0.2, sample_count=20)


@pytest.mark.parametrize(("actual", "status"), [
    (dict(COLUMNS), "matched"), (dict(COLUMNS, trend=0.4 + 1e-13), "matched"),
    (dict(COLUMNS, momentum=0.5), "mismatch"), (dict(COLUMNS, sample_count=20.0000000000001), "mismatch"),
    (dict(COLUMNS, correlation=float("nan")), "invalid"), (dict(COLUMNS, trend=True), "invalid"),
    (dict(COLUMNS, extra=1), "invalid"), (None, "unavailable"), ({}, "mismatch"),
])
def test_comparison_never_replaces_model_values(actual, status):
    expected = dict(COLUMNS)
    shadow = ReplayFeatureShadow(shadow_engine(), date(2020, 3, 5))
    assert shadow.compare(expected, actual, "2020-03-05")["status"] == status
    assert expected == COLUMNS


def test_warmup_and_unavailable_results_are_not_matches():
    engine = shadow_engine()
    shadow = ReplayFeatureShadow(engine, date(2020, 3, 5))
    assert shadow.compare({}, {}, "2020-03-05")["status"] == "no_close"
    assert shadow.compare({}, COLUMNS, "2020-03-05")["status"] == "mismatch"
    assert shadow.compare({}, dict(COLUMNS, momentum=None), "2020-03-05")["status"] == "warmup"
    engine.model_settings["momentum_window"] = 22
    shadow = ReplayFeatureShadow(engine, date(2020, 3, 5))
    payload = {}
    shadow.attach(event(date(2020, 3, 5)), payload)
    assert not payload and shadow.compare(COLUMNS, COLUMNS, "2020-03-05")["status"] == "unsupported"


def test_flink_opt_in_preserves_original_payload_and_reads_pending_message():
    settings = dict(rest_url="http://jobmanager:8081", output_topic="out", late_topic="late",
                    checkpoint_interval_ms=5000, checkpoint_dir="dir")
    kafka = dict(topic="out", produce_topic="in", bootstrap_servers="kafka")
    day = date(2020, 3, 5)
    item = event(day)
    for enabled in (False, True):
        pipe = FlinkReplayPipeline("s", (day,), None, kafka, {**settings, "replay_shadow": enabled})
        assert ("--replayFeatureShadow" in pipe.jobs._program_args("s", "r", kafka)) is enabled
        if enabled:
            pipe.shadow = ReplayFeatureShadow(shadow_engine(), day)
        data = json.loads(pipe._input_value(item))
        assert bool(data["payload"].pop("shadow_context", None)) is enabled
        assert data == item.to_dict()
        if enabled:
            message = SimpleNamespace(value=json.dumps({"shadow_features": COLUMNS}).encode())
            pipe.pending[item.event_id] = message
            result = SimpleNamespace(features=COLUMNS, event_time=day.isoformat())
            assert pipe.compare_shadow(item.to_batch(), result)["status"] == "matched"
            assert pipe.pending[item.event_id] is message
