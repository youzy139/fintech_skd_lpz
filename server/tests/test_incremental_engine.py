from copy import deepcopy
from dataclasses import replace

import numpy as np
import pandas as pd
import pytest

from app.services.replay import ReplayDataCatalog
from app.services.replay_feed import advance_checked
from app.services.replay_shadow import ReplayFeatureShadow
from benchmarks.incremental_engine import make_incremental
from market_core.domain.market import AssetSeries
from market_core.domain.replay import ReplayDayInput
from market_core.models.replay import HistoricalMarketReplay
from test_replay import ALERT_SETTINGS, MODEL_SETTINGS, sample_series


SETTINGS = dict(MODEL_SETTINGS, volatility_window=20, momentum_window=60, minimum_history=20,
                refit_interval=7, training_window=90)


def _catalog():
    a, b = sample_series(190)
    rates = AssetSeries(replace(a.meta, code="Y", field="yield"), a.frame.copy())
    # Never fill a missing close. A nonpositive price also invalidates the next return.
    other = AssetSeries(replace(a.meta, code="C"), a.frame.drop([85, 115, 159]).copy())
    random = np.random.default_rng(150)
    for asset in (a, b, other):
        asset.frame["value"] = 100 * np.exp(np.cumsum(random.normal(0, 0.01, len(asset.frame))))
    other.frame.loc[162, "value"] = -13.1
    other.frame.loc[167, "value"] = 0
    other.frame.loc[135:156, "value"] = 124.125
    return ReplayDataCatalog([a, b, other, rates])


def test_incremental_matches_daily_results_across_refits_and_missing_closes():
    catalog = _catalog()
    days = catalog.dates[155:]
    original = HistoricalMarketReplay(catalog.series, SETTINGS, ALERT_SETTINGS, days[0])
    fast = make_incremental(original)
    versions, counts, alerts = set(), set(), []
    for i, day in enumerate(days):
        batch = catalog.read(day)
        if i == 19:
            batch = replace(batch, observations=tuple(o for o in batch.observations if o.code == "Y"))
        expected = original.advance(batch)
        result = fast.advance(batch)
        assert replace(result, replay_time=expected.replay_time) == expected
        if i == 19:
            assert not result.features and not result.alerts and result.state is None
        else:
            counts.add(result.features["sample_count"])
            versions.add(result.model_version)
            assert result.state["trained_through"] < result.event_time
            alerts.extend(result.alerts)
    assert len(versions) >= 4 and counts == {2, 3} and alerts
    pd.testing.assert_frame_equal(fast.features, original.features, check_exact=True)
    for actual, expected in zip(fast.history, original.history):
        pd.testing.assert_frame_equal(actual.frame, expected.frame, check_exact=True)
    assert len(fast._closes) == len(fast._returns) == 60


def test_seed_and_training_are_private_even_after_refit_and_resume():
    catalog = _catalog()
    unchanged = _catalog()
    day = catalog.dates[150]
    source = HistoricalMarketReplay(catalog.series, SETTINGS, ALERT_SETTINGS, day)
    original = deepcopy(source)
    fast = make_incremental(source)
    for item in catalog.series:
        item.frame.loc[item.frame["date"] > pd.Timestamp(day), "value"] = 1e8
    batch = catalog.read(day)
    expected = original.advance(batch)
    assert replace(fast.advance(batch), replay_time=expected.replay_time) == expected
    assert source.last_event_date is None and len(fast.states) == len(source.states) + 1
    assert all(item.frame["date"].max().date() < day for item in source.history)
    resumed = make_incremental(original)
    for following in unchanged.dates[151:159]:
        batch = unchanged.read(following)
        expected = original.advance(batch)
        for engine in (fast, resumed):
            assert replace(engine.advance(batch), replay_time=expected.replay_time) == expected


def test_incremental_and_checked_feed_keep_canonical_history_on_fallback():
    catalog = _catalog()
    days = catalog.dates[150:160]
    original = HistoricalMarketReplay(catalog.series, SETTINGS, ALERT_SETTINGS, days[0])
    engine = make_incremental(original)
    shadow = ReplayFeatureShadow(engine, days[0], rolling=True)
    for i, day in enumerate(days):
        batch = catalog.read(day)
        expected = original.advance(batch)
        actual = {**expected.features, "sample_count": int(expected.features["sample_count"])}
        if i == 2:
            actual["sample_count"] += 1
        result, check = advance_checked(engine, batch, shadow, actual)
        assert check["source"] == ("python" if i == 2 else "flink")
        assert replace(result, replay_time=expected.replay_time) == expected
    assert engine.states == original.states


def test_rejects_invalid_day_or_asset_without_advancing():
    catalog = _catalog()
    day, following = catalog.dates[160:162]
    source = HistoricalMarketReplay(catalog.series, SETTINGS, ALERT_SETTINGS, day)
    fast = make_incremental(source)
    batch = catalog.read(day)
    obs = batch.observations[0]
    for invalid in (obs, replace(obs, code="unknown"), replace(obs, event_date=following)):
        with pytest.raises(ValueError):
            fast.advance(ReplayDayInput(day, (obs, invalid)))
        assert fast.last_event_date is None
    expected = source.advance(batch)
    assert replace(fast.advance(batch), replay_time=expected.replay_time) == expected
    for earlier in (batch, catalog.read(catalog.dates[158])):
        with pytest.raises(ValueError):
            fast.advance(earlier)


@pytest.mark.parametrize("start", [0, 19, 58])
def test_warmup_and_analysis_start_filter(start):
    catalog = _catalog()
    days = catalog.dates[start:start + 12]
    settings = dict(SETTINGS, analysis_start=catalog.dates[62].isoformat())
    original = HistoricalMarketReplay(catalog.series, settings, ALERT_SETTINGS, days[0])
    fast = make_incremental(original)
    for day in days:
        batch = catalog.read(day)
        expected = original.advance(batch)
        result = fast.advance(batch)
        assert replace(result, replay_time=expected.replay_time) == expected
        if day < catalog.dates[62]:
            assert not result.features


def test_compensated_trend_and_correlation_match_with_wide_sparse_panels():
    sample = sample_series(280)[0]
    random = np.random.default_rng(5174)
    series = []
    for code in range(20):
        frame = sample.frame.copy()
        frame["value"] = 100 * np.exp(np.cumsum(random.normal(0, 0.01, len(frame))))
        if code > 2:
            frame = frame.loc[random.random(len(frame)) > 0.05]
        series.append(AssetSeries(replace(sample.meta, code=str(code)), frame))
    catalog = ReplayDataCatalog(series)
    days = catalog.dates[-10:]
    original = HistoricalMarketReplay(series, SETTINGS, ALERT_SETTINGS, days[0])
    fast = make_incremental(original)
    for day in days:
        batch = catalog.read(day)
        expected = original.advance(batch)
        assert replace(fast.advance(batch), replay_time=expected.replay_time) == expected
