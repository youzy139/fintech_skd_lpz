from copy import deepcopy
from dataclasses import asdict, replace
import json

import numpy as np
import pandas as pd
import pytest

from benchmarks.incremental_engine import make_incremental
from benchmarks.preview_batch import BatchPreview
from benchmarks.preview_engine import PreviewEngine
from benchmarks.preview_vector import VectorPreview, _RollingMeans
from market_core.domain.replay import ReplayDayInput
from market_core.models.regime import LEGACY_IDENTITY, REGIME_IDENTITY
from test_incremental_engine import SETTINGS, _catalog
from test_preview_batch import _snapshots
from test_replay import ALERT_SETTINGS


def _canonical(result):
    # Compare signed zeros, integer vs float and every business field. Only the
    # local wall-clock timestamp differs. Missing synthetic trend may be NaN.
    return json.dumps(asdict(replace(result, replay_time="")), sort_keys=True).encode()


@pytest.mark.parametrize("identity", [LEGACY_IDENTITY, REGIME_IDENTITY])
def test_vector_matches_scalar_and_batch_across_days_refits_and_revisions(identity):
    catalog = _catalog()
    days = catalog.dates[155:169]
    closed = make_incremental(catalog.build_engine(
        dict(SETTINGS, regime_identity=identity), ALERT_SETTINGS, days[0]))
    alerts, refits = set(), 0
    for day in days:
        batch = catalog.read(day)
        inputs = list(_snapshots(batch))
        reference = PreviewEngine(closed, day)
        normal = BatchPreview(PreviewEngine(closed, day))
        vector = VectorPreview(PreviewEngine(closed, day))
        prefix = vector.engine._base
        before = deepcopy(prefix)
        actual = vector.preview_many(inputs[:2]) + vector.preview_many(inputs[2:])
        expected = normal.preview_many(inputs)
        assert not vector.fallback_count
        for source, result, control in zip(inputs, actual, expected, strict=True):
            scalar = reference.preview(source)
            assert _canonical(result) == _canonical(control) == _canonical(scalar)
            assert result.state["trained_through"] < day.isoformat()
            alerts.update(a["rule"] for a in result.alerts)
        assert [_canonical(r) for r in vector.preview_many(inputs[::-1])] == [
            _canonical(r) for r in reversed(actual)]
        assert prefix.last_event_date == before.last_event_date
        assert prefix.model_session.last_index == before.model_session.last_index
        np.testing.assert_equal(prefix._market, before._market)
        np.testing.assert_equal(np.array(prefix._returns), np.array(before._returns))
        np.testing.assert_equal(np.array(prefix._closes), np.array(before._closes))
        pd.testing.assert_frame_equal(prefix.features, before.features, check_exact=True)
        if vector.engine._model._train is not None:
            refits += 1
            assert vector.engine._model._train.index.max().date() < day
        assert _canonical(closed.advance(batch)) == _canonical(actual[-2])
    assert refits and alerts


def test_thresholds_only_calculated_for_the_preserved_prefix(monkeypatch):
    catalog = _catalog()
    day = catalog.dates[150]
    prefix = make_incremental(catalog.build_engine(SETTINGS, ALERT_SETTINGS, day))
    engine = VectorPreview(PreviewEngine(prefix, day))
    early, later, *rest = _snapshots(catalog.read(day))
    count, original = [], pd.Series.quantile

    def counted(series, probability):
        count.append((series.name, len(series)))
        return original(series, probability)

    monkeypatch.setattr(pd.Series, "quantile", counted)
    result = engine.preview_many([early, later])
    repeated = engine.preview_many(rest + [early])
    assert _canonical(result[0]) == _canonical(repeated[-1])
    assert count == [("volatility", len(prefix.states)), ("correlation", len(prefix.states))]
    history = engine._alerts[0]
    with pytest.raises(ValueError, match="history"):
        history.iloc[:-1]
    with pytest.raises(ValueError, match="quantile"):
        history["correlation"].quantile(0.3)


def test_vector_price_means_preserve_constant_negative_missing_and_signed_zero():
    catalog = _catalog()
    day = catalog.dates[151]
    prefix = make_incremental(catalog.build_engine(SETTINGS, ALERT_SETTINGS, day))
    for _ in range(prefix._volatility):
        prefix._append_prices(np.array([100.125, -4.75, -0.0]))
    prices = np.array([[100.125, -4.75, -0.0], [np.nan, 150.0, 0.0], [-1.0, np.nan, 0.5]])
    expected = np.array([deepcopy(prefix)._append_prices(row) for row in prices])
    means = _RollingMeans(prefix)
    for _ in range(2):
        values = means.append(prices)
        np.testing.assert_equal(values, expected)
        assert np.array_equal(np.signbit(values), np.signbit(expected))


def test_fallback_and_error_paths_do_not_reuse_other_snapshots():
    catalog = _catalog()
    day = catalog.dates[150]
    prefix = make_incremental(catalog.build_engine(SETTINGS, ALERT_SETTINGS, day))
    engine = VectorPreview(PreviewEngine(prefix, day))
    batch = catalog.read(day)
    quote = batch.observations[0]
    empty_close = ReplayDayInput(day, tuple(o for o in batch.observations if o.code == "Y"))
    inputs = [batch, empty_close, batch]
    assert engine.preview_many([]) == []
    results = engine.preview_many(inputs)
    assert engine.fallback_count == 1 and not results[1].state
    single, = engine.preview_many([batch])
    assert engine.fallback_count == 2
    assert _canonical(single) == _canonical(results[0]) == _canonical(results[-1])
    for invalid in (catalog.read(catalog.dates[151]), ReplayDayInput(day, ()),
                    ReplayDayInput(day, (quote, quote)), ReplayDayInput(day, (replace(quote, code="X"),)),
                    ReplayDayInput(day, (replace(quote, value=float("nan")),))):
        with pytest.raises(ValueError):
            engine.preview_many([batch, invalid])
    assert all(_canonical(r) == _canonical(single) for r in engine.preview_many([batch] * 9))


def test_vector_warmup_uses_only_scalar_no_session():
    catalog = _catalog()
    day = catalog.dates[65]
    prefix = make_incremental(catalog.build_engine(SETTINGS, ALERT_SETTINGS, day))
    engine = VectorPreview(PreviewEngine(prefix, day))
    inputs = list(_snapshots(catalog.read(day)))
    results = engine.preview_many(inputs)
    assert engine.fallback_count == len(inputs)
    assert all(not result.state and not result.alerts for result in results)
    assert engine._session is None and engine._alerts is None
