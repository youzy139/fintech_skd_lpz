from dataclasses import asdict, replace

import pytest

from app.services.replay_feed import _same
from benchmarks.incremental_engine import make_incremental
from benchmarks.preview_batch import BatchPreview
from benchmarks.preview_engine import PreviewEngine
from market_core.domain.replay import ReplayDayInput
from market_core.models.regime import LEGACY_IDENTITY, REGIME_IDENTITY
from test_incremental_engine import SETTINGS, _catalog
from test_replay import ALERT_SETTINGS


def _assert_same(actual, expected):
    assert _same(asdict(replace(actual, replay_time=expected.replay_time)), asdict(expected))


def _snapshots(batch):
    arrivals = []
    for item in batch.observations:
        arrivals.append(item)
        yield replace(batch, observations=tuple(arrivals))
    revised = replace(arrivals[0], value=arrivals[0].value * 1.03)
    yield replace(batch, observations=(revised, *arrivals[1:]))


@pytest.mark.parametrize("identity", [LEGACY_IDENTITY, REGIME_IDENTITY])
def test_batch_matches_single_through_refits_missing_closes_and_nonpositive_prices(identity):
    catalog = _catalog()
    days = catalog.dates[155:169]
    settings = dict(SETTINGS, regime_identity=identity)
    closed = make_incremental(catalog.build_engine(settings, ALERT_SETTINGS, days[0]))
    refits, alert_count = 0, 0
    for day in days:
        source = catalog.read(day)
        quotes = list(_snapshots(source))
        reference = PreviewEngine(closed, day)
        engine = PreviewEngine(closed, day)
        batcher = BatchPreview(engine)
        before = closed.last_event_date, len(closed.states), closed.model_session.last_index
        actual = batcher.preview_many(quotes[:2]) + batcher.preview_many(quotes[2:])
        assert batcher.fallback_count == 0
        for result, quote in zip(actual, quotes, strict=True):
            scalar = reference.preview(quote)
            _assert_same(result, scalar)
            # Replaying a different batch shape must preserve the Journal's exact bytes.
            assert result.state == scalar.state
            assert result.alerts == scalar.alerts
            assert result.state["trained_through"] < day.isoformat()
            assert ("regime_id" in result.state) == (identity == REGIME_IDENTITY)
            alert_count += len(result.alerts)
        assert before == (closed.last_event_date, len(closed.states), closed.model_session.last_index)
        if engine._model._train is not None:
            refits += 1
            assert engine._model._train.index.max().date() < day
            assert engine.fit_hits == 0  # A second batch reuses the aligned session directly.
        _assert_same(closed.advance(source), actual[-2])
    assert refits >= 1 and alert_count > 0


def test_batch_never_uses_later_rows_or_crosses_the_day():
    catalog = _catalog()
    day = catalog.dates[150]
    closed = make_incremental(catalog.build_engine(SETTINGS, ALERT_SETTINGS, day))
    batcher = BatchPreview(PreviewEngine(closed, day))
    early, later, *rest = _snapshots(catalog.read(day))
    expected = batcher.preview_many([early])[0]
    assert batcher.fallback_count == 1
    initial = batcher.preview_many([early, later])[0]
    _assert_same(initial, expected)
    reverse = BatchPreview(PreviewEngine(closed, day))
    _assert_same(reverse.preview_many([early, later])[0], expected)
    _assert_same(reverse.preview_many([early])[0], expected)
    assert reverse.engine.fit_hits == 1
    revised = batcher.preview_many([*rest, later, early])[-1]
    _assert_same(revised, expected)
    assert revised.observed_assets == ("A",)
    obs = early.observations[0]
    for invalid in (catalog.read(catalog.dates[151]), ReplayDayInput(day, ()),
                    ReplayDayInput(day, (obs, obs)), ReplayDayInput(day, (replace(obs, code="unknown"),)),
                    ReplayDayInput(day, (replace(obs, event_date=catalog.dates[151]),)),
                    ReplayDayInput(day, (replace(obs, value=float("inf")),))):
        with pytest.raises(ValueError):
            batcher.preview_many([early, invalid])
    _assert_same(batcher.preview_many([later, early])[-1], expected)


def test_mixed_batches_preserve_order_and_fall_back_for_missing_features():
    catalog = _catalog()
    day = catalog.dates[150]
    closed = make_incremental(catalog.build_engine(SETTINGS, ALERT_SETTINGS, day))
    reference = PreviewEngine(closed, day)
    batcher = BatchPreview(PreviewEngine(closed, day))
    batch = catalog.read(day)
    yields = tuple(o for o in batch.observations if o.code == "Y")
    inputs = [batch, ReplayDayInput(day, yields), batch]
    assert batcher.preview_many([]) == []
    results = batcher.preview_many(inputs)
    assert batcher.fallback_count == 1 and results[1].state is None
    for item, source in zip(results, inputs, strict=True):
        _assert_same(item, reference.preview(source))


def test_warmup_cannot_train_on_other_snapshots_in_the_batch():
    catalog = _catalog()
    day = catalog.dates[65]
    closed = make_incremental(catalog.build_engine(SETTINGS, ALERT_SETTINGS, day))
    batcher = BatchPreview(PreviewEngine(closed, day))
    quotes = list(_snapshots(catalog.read(day)))
    results = batcher.preview_many(quotes)
    assert batcher.fallback_count == len(quotes)
    assert all(r.state is None and not r.alerts for r in results)
