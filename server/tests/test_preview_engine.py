from __future__ import annotations

from copy import deepcopy
from dataclasses import replace

import pandas as pd
import pytest

from benchmarks.incremental_engine import make_incremental
from benchmarks.preview_engine import PreviewEngine
from market_core.domain.replay import ReplayDayInput
from market_core.models.replay import HistoricalMarketReplay
from test_incremental_engine import SETTINGS, _catalog
from test_replay import ALERT_SETTINGS


def _setup():
    catalog = _catalog()
    day = catalog.dates[150]
    prefix = HistoricalMarketReplay(catalog.series, SETTINGS, ALERT_SETTINGS, day)
    return catalog, make_incremental(prefix)


def test_cached_same_day_quotes_match_deep_copy_through_refits_and_gaps():
    catalog, closed = _setup()
    control = deepcopy(closed)
    hits = []
    for day in catalog.dates[150:166]:
        source = catalog.read(day)
        first, *rest = source.observations
        cache = PreviewEngine(closed, day)
        def batch(value):
            return ReplayDayInput(day, (replace(first, value=value), *rest))

        for snapshot in (ReplayDayInput(day, (first,)), batch(-13.1), batch(0.0), source):
            expected = deepcopy(control).advance(snapshot)
            result = cache.preview(snapshot)
            assert replace(result, replay_time=expected.replay_time) == expected
        hits.append(cache.fit_hits)
        expected = control.advance(source)
        assert replace(closed.advance(source), replay_time=expected.replay_time) == expected
        assert replace(cache.preview(source), replay_time=expected.replay_time) == expected
    assert 0 in hits and max(hits) == 3
    assert closed.states == control.states
    pd.testing.assert_frame_equal(closed.features, control.features, check_exact=True)


def test_preview_rejects_bad_inputs_and_does_not_reuse_incomplete_rows():
    catalog, closed = _setup()
    day = catalog.dates[150]
    cache = PreviewEngine(closed, day)
    source = catalog.read(day)
    first = source.observations[0]
    for snapshot in (catalog.read(catalog.dates[151]), ReplayDayInput(day, ()),
                     ReplayDayInput(day, (first, first)), ReplayDayInput(day, (replace(first, value=float("inf")),))):
        with pytest.raises(ValueError):
            cache.preview(snapshot)
    assert cache.preview(source).state
    only_rates = ReplayDayInput(day, tuple(o for o in source.observations if o.code == "Y"))
    assert cache.preview(only_rates).state is None
    assert closed.last_event_date is None
    closed.advance(source)
    with pytest.raises(ValueError):
        PreviewEngine(closed, day)
