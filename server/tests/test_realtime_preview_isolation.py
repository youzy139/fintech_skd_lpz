"""Design feasibility only: synthetic quote arrivals, actual model, no production feed."""
from __future__ import annotations

from copy import deepcopy
from dataclasses import replace

import pandas as pd

from benchmarks.incremental_engine import make_incremental
from benchmarks.realtime_contract import BatchAssembly, BatchKey, Quote
from market_core.domain.replay import AssetObservation, ReplayDayInput
from market_core.models.replay import HistoricalMarketReplay
from test_incremental_engine import SETTINGS, _catalog
from test_replay import ALERT_SETTINGS


def _previews(closed, day):
    # This fixture has no access to the day's final batch. Each arrival replaces
    # that asset in the visible snapshot, never a row in the closed prefix.
    key = BatchKey("session", "run", "contract", 0, day)
    arrivals = BatchAssembly(key, ("A", "B", "C", "Y"), 1, max_records=3)
    for offset, quote in enumerate((Quote("A", 1, 102.5), Quote("B", 1, 95.0), Quote("A", 2, 107.0))):
        arrivals.append(key, 0, offset, quote, as_of_us=offset)
        private = deepcopy(closed)
        yield private.advance(arrivals.snapshot())


def test_partial_quotes_replace_one_asset_and_never_import_unseen_closes():
    catalog = _catalog()
    day = catalog.dates[150]
    prefix = HistoricalMarketReplay(catalog.series, SETTINGS, ALERT_SETTINGS, day)
    closed = make_incremental(prefix)
    first, both, revised = _previews(closed, day)
    assert first.observed_assets == ("A",) and first.features["sample_count"] == 1
    assert both.observed_assets == revised.observed_assets == ("A", "B")
    assert both.input_records == revised.input_records == 2
    assert both.features["market_return"] != revised.features["market_return"]

    # Independent daily reference sees only the last A and the already received B.
    expected = prefix.advance(ReplayDayInput(day, (AssetObservation("A", day, 107.0),
                                                  AssetObservation("B", day, 95.0))))
    assert replace(revised, replay_time=expected.replay_time) == expected
    assert closed.last_event_date is None
    assert all(asset.frame["date"].max().date() < day for asset in closed.history)
    assert {o.code for o in catalog.read(day).observations} > set(revised.observed_assets)


def test_discarded_previews_leave_every_official_close_unchanged_across_refits():
    catalog = _catalog()
    days = catalog.dates[150:166]
    baseline = HistoricalMarketReplay(catalog.series, SETTINGS, ALERT_SETTINGS, days[0])
    closed = make_incremental(baseline)
    without_previews = make_incremental(baseline)
    versions = set()
    for day in days:
        before = closed.last_event_date, closed.model_session.last_index, len(closed.states)
        previews = list(_previews(closed, day))
        assert (closed.last_event_date, closed.model_session.last_index, len(closed.states)) == before
        # Only now does the full daily batch become available to either path.
        batch = catalog.read(day)
        expected = baseline.advance(batch)
        control = without_previews.advance(batch)
        actual = closed.advance(batch)
        assert replace(actual, replay_time=control.replay_time) == control
        assert replace(actual, replay_time=expected.replay_time) == expected
        cutoff = actual.state["trained_through"]
        assert cutoff < day.isoformat()
        assert all(view.state["trained_through"] == cutoff for view in previews)
        versions.add(actual.model_version)
    assert len(versions) >= 2
    assert closed.states == baseline.states
    pd.testing.assert_frame_equal(closed.features, without_previews.features, check_exact=True)
    # pandas infers BusinessDay only on the full daily path. Compare every date
    # and value, excluding only the inferred frequency across implementations.
    pd.testing.assert_frame_equal(closed.features, baseline.features, check_exact=True, check_freq=False)
    for actual, expected in zip(closed.history, baseline.history, strict=True):
        pd.testing.assert_frame_equal(actual.frame, expected.frame, check_exact=True)
