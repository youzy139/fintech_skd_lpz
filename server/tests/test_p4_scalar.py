from dataclasses import asdict, replace
import json
import os

import numpy as np
import pandas as pd
import pytest

from benchmarks.incremental_engine import make_incremental
from benchmarks.p4_audit_process import ScalarAudit, _verify_delta
from benchmarks.p4_scalar import CachedScalar
from benchmarks.preview_engine import PreviewEngine
from benchmarks.preview_result_service import final_digest
from market_core.domain.replay import ReplayDayInput
from market_core.models.regime import LEGACY_IDENTITY, REGIME_IDENTITY
from test_incremental_engine import SETTINGS, _catalog
from test_p4_audit_process import workload
from test_preview_batch import _snapshots
from test_replay import ALERT_SETTINGS


def _canonical(result):
    return json.dumps(asdict(replace(result, replay_time="")), sort_keys=True).encode()


@pytest.mark.parametrize("identity", [LEGACY_IDENTITY, REGIME_IDENTITY])
@pytest.mark.parametrize("incremental", [False, True])
def test_scalar_audit_matches_original_across_revisions_missing_prices_and_refits(identity, incremental):
    catalog = _catalog()
    days = catalog.dates[155:169]
    base = make_incremental(catalog.build_engine(
        dict(SETTINGS, regime_identity=identity), ALERT_SETTINGS, days[0]))
    refits = hits = alerts = 0
    for day in days:
        batch = catalog.read(day)
        control = PreviewEngine(base, day)
        cached = CachedScalar(PreviewEngine(base, day), incremental=incremental)
        history = cached.reference._base
        before = history.model_session.last_index
        inputs = list(_snapshots(batch))
        for snap in inputs + inputs[::-1]:
            expected = control.preview(snap)
            actual = cached.preview(snap)
            assert _canonical(expected) == _canonical(actual)
            assert actual.state["trained_through"] < day.isoformat()
            alerts += len(actual.alerts)
        hits += cached.cached_rows
        assert cached.cached_rows + cached.fallback_rows == 2 * len(inputs)
        if cached.reference._model._train is not None:
            refits += 1
            assert cached.reference._model._train.index.max().date() < day
        assert before == history.model_session.last_index
        pd.testing.assert_frame_equal(base.features, history.features, check_exact=True)
        np.testing.assert_equal(cached.market[:-1], base._market)
        base.advance(batch)
    assert hits and refits and alerts


def test_audit_cutoffs_only_run_once_and_are_bound_to_the_prefix(monkeypatch):
    catalog = _catalog()
    day = catalog.dates[151]
    history = make_incremental(catalog.build_engine(SETTINGS, ALERT_SETTINGS, day))
    quantile, calls = pd.Series.quantile, []

    def count(series, level):
        calls.append((series.name, len(series)))
        return quantile(series, level)

    monkeypatch.setattr(pd.Series, "quantile", count)
    cached = CachedScalar(PreviewEngine(history, day))
    for snap in _snapshots(catalog.read(day)):
        cached.preview(snap)
    prefix = cached.alerts[0]
    assert calls == [("volatility", len(history.states)), ("correlation", len(history.states))]
    with pytest.raises(ValueError, match="prefix"):
        prefix.iloc[:-1]
    with pytest.raises(ValueError, match="quantile"):
        prefix["volatility"].quantile(.01)
    reference = PreviewEngine(history, day)
    reference._base.states[-1]["date"] = day.isoformat()
    with pytest.raises(ValueError, match="future"):
        CachedScalar(reference)


@pytest.mark.parametrize("incremental", [False, True])
def test_audit_fallback_does_not_reuse_a_previous_result(incremental):
    catalog = _catalog()
    day = catalog.dates[150]
    base = make_incremental(catalog.build_engine(SETTINGS, ALERT_SETTINGS, day))
    cached = CachedScalar(PreviewEngine(base, day), incremental=incremental)
    batch = catalog.read(day)
    obs = batch.observations[0]
    expected = cached.preview(batch)
    no_prices = ReplayDayInput(day, tuple(o for o in batch.observations if o.code == "Y"))
    assert not cached.preview(no_prices).state
    assert cached.fallback_rows == 1
    for invalid in (catalog.read(catalog.dates[151]), ReplayDayInput(day, ()), ReplayDayInput(day, (obs, obs)),
                    ReplayDayInput(day, (replace(obs, value=float("nan")),)),
                    ReplayDayInput(day, (replace(obs, code="?"),))):
        with pytest.raises(ValueError):
            cached.preview(invalid)
    assert _canonical(cached.preview(batch)) == _canonical(expected)
    assert cached.cached_rows == 2


@pytest.mark.parametrize("incremental", [False, True])
def test_scalar_process_rechecks_prefix_from_scratch_on_takeover(incremental):
    engine, seed, quotes, facts = workload(103)
    with pytest.raises(ValueError, match="policy"):
        ScalarAudit(engine, seed, 1, cached=1)
    for n in (100, 103):
        with ScalarAudit(engine, seed, n, cached=True, incremental=incremental) as worker:
            for i, (q, f) in enumerate(zip(quotes[:n], facts[:n], strict=True), 1):
                worker.submit(q, f)
                if i == 100 or i == n:
                    assert worker.confirm_page(final_digest(facts[:i])) == i
            proof = worker.finish(final_digest(facts[:n]))
        assert proof["pid"] != os.getpid() and proof["exitcode"] == 0 and proof["cached"]
        assert proof["cached_rows"] == n and proof["fallback_rows"] == 0
        assert proof["incremental"] is incremental
    assert engine._model._train is None


@pytest.mark.parametrize("field", ["features", "state", "alerts"])
@pytest.mark.parametrize("incremental", [False, True])
def test_cached_process_rejects_modified_facts_with_matching_digest(field, incremental):
    engine, seed, quotes, facts = workload(4)
    if field == "alerts":
        facts[-1]["alerts"].append({})
    elif field == "features":
        facts[-1]["features"]["market_return"] += .01
    else:
        facts[-1]["state"]["confidence"] += .01
    with pytest.raises(ValueError, match="failed after 3 rows"):
        with ScalarAudit(engine, seed, len(quotes), cached=True, incremental=incremental) as worker:
            for q, fact in zip(quotes, facts, strict=True):
                worker.submit(q, fact)
            worker.confirm_page(final_digest(facts))
    assert worker.checked == 0 and not worker.finished


def test_delta_updates_only_changed_prices_and_never_reuses_a_prediction():
    catalog = _catalog()
    day = catalog.dates[150]
    base = make_incremental(catalog.build_engine(SETTINGS, ALERT_SETTINGS, day))
    audit = CachedScalar(PreviewEngine(base, day), incremental=True)
    batch = catalog.read(day)
    control = PreviewEngine(base, day)
    first = audit.preview(batch)
    count = audit.delta.changed
    assert count == len(base._codes)
    first.state["confidence"] = -1
    assert _canonical(audit.preview(batch)) == _canonical(control.preview(batch))
    assert audit.delta.changed == count
    obs = batch.observations
    for value in (1.23, -0., 0., -13.1):
        revision = replace(batch, observations=(replace(obs[0], value=value), *obs[1:]))
        assert _canonical(audit.preview(revision)) == _canonical(control.preview(revision))
        count += 1
        assert audit.delta.changed == count
    assert audit.delta.session is not None


def test_delta_policy_requires_a_boolean_and_cache():
    engine, seed, _, _ = workload(4)
    for cached, incremental in ((False, True), (True, 1), (False, None)):
        with pytest.raises(ValueError, match="policy"):
            ScalarAudit(engine, seed, 1, cached=cached, incremental=incremental)


@pytest.mark.parametrize("fault", ["confidence", "feature", "source", "offset"])
def test_delta_rejects_a_single_bit_or_wrong_source(fault):
    engine, seed, quotes, facts = workload(4)
    last = facts[-1]
    if fault == "confidence":
        state = last["state"]
        state["confidence"] = float(np.nextafter(state["confidence"], 2.))
    elif fault == "feature":
        features = last["state"]["features"]
        features["momentum"] = float(np.nextafter(features["momentum"], 2.))
    elif fault == "source":
        last["source_digest"] = "b" * 64
    else:
        last["input_offset"] += 1
    with pytest.raises(ValueError, match="persisted"):
        _verify_delta(CachedScalar(engine, incremental=True), seed, zip(quotes, facts, strict=True))
