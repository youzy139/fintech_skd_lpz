from __future__ import annotations

from dataclasses import asdict, replace
from math import isnan

import numpy as np
import pandas as pd
import pytest

from benchmarks.incremental_engine import make_incremental
from benchmarks.p4_audit_math import _Pairs, _Variance
from benchmarks.p4_audit_process import ScalarAudit, _verify_delta
from benchmarks.p4_scalar import CachedScalar
from benchmarks.preview_engine import PreviewEngine
from benchmarks.preview_result_service import final_digest
from benchmarks.preview_stream import _encode
from market_core.models.regime import LEGACY_IDENTITY, REGIME_IDENTITY
from test_incremental_engine import SETTINGS, _catalog
from test_p4_audit_process import workload
from test_preview_batch import _snapshots
from test_replay import ALERT_SETTINGS


@pytest.mark.parametrize("window", [1, 2, 20, 61])
def test_variance_restores_both_compensations_and_evicts_only_once(window):
    history = np.random.default_rng(127).normal(size=2025)
    history[8:20] = np.nan
    history[77:200] = 2.5
    history[402] = np.inf
    for stop in (0, 1, 19, 20, 101, 195, 205, 420, 2025):
        prefix = _Variance(history[:stop], window)
        for value in (2.5, 0., -.0, np.nan, np.inf, -np.inf, -0.012, 2.5):
            actual = prefix.annualized(value)
            prices = pd.Series(np.append(history[:stop], value))
            expected = prices.rolling(window).std().iat[-1] * np.sqrt(252.)
            if isnan(expected):
                assert isnan(actual)
            else:
                assert actual.hex() == float(expected).hex()


@pytest.mark.parametrize("columns", [1, 2, 31])
def test_pairwise_missing_uses_exact_pandas_orientation_and_reduction_order(columns):
    rng = np.random.default_rng(9)
    history = rng.normal(size=(59, columns))
    history[rng.random(history.shape) < .05] = np.nan
    history[3, 0] = np.inf
    if columns > 2:
        history[:, 2] = .125
    upper = np.triu_indices(columns, k=1)
    for stop in (0, 1, 19, 20, 24, 59):
        prefix = _Pairs(history[:stop], upper)
        for row in (np.full(columns, np.nan), history[3], rng.normal(size=columns),
                    np.full(columns, .125), history[3]):
            matrix = np.vstack((history[:stop], row))
            expected = pd.DataFrame(matrix).corr(min_periods=20).to_numpy()[upper]
            assert prefix.valid(row).tobytes() == expected[np.isfinite(expected)].tobytes()


@pytest.mark.parametrize("identity", [REGIME_IDENTITY, LEGACY_IDENTITY])
def test_each_snapshot_matches_scalar_bytes_through_refits_and_reversions(identity):
    catalog = _catalog()
    days = catalog.dates[155:169]
    base = make_incremental(catalog.build_engine(
        dict(SETTINGS, regime_identity=identity), ALERT_SETTINGS, days[0]))
    refits = alerts = 0
    for day in days:
        control = PreviewEngine(base, day)
        audit = CachedScalar(PreviewEngine(base, day), incremental=True, prefix=True)
        batch = catalog.read(day)
        snapshots = list(_snapshots(batch))
        for sample in [*snapshots, *reversed(snapshots)]:
            actual = audit.preview(sample)
            expected = control.preview(sample)
            assert _encode(asdict(replace(actual, replay_time=expected.replay_time))) == _encode(asdict(expected))
            assert actual.state["trained_through"] < str(day)
            alerts += len(actual.alerts)
            actual.state["confidence"] = -1.
        assert audit.cached_rows == len(snapshots) * 2
        assert not audit.fallback_rows
        np.testing.assert_equal(audit.market[:-1], base._market)
        if audit.reference._model._train is not None:
            assert audit.reference._model._train.index.max().date() < day
            refits += 1
        base.advance(batch)
    assert alerts and refits


def test_bad_inputs_fail_and_empty_features_fall_back_without_reusing_state(monkeypatch):
    catalog = _catalog()
    day = catalog.dates[150]
    base = make_incremental(catalog.build_engine(SETTINGS, ALERT_SETTINGS, day))
    engine = PreviewEngine(base, day)
    audit = CachedScalar(engine, incremental=True, prefix=True)
    batch = catalog.read(day)
    original = audit.preview(batch)
    only_yield = replace(batch, observations=tuple(o for o in batch.observations if o.code == "Y"))
    assert not audit.preview(only_yield).state and audit.fallback_rows == 1
    obs = batch.observations[0]
    for invalid in ((), (obs, obs), (replace(obs, event_date=catalog.dates[149]),),
                    (replace(obs, value=np.inf),), (replace(obs, value=np.nan),)):
        with pytest.raises(ValueError):
            audit.preview(replace(batch, observations=invalid))
    assert replace(audit.preview(batch), replay_time=original.replay_time) == original
    with pytest.raises(ValueError, match="requires"):
        CachedScalar(engine, prefix=True)
    monkeypatch.setattr(pd, "__version__", "other")
    with pytest.raises(ValueError, match="revalidate"):
        CachedScalar(engine, incremental=True, prefix=True)


def test_prefix_worker_recomputes_every_prior_row_when_restarted(monkeypatch):
    engine, seed, quotes, facts = workload(103)
    monkeypatch.setenv("MARKETLENS_P4_AUDIT_MATH", "prefix")
    with pytest.raises(ValueError, match="requires"):
        ScalarAudit(engine, seed, 103, cached=True)
    for limit in (100, 103):
        with ScalarAudit(engine, seed, limit, cached=True, incremental=True) as worker:
            for i in range(limit):
                worker.submit(quotes[i], facts[i])
                if i + 1 in (100, limit):
                    assert worker.confirm_page(final_digest(facts[:i + 1])) == i + 1
            proof = worker.finish(final_digest(facts[:limit]))
        assert proof["math"] == "prefix" and proof["cached_rows"] == limit and proof["exitcode"] == 0
        assert proof["digest"] == final_digest(facts[:limit])
    facts[1]["state"]["confidence"] = float(np.nextafter(facts[1]["state"]["confidence"], 2.))
    with pytest.raises(ValueError, match="failed after 1 rows"):
        with ScalarAudit(engine, seed, 103, cached=True, incremental=True) as worker:
            for i in range(100):
                worker.submit(quotes[i], facts[i])
            worker.confirm_page(final_digest(facts[:100]))
    assert worker.checked == 0 and not worker.finished
    assert engine._model._train is None


@pytest.mark.parametrize("problem", ["revision", "source_digest", "input_offset", "order", "duplicate"])
def test_prefix_pairing_fails_closed(problem):
    engine, seed, quotes, facts = workload(5)
    if problem == "order":
        facts[1], facts[2] = facts[2], facts[1]
    elif problem == "duplicate":
        facts[2] = facts[1]
    else:
        facts[2][problem] = 0
    verifier = CachedScalar(engine, incremental=True, prefix=True)
    with pytest.raises(ValueError, match="persisted quote"):
        _verify_delta(verifier, seed, zip(quotes, facts, strict=True))
