"""Batch inference for independent snapshots of one isolated preview day."""
from __future__ import annotations

from copy import copy
from dataclasses import asdict
from datetime import datetime, timezone
from math import isfinite

import numpy as np
import pandas as pd

from market_core.domain.replay import ReplayDayInput, ReplayDayResult
from market_core.models.alerts import _alert_inputs, _generate_state_alerts
from market_core.models.features import FEATURE_COLUMNS
from market_core.models.regime import REGIME_IDENTITY
from .preview_engine import PreviewEngine


class BatchPreview:
    """Single owner. Only training and alert history are shared across snapshots."""

    def __init__(self, engine: PreviewEngine):
        self.engine = engine
        self.fallback_count = 0
        self._session = None
        self._alerts = None

    def _single(self, batch):
        self.fallback_count += 1
        return self.engine.preview(batch)

    def _values(self, batch):
        if batch.event_date != self.engine.day or not batch.observations:
            raise ValueError("expected a nonempty snapshot of the preview day")
        base = self.engine._base
        values = {}
        for obs in batch.observations:
            if (obs.event_date != batch.event_date or obs.code not in base._pending
                    or obs.code in values or not isfinite(obs.value)):
                raise ValueError("invalid preview observation")
            values[obs.code] = obs.value
        return values

    def _features(self, batch):
        values = self._values(batch)
        base = self.engine._base
        # _latest mutates these rolling accumulators. Start every row at yesterday.
        cursor = copy(base)
        cursor._means = [copy(mean) for mean in base._means]
        cursor._closes = base._closes.copy()
        cursor._returns = base._returns.copy()
        cursor._market = base._market.copy()
        row = cursor._latest(batch.event_date, values)
        return {k: float(v) for k, v in row.items()} if row else None

    def _feature_rows(self, batches):
        return [self._features(batch) for batch in batches]

    def _prepare_session(self, first):
        if self._session is not None:
            return self._session
        base = self.engine._base
        session = copy(base.model_session)
        session.model = self.engine._model
        # Let the domain code perform refitting and cluster alignment once. It
        # trains strictly before today's row. No predictions enter the prefix.
        # Preserve the scalar path's integer sample count when concatenating.
        today = pd.DataFrame([dict(first, sample_count=int(first["sample_count"]))],
                             index=pd.DatetimeIndex([self.engine.day], name="date"),
                             columns=base.features.columns)
        session.predict_latest(pd.concat([base.features, today]))
        if session.trained_through.date() >= self.engine.day:
            raise ValueError("future training input")
        self._alerts = _alert_inputs(base.states, base.alert_settings["volatility_quantile"],
                                     base.alert_settings["correlation_quantile"], 60, True, None)
        self._session = session
        return session

    def _result(self, batch, row, scaled, cluster, confidence):
        base, session = self.engine._base, self._session
        aligned = session.model.regime_identity == REGIME_IDENTITY
        identity = int(session.regime_ids[cluster]) if aligned else cluster
        stamp = self.engine.day.isoformat()
        version = "walk-forward-aligned-v1-" if aligned else "walk-forward-"
        version += session.trained_through.strftime("%Y%m%d")
        contributions = sorted(
            (dict(feature=k, value=row[k], standardized=float(x)) for k, x in zip(FEATURE_COLUMNS, scaled)),
            key=lambda item: abs(item["standardized"]), reverse=True,
        )
        state = dict(date=stamp, cluster=cluster, confidence=confidence,
                     label=session.model._label(identity, session.centers[cluster]),
                     model_version=version, trained_through=session.trained_through.date().isoformat(),
                     features=row.copy(), contributions=contributions)
        if aligned:
            state.update(regime_id=identity, regime_identity=REGIME_IDENTITY)
        alerts = _generate_state_alerts([*base.states, state], len(base.states), *self._alerts)
        return ReplayDayResult(
            event_time=stamp, replay_time=datetime.now(timezone.utc).isoformat(),
            input_start=base._first.isoformat(), input_end=stamp, input_records=len(batch.observations),
            observed_assets=tuple(sorted(o.code for o in batch.observations)),
            features=row, state=state, alerts=tuple(asdict(a) for a in alerts), model_version=version,
        )

    def preview_many(self, batches: list[ReplayDayInput]) -> list[ReplayDayResult]:
        base = self.engine._base
        if len(batches) < 2 or len(base.features) < self.engine._model.minimum_history:
            return [self._single(batch) for batch in batches]
        rows = self._feature_rows(batches)
        indices = [i for i, row in enumerate(rows) if row and all(isfinite(v) for v in row.values())]
        if len(indices) < 2:
            return [self._single(batch) for batch in batches]
        session = self._prepare_session(rows[indices[0]])
        scaler, pca, clusters = session.fitted
        scaled = scaler.transform(pd.DataFrame([rows[i] for i in indices], columns=FEATURE_COLUMNS))
        results = {}
        # A matrix product on a variable number of rows can round differently from
        # the one-row domain path. Preserve its reduction order for byte-stable retries.
        for i, vector in zip(indices, np.ascontiguousarray(scaled), strict=True):
            reduced = pca.transform(vector.reshape(1, -1))
            distances = np.linalg.norm(reduced - clusters.cluster_centers_, axis=1)
            cluster = int(np.argmin(distances))
            weights = np.exp(-(distances ** 2) / 2)
            total = weights.sum()
            if (not isfinite(total) or total <= 0 or
                    np.count_nonzero(np.isclose(distances, distances[cluster], atol=1e-12, rtol=1e-12)) != 1):
                continue
            results[i] = self._result(batches[i], rows[i], vector, cluster, float(weights[cluster] / total))
        return [results[i] if i in results else self._single(batch) for i, batch in enumerate(batches)]
