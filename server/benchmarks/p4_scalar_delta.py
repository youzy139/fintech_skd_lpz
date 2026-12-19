"""Private scalar audit scratch. One worker, one day, no live-model objects."""
from __future__ import annotations

from copy import copy
from math import isfinite, nan

import numpy as np
import pandas as pd

from market_core.models.features import FEATURE_COLUMNS
from market_core.models.regime import REGIME_IDENTITY

from .incremental_engine import _average


class ScalarDelta:
    """Update only changed asset contributions, but preserve scalar reduction order."""

    def __init__(self, reference, market):
        self.base = base = reference._base
        self.day = reference.day
        self.market = market
        self.session = None
        self.changed = 0
        self.available = bool(base._codes and len(base._closes) >= base._momentum
                              and len(base._returns) >= base._momentum - 1 and self.day >= base._analysis_start)
        if not self.available:
            return
        size = len(base._codes)
        self.prices = np.full(size, np.nan)
        self.trends = np.full(size, np.nan)
        self.momentum = np.full(size, np.nan)
        self.previous = np.where(base._closes[-1] > 0, base._closes[-1], np.nan)
        self.lag = base._closes[-base._momentum]
        self.expired = (base._closes[-base._volatility] if len(base._closes) >= base._volatility
                        else np.full(size, np.nan))
        self.returns = np.empty((base._momentum, size))
        if base._momentum > 1:
            self.returns[:-1] = list(base._returns)[1 - base._momentum:]
        self.upper = np.triu_indices(size, k=1)

    def latest(self, values):
        if not self.available:
            return None
        # Values include missing and revised observations. Compare binary64 bits
        # so that -0.0 and +0.0 are never treated as interchangeable.
        base = self.base
        prices = np.array([values.get(code, nan) for code in base._codes], dtype=float)
        changed = np.flatnonzero(prices.view(np.uint64) != self.prices.view(np.uint64))
        with np.errstate(divide="ignore", invalid="ignore"):
            for i in changed:
                # Restore the compensated mean immediately before today's price.
                mean = copy(base._means[i]).append(float(prices[i]), float(self.expired[i]))
                self.trends[i] = prices[i] / mean - 1
                self.momentum[i] = prices[i] / self.lag[i] - 1
            # Keep the same NumPy log lane layout and pandas missing-pair policy.
            self.returns[-1] = np.log(np.where(prices > 0, prices, np.nan) / self.previous)
        self.prices = prices
        self.changed += len(changed)
        market, momentum = _average(self.returns[-1]), _average(self.momentum)
        if not isfinite(market) or not isfinite(momentum):
            return None
        self.market[-1] = market
        volatility, valid = self._rolling()
        if not valid.size or not isfinite(volatility):
            return None
        return dict(market_return=market, volatility=volatility, momentum=momentum,
                    correlation=valid.mean(), trend=_average(self.trends),
                    sample_count=int(np.count_nonzero(~np.isnan(self.returns[-1]))))

    def _rolling(self):
        volatility = pd.Series(self.market).rolling(self.base._volatility).std().iat[-1] * np.sqrt(252)
        corr = pd.DataFrame(self.returns).corr(min_periods=20).to_numpy()[self.upper]
        return volatility, corr[np.isfinite(corr)]

    def bind(self, session):
        """The domain fitted and aligned on history only. Retain no prediction."""
        self.session = session
        self.input = np.empty((1, len(FEATURE_COLUMNS)))
        self.frame = pd.DataFrame(self.input, columns=FEATURE_COLUMNS, copy=False)

    def _project(self):
        scaler, pca, _ = self.session.fitted
        scaled = scaler.transform(self.frame)
        return scaled, pca.transform(scaled)

    def predict(self, row):
        """An independent one-row transform; never send a batch to PCA."""
        session = self.session
        _, _, cluster = session.fitted
        self.input[0] = [row[key] for key in FEATURE_COLUMNS]
        scaled, reduced = self._project()
        distances = np.linalg.norm(reduced - cluster.cluster_centers_, axis=1)
        k = int(np.argmin(distances))
        identity = int(session.regime_ids[k]) if session.regime_ids is not None else k
        weights = np.exp(-(distances ** 2) / 2)
        features = {key: float(value) for key, value in row.items()}
        contributions = [dict(feature=name, value=features[name], standardized=float(scaled[0, i]))
                         for i, name in enumerate(FEATURE_COLUMNS)]
        contributions.sort(key=lambda x: abs(x["standardized"]), reverse=True)
        stamp = session.trained_through
        state = dict(date=self.day.isoformat(), cluster=k,
                     label=session.model._label(identity, session.centers[k]),
                     confidence=float(weights[k] / weights.sum()), model_version=f"walk-forward-{stamp:%Y%m%d}",
                     trained_through=stamp.strftime("%Y-%m-%d"), features=features, contributions=contributions)
        if session.model.regime_identity == REGIME_IDENTITY:
            state.update(regime_id=identity, regime_identity=REGIME_IDENTITY,
                         model_version=f"walk-forward-aligned-v1-{stamp:%Y%m%d}")
        return state
