"""Isolated microbatch model. All cached statistics end before the preview day."""
from __future__ import annotations

from copy import copy
from dataclasses import dataclass
import math

import numpy as np
import pandas as pd

from .adaptive_batch import P4_BATCH_SIZES
from .preview_batch import BatchPreview
from .preview_engine import PreviewEngine


@dataclass(frozen=True)
class _Threshold:
    probability: float
    value: float

    def quantile(self, probability):
        if probability != self.probability:
            raise ValueError("alert quantile changed during preview")
        return self.value


class _AlertHistory:
    """Read-only subset of the frame interface used by the domain alert rules.

    Only the full pre-day slice may use these two thresholds. Never answer a
    shorter slice, a different quantile, or a lookup on a different history.
    """

    def __init__(self, frame, settings):
        self.size = len(frame)
        self.columns = {}
        if self.size >= settings["minimum_history"]:
            for name in ("volatility", "correlation"):
                q = settings[name + "_quantile"]
                self.columns[name] = _Threshold(q, float(frame[name].quantile(q)))

    @property
    def iloc(self):
        return self

    def __len__(self):
        return self.size

    def __getitem__(self, key):
        if isinstance(key, slice):
            if key != slice(None, self.size):
                raise ValueError("alert history changed during preview")
            return self
        return self.columns[key]


class _RollingMeans:
    """Expire yesterday's oldest close once, then append each snapshot independently."""

    def __init__(self, base):
        self.window = base._volatility
        expired = (base._closes[-self.window] if len(base._closes) >= self.window
                   else [math.nan] * len(base._codes))
        means = [copy(m) for m in base._means]
        for mean, old in zip(means, expired, strict=True):
            mean.append(math.nan, float(old))
        self.total = np.array([m.total for m in means])
        self.error = np.array([m.add_error for m in means])
        self.previous = np.array([m.previous for m in means])
        self.negative = np.array([m.negative for m in means])
        self.repeat = np.array([m.repeated + 1 >= self.window for m in means])
        self.full = np.array([m.count + 1 == self.window for m in means])

    def append(self, prices):
        # Keep _PriceMean's compensated addition, same-sign clamp and constant-price rule.
        means = (self.total + (prices - self.error)) / self.window
        negative = self.negative + np.signbit(prices)
        means[((negative == 0) & (means < 0)) | ((negative == self.window) & (means > 0))] = 0.0
        means = np.where(self.repeat & (self.previous == prices), prices, means)
        means[:, ~self.full] = np.nan
        return means


def _averages(matrix):
    active = ~np.isnan(matrix).all(axis=1)
    result = np.full(len(matrix), np.nan)
    if active.any():
        result[active] = np.nanmean(matrix[active], axis=1)
    return result


class VectorPreview(BatchPreview):
    """Own one frozen prefix per run. Keep scalar fallback and PCA reduction order."""

    def __init__(self, engine: PreviewEngine, *, batch_limit=8):
        super().__init__(engine)
        if type(batch_limit) is not int or batch_limit not in P4_BATCH_SIZES:
            raise ValueError("invalid vector batch limit")
        self.batch_limit = batch_limit
        base = engine._base
        self._means = _RollingMeans(base)
        self._prefix = np.asarray(base._market, dtype=float)
        self._previous = np.where(base._closes[-1] > 0, base._closes[-1], np.nan) if base._closes else None
        self._upper = np.triu_indices(len(base._codes), k=1)
        self._returns = np.empty((min(len(base._returns) + 1, base._momentum), len(base._codes)))
        if len(self._returns) > 1:
            self._returns[:-1] = list(base._returns)[1 - len(self._returns):]

    def _prepare_session(self, first):
        if self._session is None:
            super()._prepare_session(first)
            frame, settings, version = self._alerts
            self._alerts = _AlertHistory(frame, settings), settings, version
        return self._session

    def _volatilities(self, markets):
        # Independent columns retain the full history for pandas' compensated
        # rolling variance. A truncated prefix can change the final bits.
        table = np.empty((len(markets), len(self._prefix) + 1))
        table[:, :-1] = self._prefix
        table[:, -1] = markets
        std = pd.DataFrame(table.T).rolling(self.engine._base._volatility).std()
        return std.iloc[-1].to_numpy() * np.sqrt(252)

    def _feature_rows(self, batches):
        base = self.engine._base
        if (not base._codes or self._previous is None or len(base._closes) < base._momentum
                or self.engine.day < base._analysis_start or len(batches) > self.batch_limit):
            return super()._feature_rows(batches)
        prices = np.array([[row.get(code, math.nan) for code in base._codes]
                           for row in map(self._values, batches)], dtype=float)
        with np.errstate(divide="ignore", invalid="ignore"):
            returns = np.log(np.where(prices > 0, prices, np.nan) / self._previous)
            momentum = _averages(prices / base._closes[-base._momentum] - 1)
            trend = _averages(prices / self._means.append(prices) - 1)
        market = _averages(returns)
        volatility = self._volatilities(market)
        counts = np.count_nonzero(~np.isnan(returns), axis=1)
        rows = [None] * len(batches)
        for i in range(len(batches)):
            if any(math.isnan(x) for x in (market[i], momentum[i], volatility[i])):
                continue
            # All but the last row are immutable. Keep pandas' pairwise missing
            # value treatment and original upper-triangle summation order.
            self._returns[-1] = returns[i]
            upper = pd.DataFrame(self._returns).corr(min_periods=20).to_numpy()[self._upper]
            valid = upper[np.isfinite(upper)]
            if valid.size:
                rows[i] = dict(market_return=float(market[i]), volatility=float(volatility[i]),
                               momentum=float(momentum[i]), correlation=float(valid.mean()),
                               trend=float(trend[i]), sample_count=float(counts[i]))
        return rows
