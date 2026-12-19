"""Private as-of-day moments for the independent P4 verifier.

For the pinned pandas 2.2.3 and scikit-learn 1.6.1. Preserve the scalar
operation order, including the orientation of each pair in pandas nancorr.
No value from the online model or from a prior lease is accepted here.
"""
from __future__ import annotations

from math import isfinite, nan, sqrt

import numpy as np
import pandas as pd
import sklearn

from market_core.models.features import FEATURE_COLUMNS
from .p4_scalar_delta import ScalarDelta


class _Variance:
    """Roll history once, stopping just before adding today's observation."""

    def __init__(self, history, window: int):
        if window < 1:
            raise ValueError("invalid volatility window")
        self.window = window
        n = repeated = 0
        mean = m2 = addition = removal = 0.
        prior = nan
        for i in range(len(history)):
            # Process the eviction for the NEXT day after each insertion.
            # Independent errors preserve compensation across window slides.
            value = float(history[i])
            if isfinite(value):
                n += 1
                repeated = repeated + 1 if value == prior else 1
                prior = value
                adjusted = value - addition
                delta = adjusted - mean
                before = mean - addition
                addition = (delta + mean) - adjusted
                mean += delta / n
                m2 += (value - before) * (value - mean)
            if i + 1 >= window:
                oldest = float(history[i + 1 - window])
                if isfinite(oldest):
                    n -= 1
                    if n:
                        adjusted = oldest - removal
                        delta = adjusted - mean
                        before = mean - removal
                        removal = (delta + mean) - adjusted
                        mean -= delta / n
                        m2 -= (oldest - before) * (oldest - mean)
                    else:
                        mean = m2 = 0.
        self.n, self.mean, self.m2, self.error = n, mean, m2, addition
        self.prior, self.repeated = prior, repeated

    def annualized(self, value: float) -> float:
        if self.n < 1 or self.n + 1 != self.window or not isfinite(value):
            return nan
        if self.repeated >= self.n and self.prior == value:
            return 0.
        mean = self.mean + ((value - self.error) - self.mean) / self.window
        m2 = self.m2 + (value - (self.mean - self.error)) * (value - mean)
        variance = m2 / self.n
        return 0. if variance < 0 else sqrt(variance) * sqrt(252.)


class _Pairs:
    """Pairwise-complete Welford moments, one vector lane per asset pair."""

    def __init__(self, history: np.ndarray, upper):
        # pandas fills the lower triangle first and mirrors it. Swapping
        # x and y in the cross-product can change the last bit.
        self.y, self.x = upper
        size = len(self.x)
        n, mx, my, xx, yy, xy = np.zeros((6, size))
        with np.errstate(invalid="ignore", divide="ignore", over="ignore"):
            for row in history:
                x, y = row[self.x], row[self.y]
                mask = np.isfinite(x) & np.isfinite(y)
                n += mask
                dx, dy = x - mx, y - my
                r = 1. / n
                mx[mask] += (r * dx)[mask]
                my[mask] += (r * dy)[mask]
                xx[mask] += ((x - mx) * dx)[mask]
                yy[mask] += ((y - my) * dy)[mask]
                xy[mask] += ((x - mx) * dy)[mask]
            self.frozen = self._correlations(n, xx, yy, xy)
        self.n, self.r = n, 1. / (n + 1.)
        self.mx, self.my = mx, my
        self.xx, self.yy, self.xy = xx, yy, xy

    @staticmethod
    def _correlations(n, xx, yy, xy):
        denominator = np.sqrt(xx * yy)
        return np.where((n >= 20) & (denominator != 0.), xy / denominator, nan)

    def valid(self, row: np.ndarray) -> np.ndarray:
        with np.errstate(invalid="ignore", divide="ignore", over="ignore"):
            x, y = row[self.x], row[self.y]
            dx, dy = x - self.mx, y - self.my
            rx = x - (self.mx + self.r * dx)
            ry = y - (self.my + self.r * dy)
            updated = self._correlations(self.n + 1., self.xx + rx * dx, self.yy + ry * dy,
                                         self.xy + rx * dy)
            # Missing today leaves all prior observations of this pair intact.
            result = np.where(np.isfinite(x) & np.isfinite(y), updated, self.frozen)
            return result[np.isfinite(result)]


class PrefixDelta(ScalarDelta):
    """Private, immutable prior-day statistics. Re-evaluate every revision."""

    def __init__(self, reference, market):
        if (pd.__version__, np.__version__, sklearn.__version__) != ("2.2.3", "2.2.5", "1.6.1"):
            raise ValueError("revalidate the audit math for these library versions")
        super().__init__(reference, market)
        if self.available:
            self._variance = _Variance(market[:-1], self.base._volatility)
            self._pairs = _Pairs(self.returns[:-1], self.upper)

    def _rolling(self):
        return self._variance.annualized(float(self.market[-1])), self._pairs.valid(self.returns[-1])

    def bind(self, session):
        super().bind(session)
        scaler, pca, _ = session.fitted
        if (not scaler.with_mean or not scaler.with_std or pca.whiten
                or tuple(scaler.feature_names_in_) != tuple(FEATURE_COLUMNS)):
            raise ValueError("unexpected audit projection")
        # sklearn centers AFTER the one-row product. Only this training
        # constant is reusable. Every current row gets its own projection.
        self.center = pca.mean_.reshape(1, -1) @ pca.components_.T

    def _project(self):
        scaler, pca, _ = self.session.fitted
        scaled = (self.input - scaler.mean_) / scaler.scale_
        if not np.isfinite(scaled).all():
            raise ValueError("invalid audit projection")
        return scaled, (scaled @ pca.components_.T) - self.center
