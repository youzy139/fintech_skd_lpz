"""Isolated replay cursor for measuring the Python cross-check in the Flink benchmark."""
from __future__ import annotations

from collections import deque
from copy import deepcopy
from dataclasses import asdict
from datetime import date, datetime, timezone
import math

import numpy as np
import pandas as pd

from market_core.domain.replay import ReplayDayInput, ReplayDayResult
from market_core.models.alerts import generate_latest_alerts
from market_core.models.features import FEATURE_COLUMNS
from market_core.models.replay import HistoricalMarketReplay


class _PriceMean:
    """Keep pandas rolling-mean compensation across window boundaries."""

    def __init__(self, window):
        self.window = window
        self.total = self.add_error = self.remove_error = 0.0
        self.count = self.negative = self.repeated = 0
        self.previous = math.nan

    def append(self, price, expired):
        # Removal and insertion have independent Kahan errors in pandas 2.2.
        if math.isfinite(expired):
            self.count -= 1
            self.negative -= math.copysign(1, expired) < 0
            change = -expired - self.remove_error
            updated = self.total + change
            self.remove_error = (updated - self.total) - change
            self.total = updated
        if math.isfinite(price):
            self.count += 1
            self.negative += math.copysign(1, price) < 0
            change = price - self.add_error
            updated = self.total + change
            self.add_error = (updated - self.total) - change
            self.total = updated
            self.repeated = self.repeated + 1 if self.previous == price else 1
            self.previous = price
        if self.count != self.window:
            return math.nan
        if self.repeated >= self.window:
            return price
        if (self.negative == 0 and self.total < 0) or (self.negative == self.count and self.total > 0):
            return 0.0
        return self.total / self.count


def _average(values):
    return float(np.nanmean(values)) if not np.isnan(values).all() else math.nan


class _IncrementalReplay:
    def __init__(self, engine):
        self.model_settings = dict(engine.model_settings)
        self.alert_settings = dict(engine.alert_settings)
        self.model_session = deepcopy(engine.model_session)
        self.features = engine.features.copy()
        self.states = deepcopy(engine.states)
        self.last_event_date = engine.last_event_date
        self._history = deepcopy(engine.history)
        self._pending = {item.meta.code: [] for item in self._history}
        spans = [item.frame["date"] for item in self._history if not item.frame.empty]
        self._first = min((s.min().date() for s in spans), default=None)
        self._cutoff = max((s.max().date() for s in spans), default=None)
        self._analysis_start = date.fromisoformat(self.model_settings["analysis_start"])
        self._volatility = self.model_settings["volatility_window"]
        self._momentum = self.model_settings["momentum_window"]
        self._codes = tuple(engine._close.columns)
        self._means = [_PriceMean(self._volatility) for _ in self._codes]
        self._closes = deque(maxlen=max(self._momentum, self._volatility))
        self._returns = deque(engine._returns.tail(self._momentum).to_numpy(copy=True), maxlen=self._momentum)
        self._market = engine._returns.mean(axis=1, skipna=True).tolist()
        for row in engine._close.to_numpy():
            self._append_prices(row.copy())

    @property
    def history(self):
        # Only shadow initialization or an explicit inspection needs per-asset frames.
        for asset in self._history:
            rows = self._pending[asset.meta.code]
            if rows:
                extra = pd.DataFrame(rows, columns=["date", "value"])
                asset.frame = pd.concat([asset.frame, extra], ignore_index=True)
                rows.clear()
        return self._history

    def _append_prices(self, prices):
        expired = (self._closes[-self._volatility] if len(self._closes) >= self._volatility
                   else [math.nan] * len(self._codes))
        means = [m.append(float(p), float(old)) for m, p, old in zip(self._means, prices, expired)]
        self._closes.append(prices)
        return means

    def _latest(self, day, values):
        if not any(code in values for code in self._codes):
            return None
        prices = np.array([values.get(code, math.nan) for code in self._codes], dtype=float)
        previous = self._closes[-1] if self._closes else np.full_like(prices, math.nan)
        lag = self._closes[-self._momentum] if len(self._closes) >= self._momentum else None
        means = self._append_prices(prices)
        with np.errstate(divide="ignore", invalid="ignore"):
            returns = np.log(np.where(prices > 0, prices, np.nan) / np.where(previous > 0, previous, np.nan))
            momentum = _average(prices / lag - 1) if lag is not None else math.nan
            trend = _average(prices / means - 1)
        self._returns.append(returns)
        market = _average(returns)
        self._market.append(market)
        if day < self._analysis_start or math.isnan(momentum) or math.isnan(market):
            return None
        # Retain the full scalar series for pandas' compensated variance. Truncation
        # here can change the last few bits of a later model training example.
        volatility = pd.Series(self._market).rolling(self._volatility).std().iat[-1] * np.sqrt(252)
        corr = pd.DataFrame(np.stack(self._returns)).corr(min_periods=20).to_numpy()
        upper = corr[np.triu_indices_from(corr, k=1)]
        valid = upper[np.isfinite(upper)]
        if not valid.size or np.isnan(volatility):
            return None
        return dict(market_return=market, volatility=volatility, momentum=momentum,
                    correlation=valid.mean(), trend=trend, sample_count=int(np.count_nonzero(~np.isnan(returns))))

    def advance(self, batch: ReplayDayInput) -> ReplayDayResult:
        day = batch.event_date
        previous = self.last_event_date or self._cutoff
        if previous is not None and day <= previous:
            raise ValueError("回放输入必须按事件日期递增")
        values = {}
        for obs in batch.observations:
            if obs.event_date != day:
                raise ValueError("输入批次包含其他事件日期的数据")
            if obs.code not in self._pending:
                raise ValueError(f"未知资产 {obs.code}")
            if obs.code in values:
                raise ValueError(f"资产 {obs.code} 在 {day} 存在重复输入")
            values[obs.code] = obs.value
        if self._first is None:
            if not values:
                raise ValueError("missing initial observations")
            self._first = day
        stamp = pd.Timestamp(day)
        for code, value in values.items():
            self._pending[code].append((stamp, value))
        self.last_event_date = day
        row = self._latest(day, values)
        state = None
        alerts = ()
        if row is not None:
            latest = pd.DataFrame([row], index=pd.DatetimeIndex([day], name="date"),
                                  columns=FEATURE_COLUMNS + ["trend", "sample_count"])
            self.features = pd.concat([self.features, latest])
            state = self.model_session.predict_latest(self.features)
            if state is not None:
                self.states.append(state)
                alerts = tuple(asdict(a) for a in generate_latest_alerts(
                    self.states, self.alert_settings["volatility_quantile"], self.alert_settings["correlation_quantile"]
                ))
        return ReplayDayResult(
            event_time=day.isoformat(), replay_time=datetime.now(timezone.utc).isoformat(),
            input_start=self._first.isoformat(), input_end=day.isoformat(),
            input_records=len(values), observed_assets=tuple(sorted(values)),
            features={k: float(v) for k, v in (row or {}).items()}, state=state, alerts=alerts,
            model_version=state["model_version"] if state else "walk-forward-warm-up",
        )


def make_incremental(engine: HistoricalMarketReplay) -> _IncrementalReplay:
    """Fork a private benchmark cursor using only the source engine's observed prefix."""
    return _IncrementalReplay(engine)
