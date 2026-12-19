"""Independent, single-snapshot P4 audit with a private pre-day prefix.

The cache holds only history and leased worker scratch space. A new scalar
prediction and domain alert check are required for every accepted quote.
"""
from __future__ import annotations

from copy import copy
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from math import isfinite

import numpy as np
import pandas as pd

from market_core.domain.replay import ReplayDayInput, ReplayDayResult
from market_core.models.alerts import _alert_inputs, _generate_state_alerts
from market_core.models.features import FEATURE_COLUMNS

from .preview_engine import PreviewEngine


class _MarketWindow(np.ndarray):
    """One writable slot after the frozen returns; never shorten the variance history."""

    def append(self, market: float) -> None:
        self[-1] = market


@dataclass(frozen=True)
class _Cutoff:
    level: float
    threshold: float

    def quantile(self, level: float) -> float:
        if self.level != level:
            raise ValueError("audit quantile changed")
        return self.threshold


class _AlertPrefix:
    """Expose only the pre-day history slice used by the domain rules."""

    def __init__(self, frame, rules):
        self.size = len(frame)
        self.columns = {}
        if self.size >= rules["minimum_history"]:
            for key in ("volatility", "correlation"):
                level = rules[key + "_quantile"]
                self.columns[key] = _Cutoff(level, float(frame[key].quantile(level)))

    @property
    def iloc(self):
        return self

    def __getitem__(self, key):
        if isinstance(key, slice):
            if key != slice(None, self.size):
                raise ValueError("audit prefix changed")
            return self
        return self.columns[key]

    def __len__(self):
        return self.size


class CachedScalar:
    """Owned by one audit worker. No hot model outputs or fitted intraday state."""

    def __init__(self, reference: PreviewEngine, *, incremental=False, prefix=False):
        if type(prefix) is not bool or prefix and not incremental:
            raise ValueError("prefix math requires incremental audit")
        self.reference = reference
        self.day = reference.day
        self.cached_rows = self.fallback_rows = 0
        base = reference._base
        if (base._cutoff is not None and base._cutoff >= self.day
                or base.last_event_date is not None and base.last_event_date >= self.day
                or len(base.features) and base.features.index.max().date() >= self.day
                or any(row["date"] >= self.day.isoformat() for row in base.states)):
            raise ValueError("future scalar audit prefix")
        frame, settings, version = _alert_inputs(
            base.states, base.alert_settings["volatility_quantile"],
            base.alert_settings["correlation_quantile"], 60, True, None)
        self.alerts = _AlertPrefix(frame, settings), settings, version
        self.market = np.empty(len(base._market) + 1, dtype=float).view(_MarketWindow)
        self.market[:-1] = base._market
        self.frame = None
        self.delta = None
        if prefix:
            from .p4_audit_math import PrefixDelta
            self.delta = PrefixDelta(reference, self.market)
        elif incremental:
            from .p4_scalar_delta import ScalarDelta
            self.delta = ScalarDelta(reference, self.market)

    def _features(self, values):
        base = self.reference._base
        # A snapshot always branches from yesterday. _latest only appends
        # today's market return to the scratch tail before rolling the series.
        cursor = copy(base)
        cursor._means = [copy(m) for m in base._means]
        cursor._closes = base._closes.copy()
        cursor._returns = base._returns.copy()
        cursor._market = self.market
        return cursor._latest(self.day, values)

    def preview(self, batch: ReplayDayInput) -> ReplayDayResult:
        base = self.reference._base
        if batch.event_date != self.day or not batch.observations:
            raise ValueError("expected a nonempty audit snapshot of the preview day")
        values = {}
        for obs in batch.observations:
            if (obs.event_date != self.day or obs.code not in base._pending
                    or obs.code in values or not isfinite(obs.value)):
                raise ValueError("invalid scalar audit observation")
            values[obs.code] = obs.value
        row = self._features(values) if self.delta is None else self.delta.latest(values)
        if (not row or base._first is None or len(base.features) < self.reference._model.minimum_history
                or not all(isfinite(v) for v in row.values())):
            self.fallback_rows += 1
            return self.reference.preview(batch)

        if self.delta is not None and self.delta.session is not None:
            state = self.delta.predict(row)
        else:
            state = self._predict(row, base)
        if not state or state["trained_through"] >= self.day.isoformat():
            raise ValueError("invalid audit training horizon")
        alerts = _generate_state_alerts([*base.states, state], len(base.states), *self.alerts)
        self.cached_rows += 1
        return ReplayDayResult(
            event_time=self.day.isoformat(), replay_time=datetime.now(timezone.utc).isoformat(),
            input_start=base._first.isoformat(), input_end=self.day.isoformat(),
            input_records=len(values), observed_assets=tuple(sorted(values)),
            features={k: float(v) for k, v in row.items()}, state=state,
            alerts=tuple(asdict(a) for a in alerts), model_version=state["model_version"],
        )

    def _predict(self, row, base):
        # Keep the original mixed dtypes. Only the final observation changes;
        # the training slice is strictly before it, even on a refit day.
        if self.frame is None:
            today = pd.DataFrame([row], index=pd.DatetimeIndex([self.day], name="date"),
                                 columns=FEATURE_COLUMNS + ["trend", "sample_count"])
            self.frame = pd.concat([base.features, today])
        else:
            self.frame.iloc[-1] = [row[key] for key in self.frame.columns]
        session = copy(base.model_session)
        session.model = self.reference._model
        state = session.predict_latest(self.frame)
        if self.delta is not None and state and state["trained_through"] < self.day.isoformat():
            self.delta.bind(session)
            self.frame = None
        return state
