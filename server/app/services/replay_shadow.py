"""Prepare historical close panels and validate committed Flink features."""
from __future__ import annotations

from collections import deque
from datetime import date
import json
import math

from market_core.domain.events import MarketDayEvent
from market_core.models.features import FEATURE_COLUMNS, build_price_panels


class ReplayFeatureShadow:
    def __init__(self, engine, first: date, rolling: bool = False):
        self.rolling = rolling
        self.previous = None
        settings = engine.model_settings
        self.supported = settings["volatility_window"] == 20 and settings["momentum_window"] == 60
        self.start = date.fromisoformat(settings["analysis_start"])
        close, _ = build_price_panels(engine.history)
        self.codes = tuple(close.columns)
        self.history = deque(maxlen=60)
        for stamp, row in close.loc[close.index.date < first].tail(60).iterrows():
            self.history.append({"date": stamp.date().isoformat(), "prices": row.dropna().to_dict()})

    def attach(self, event: MarketDayEvent, payload: dict) -> None:
        if not self.supported:
            return
        stamp = event.event_date.isoformat()
        if (self.previous and self.previous >= stamp) or (self.history and self.history[-1]["date"] >= stamp):
            raise ValueError("Shadow history must precede the current day")
        if self.rolling and self.previous:
            # Link every event, including dates without closes. A missing window
            # must never silently shorten the rolling price history.
            data = {"rolling": 1, "previous": self.previous}
        else:
            data = {"codes": self.codes, "history": list(self.history)}
            if self.rolling:
                data["rolling"] = 1
        context = json.dumps(data, separators=(",", ":"), allow_nan=False)
        # Bound the optional part well below the standard Kafka record limit.
        if len(context) <= 256_000:
            payload["shadow_context"] = context
        if self.rolling:
            self.previous = stamp
            return
        prices = {o.code: o.value for o in event.observations if o.code in self.codes}
        if prices:
            self.history.append({"date": stamp, "prices": prices})

    def compare(self, expected: dict, actual, stamp: str) -> dict:
        if not self.supported:
            return {"status": "unsupported"}
        if not isinstance(actual, dict):
            return {"status": "unavailable"}
        if not actual:
            return {"status": "mismatch" if expected else "no_close"}
        names = {*FEATURE_COLUMNS, "trend", "sample_count"}
        if set(actual) != names or any(v is not None and
                (type(v) not in (int, float) or not math.isfinite(v)) for v in actual.values()):
            return {"status": "invalid"}
        if not expected:
            warmup = stamp < self.start.isoformat() or any(actual[k] is None for k in FEATURE_COLUMNS)
            return {"status": "warmup" if warmup else "mismatch"}
        if set(expected) != names:
            return {"status": "mismatch"}
        errors, failed = [], []
        for name in sorted(names):
            left, right = expected[name], actual[name]
            if left is None or math.isnan(left):
                if right is not None:
                    failed.append(name)
            elif right is None or not math.isfinite(left):
                failed.append(name)
            else:
                error = abs(left - right)
                errors.append(error)
                if error > (0 if name == "sample_count" else 1e-12):
                    failed.append(name)
        return {"status": "mismatch" if failed else "matched", "failed_columns": failed,
                "max_absolute_error": max(errors, default=0.0)}
