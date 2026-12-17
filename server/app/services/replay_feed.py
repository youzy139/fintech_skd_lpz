"""Use committed Flink rows for inference, keeping a canonical Python training history."""
from __future__ import annotations

from copy import copy
from dataclasses import asdict, replace
import math

import pandas as pd

from market_core.models.alerts import generate_latest_alerts


def _same(left, right) -> bool:
    if isinstance(left, dict) and isinstance(right, dict):
        return left.keys() == right.keys() and all(_same(left[k], right[k]) for k in left)
    if isinstance(left, (list, tuple)) and isinstance(right, type(left)):
        return len(left) == len(right) and all(_same(a, b) for a, b in zip(left, right))
    if type(left) is float and type(right) is float:
        return math.isclose(left, right, abs_tol=1e-12, rel_tol=0)
    return type(left) is type(right) and left == right


def advance_checked(engine, batch, shadow, actual):
    # A separate cursor reuses immutable fitted estimators. During refit the session
    # replaces them, so neither a rejected row nor a pause changes the training set.
    cursor = copy(engine.model_session)
    reference = engine.advance(batch)
    report = {"status": "unavailable", "source": "python"}
    if shadow is None:
        return reference, report
    try:
        report.update(shadow.compare(reference.features, actual, reference.event_time))
        if report["status"] != "matched":
            return reference, report
        if any(type(v) not in (int, float) or not math.isfinite(v) for v in actual.values()):
            return reference, {**report, "status": "invalid"}
        if type(actual["sample_count"]) is not int:
            return reference, {**report, "status": "invalid"}
        features = {name: float(actual[name]) for name in reference.features}
        row = pd.DataFrame([features], index=engine.features.index[-1:], columns=engine.features.columns)
        state = cursor.predict_latest(pd.concat([engine.features.iloc[:-1], row]))
        if not _same(reference.state, state):
            return reference, {**report, "reason": "state_mismatch"}
        alerts = ()
        if state is not None:
            settings = engine.alert_settings
            alerts = tuple(asdict(item) for item in generate_latest_alerts(
                [*engine.states[:-1], state], settings["volatility_quantile"], settings["correlation_quantile"]
            ))
        if not _same(reference.alerts, alerts):
            return reference, {**report, "reason": "alert_mismatch"}
        result = replace(reference, features=features, state=state, alerts=alerts)
        return result, {**report, "source": "flink"}
    except (ValueError, ArithmeticError, TypeError, KeyError) as exc:
        return reference, {**report, "reason": type(exc).__name__, "status": "invalid"}
