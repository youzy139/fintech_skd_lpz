"""Single-owner intraday previews from a frozen, private incremental replay prefix."""
from __future__ import annotations

from copy import copy, deepcopy
from datetime import date
from math import isfinite

import pandas as pd

from market_core.domain.replay import ReplayDayInput, ReplayDayResult
from market_core.models.regime import WalkForwardRegimeModel

from .incremental_engine import _IncrementalReplay


class _DayModel(WalkForwardRegimeModel):
    """One training window per engine. The session still performs center alignment."""

    def __init__(self, model: WalkForwardRegimeModel):
        super().__init__(**vars(model))
        self._train: pd.DataFrame | None = None
        self._estimators = None
        self.hits = 0

    def _fit(self, train: pd.DataFrame):
        if self._train is None:
            self._estimators = super()._fit(train)
            self._train = train.copy()
        elif not train.equals(self._train):
            raise ValueError("preview training prefix changed")
        else:
            self.hits += 1
        return self._estimators


class PreviewEngine:
    """Recompute only today's row. Never advance or expose the caller's cursor."""

    def __init__(self, closed: _IncrementalReplay, day: date):
        previous = closed.last_event_date or closed._cutoff
        if previous is not None and day <= previous:
            raise ValueError("preview day must follow the closed prefix")
        self.day = day
        self._base = deepcopy(closed)
        self._model = _DayModel(self._base.model_session.model)

    @property
    def fit_hits(self) -> int:
        return self._model.hits

    def preview(self, batch: ReplayDayInput) -> ReplayDayResult:
        if batch.event_date != self.day or not batch.observations:
            raise ValueError("expected a nonempty snapshot of the preview day")
        if any(not isfinite(obs.value) for obs in batch.observations):
            raise ValueError("non-finite preview input")

        # advance appends to these containers and replaces the features frame.
        # Historical rows, estimators and the training prefix stay read-only.
        base = self._base
        cursor = copy(base)
        cursor._means = [copy(mean) for mean in base._means]
        cursor._closes = base._closes.copy()
        cursor._returns = base._returns.copy()
        cursor._market = base._market.copy()
        cursor._pending = {code: [] for code in base._pending}
        cursor.states = base.states.copy()
        cursor.model_session = copy(base.model_session)
        cursor.model_session.model = self._model
        return cursor.advance(batch)
