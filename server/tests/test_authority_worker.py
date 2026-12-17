import asyncio
from datetime import date
from types import SimpleNamespace

import pandas as pd
import pytest

from market_core.models.feature_contracts import market_input_version
from server.benchmarks.authority_worker import checked_engines, contract_for
from server.benchmarks.resident_replay import main


def sample(day="2020-04-10"):
    meta = SimpleNamespace(code="A", field="close")
    frame = pd.DataFrame({"date": [pd.Timestamp(day)], "value": [42.0]})
    return SimpleNamespace(model_settings={"seed": 1}, alert_settings={"limit": 3},
                           history=[SimpleNamespace(meta=meta, frame=frame)], last_event_date=None)


@pytest.mark.parametrize("fault", ["future", "current", "input", "shared", "model", "alerts", "cursor", "plan", "contract"])
def test_warm_engine_is_bound_to_a_private_pre_start_snapshot(fault):
    plans = {"a": ["2020-04-12"], "b": ["2020-04-12"]}
    config = {"model": {"seed": 1}, "alerts": {"limit": 3}}
    engines = {run: sample() for run in plans}
    history = {run: market_input_version(engine.history) for run, engine in engines.items()}
    contract = contract_for(history, config, plans)
    assert checked_engines((history, engines), config, plans, contract) is engines
    if fault in ("current", "future"):
        engines["b"] = sample("2020-04-12" if fault == "current" else "2020-04-13")
        history["b"] = market_input_version(engines["b"].history)
        contract = contract_for(history, config, plans)
    elif fault == "input":
        engines["a"].history[0].frame.loc[0, "value"] = 100.0
    elif fault == "shared":
        engines["b"] = engines["a"]
    elif fault == "cursor":
        engines["a"].last_event_date = date(2020, 4, 12)
    elif fault == "model":
        engines["a"].model_settings["seed"] = 99
    elif fault == "alerts":
        engines["a"].alert_settings["limit"] = 55
    elif fault == "plan":
        plans["b"].append("2020-04-13")
    else:
        contract = "other"
    with pytest.raises(ValueError):
        checked_engines((history, engines), config, plans, contract)


@pytest.mark.parametrize("options", [
    {"warm_authority": True}, {"fault": "committed"}, {"authority": True},
    {"authority": True, "confirm": True, "chain_windows": True, "visibility": "coordinated", "compute_ahead": True},
])
def test_incompatible_options_fail_before_creating_output(options):
    with pytest.raises(ValueError):
        asyncio.run(main(False, **options))
