from __future__ import annotations

import asyncio
from datetime import date
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from server.benchmarks.authority_worker import contract_for, prewarm
from server.benchmarks.model_pool import ModelPool, ModelTemplates
from server.benchmarks.resident_replay import main
from test_incremental_engine import _catalog, SETTINGS, ALERT_SETTINGS


@pytest.mark.parametrize("incremental", [True, False])
def test_resident_pool_rebinds_only_history_not_cursor_or_output(incremental):
    catalog = _catalog()
    days = [d.isoformat() for d in catalog.dates[151:160]]
    config = {"model": SETTINGS, "alerts": ALERT_SETTINGS}
    seed = {"seed": days}
    snapshot = prewarm(catalog, config, seed)
    pool = ModelTemplates(snapshot, config, seed)
    runs = {"a": days, "b": days}
    history = {key: snapshot[0]["seed"] for key in runs}
    contract = contract_for(history, config, runs)
    first = pool.checkout(runs, contract, incremental)
    event = catalog.read(date.fromisoformat(days[0]))
    first["a"].advance(event)
    assert first["b"].last_event_date is None
    first["a"].states[-1]["label"] = "changed"
    second = pool.checkout(runs, contract, incremental)
    assert second["a"].last_event_date is None
    assert second["a"].states[-1]["label"] != "changed"
    assert snapshot[1]["seed"].last_event_date is None
    with pytest.raises(ValueError, match="calendar"):
        pool.checkout({"a": days[1:]}, contract, incremental)
    with pytest.raises(ValueError, match="contract"):
        pool.checkout(runs, contract_for(dict(history, a="other"), config, runs), incremental)


def test_dead_worker_cannot_be_reused_and_spare_remains_available(tmp_path):
    async def run():
        pool = ModelPool(None, {})
        crashed = SimpleNamespace(exitcode=93, join=Mock())
        pipe = SimpleNamespace(send_bytes=Mock(), recv_bytes=Mock(side_effect=EOFError))
        good = SimpleNamespace(send_bytes=Mock(), recv_bytes=Mock(return_value=b'{"finished":true}'))
        pool.idle.put_nowait((crashed, pipe))
        pool.idle.put_nowait((object(), good))
        assert await pool.submit(tmp_path, "published", True, None) == 93
        assert await pool.submit(tmp_path, None, True, None) == 0
        assert pool.idle.qsize() == 1
        assert pool.idle.get_nowait()[1] is good
        assert pool.stats["assignments"] == 2
    asyncio.run(run())


@pytest.mark.parametrize("kwargs", [{"incremental": True}, {"pool": object()},
                                     {"pool": object(), "authority": True, "warm_authority": True}])
def test_pool_not_available_outside_isolated_mode(kwargs):
    with pytest.raises(ValueError, match="isolated"):
        asyncio.run(main(False, **kwargs))
