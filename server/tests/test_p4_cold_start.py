from __future__ import annotations

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

from fastapi.testclient import TestClient
import pytest

from benchmarks import p4_realtime
from benchmarks.p4_gateway import page, page_session
from benchmarks.p4_partitioned import Partitioned
from benchmarks.preview_result_service import create_app, ResultPage


BASE = "http://gateway:8080/lane/3"
RUN = "4a" * 16


def fresh():
    client = Partitioned(dict(run_id=RUN, day="2020-04-16", partitions=list(range(7))), 5)
    client.read = dict.fromkeys(client.parts, 1)
    client.targets = client.read.copy()
    client.admin = SimpleNamespace(list_consumer_group_offsets=AsyncMock())
    return client


def test_wait_for_flink_offsets_never_commits_or_writes():
    client = fresh()
    offsets = {tp: SimpleNamespace(offset=1) for tp in client.inputs}
    missing = offsets.copy()
    missing.pop(client.inputs[-1])
    query = client.admin.list_consumer_group_offsets
    query.side_effect = [missing, offsets]
    stage = {}
    asyncio.run(client.wait_seed_commit(stage))
    assert query.await_count == 2 and query.await_args.args == ("marketlens-flink-partitioned-" + RUN,)
    assert stage["seed_ready_offsets"] == client.targets == dict.fromkeys(range(7), 1)
    assert not client.positions and stage["seed_ready_polls"] == 2


@pytest.mark.parametrize("fault", ["unverified", "advanced", "business"])
def test_warmup_is_not_allowed_to_cross_first_quote(fault):
    client = fresh()
    if fault == "unverified":
        client.read[0] = 0
    elif fault == "advanced":
        client.admin.list_consumer_group_offsets.return_value = {client.inputs[-1]: SimpleNamespace(offset=2)}
    else:
        client.positions[1] = (1, 1)
    with pytest.raises(ValueError):
        asyncio.run(client.wait_seed_commit({}))


def test_group_lag_uses_broker_end_and_marks_missing_offsets():
    client = fresh()
    client.source_consumer = SimpleNamespace(end_offsets=AsyncMock(return_value=dict.fromkeys(client.inputs, 5)))
    client.admin.list_consumer_group_offsets.return_value = {
        client.inputs[0]: SimpleNamespace(offset=2), client.inputs[1]: SimpleNamespace(offset=-1)}
    assert asyncio.run(client.group_lag()) == [3] + [None] * 6


def test_warm_readers_rejects_any_existing_projection(monkeypatch):
    read = Mock(side_effect=[dict(items=[], next_cursor=0, done=True), dict(items=[1], next_cursor=1, done=True)])
    monkeypatch.setattr(p4_realtime, "page", read)
    with pytest.raises(ValueError, match="empty"):
        p4_realtime.warm_readers(BASE, RUN, {})
    assert [call.args[2] for call in read.call_args_list] == ["PREVIEW", "COMMITTED"]


@pytest.mark.parametrize("kind", ["PREVIEW", "COMMITTED", "FINAL"])
def test_same_compact_projection_and_validators(kind):
    def read(**kwargs):
        assert kwargs == dict(after=3, limit=100, kind=kind)
        return ResultPage([dict(kind=kind, seq=4, payload={"name": "样本", "v": -0.0, "extra": None})], 4, True)

    service = SimpleNamespace(run=RUN, lane=None, read=read)
    with TestClient(create_app({RUN: service})) as client:
        url = f"/results/{RUN}?after=3&limit=100&kind={kind}"
        normal, compact = client.get(url), client.get(url + "&compact=true")
        assert normal.status_code == compact.status_code == 200
        assert normal.json() == compact.json()
        assert client.get(f"/results/{RUN}?compact=true&limit=101").status_code == 422


def test_keepalive_pages_require_the_right_gateway_lane():
    with pytest.raises(ValueError):
        page_session("http://driver:8103")
    with page_session(BASE) as session:
        assert session.host == "gateway" and session.port == 8080
        session.request = Mock()
        response = SimpleNamespace(headers={"X-MarketLens-Entry": "p4-nginx-v1", "X-MarketLens-Lane": "4"})
        from contextlib import nullcontext
        session.getresponse = Mock(return_value=nullcontext(response))
        with pytest.raises(RuntimeError, match="wrong private"):
            page(BASE, RUN, "PREVIEW", 100, fast=True, session=session)
        session.request.assert_called_once_with(
            "GET", f"/lane/3/results/{RUN}?kind=PREVIEW&after=100&limit=100&compact=true")


@pytest.mark.parametrize("flags", [[], ["--business-commit"], ["--prime", "--vector"]])
def test_cold_options_cannot_silently_fall_back(flags):
    assert not p4_realtime.options([]).warmup and not p4_realtime.options([]).seal_pipeline
    for option in ["--warmup", "--seal-pipeline"]:
        with pytest.raises(SystemExit):
            p4_realtime.options([option, *flags])
