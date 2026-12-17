from __future__ import annotations

import asyncio
import json
from types import SimpleNamespace

import pytest

from benchmarks import preview_commit, preview_stream as stream
from benchmarks.preview_commit import IndependentCommit
from test_incremental_engine import SETTINGS, _catalog
from test_preview_stream import RUN, TOPICS, _reply
from test_replay import ALERT_SETTINGS


@pytest.mark.parametrize("fault", [None, "source", "features"])
@pytest.mark.parametrize("mode,limit", [("shared", 8), ("split", 8), ("ahead", 8), ("ahead", 1)])
def test_independent_commit_precedes_transaction_and_checks_real_input(tmp_path, monkeypatch, fault, mode, limit):
    catalog = _catalog()
    seed, quotes, engine = stream.prepare(catalog, {"model": SETTINGS, "alerts": ALERT_SETTINGS},
                                         catalog.dates[150], RUN)
    path = tmp_path / "run.sqlite"
    contract = "f" * 64
    exchange = IndependentCommit(path, contract, limit, mode=mode)
    replies = list(_reply(engine, quotes))
    if fault == "features":
        replies[0]["features"]["market_return"] += 1.0
    committed = []
    commit = preview_commit._commit
    report = {}

    async def exercise():
        allow_out = asyncio.Event()
        channels = {topic: asyncio.Queue() for topic in TOPICS.values()}
        loop = asyncio.get_running_loop()

        def observe(store, facts):
            timing = commit(store, facts)
            committed.extend(facts)
            if len(committed) == len(quotes):
                loop.call_soon_threadsafe(allow_out.set)
            return timing

        async def send(topic, value, partition):
            seq = json.loads(value)["seq"]
            raw = b"{}" if fault == "source" and seq == 1 else value
            channels[topic].put_nowait(SimpleNamespace(offset=seq, value=raw))
            if seq:
                for kind in ("preview", "out"):
                    channels[TOPICS[kind]].put_nowait(
                        SimpleNamespace(offset=seq - 1, value=stream._encode(replies[seq - 1])))
            return SimpleNamespace(offset=seq, partition=partition)

        async def getone(part):
            if exchange.separate:
                assert part.topic != TOPICS["in"]
            if part.topic == TOPICS["out"]:
                await allow_out.wait()
            return await channels[part.topic].get()

        monkeypatch.setattr(preview_commit, "_commit", observe)
        if exchange.separate:
            exchange.source = SimpleNamespace(getone=lambda part: channels[part.topic].get())
        async with asyncio.timeout(10):
            return await exchange(SimpleNamespace(send_and_wait=send), SimpleNamespace(getone=getone),
                                  TOPICS, seed, quotes, engine, report)

    if fault:
        with pytest.raises(ExceptionGroup) as failure:
            asyncio.run(exercise())
        assert any("mismatch" in str(e) for e in failure.value.exceptions)
        assert not committed
    else:
        assert asyncio.run(exercise()) == len(quotes) + 1
        assert report["durable_before_out"] == report["verified"] == len(quotes)
        assert [fact["seq"] for fact in committed] == list(range(1, len(quotes) + 1))
        expected_strategy = "direct" if limit == 1 else "burst"
        assert all(s["batch"] == min(limit, len(quotes)) and s["batch_strategy"] == expected_strategy
                   and s["batch_wait_ms"] == 0 for s in report["samples"])
        if limit == 1:
            assert report["fallback"] == len(quotes)
        assert all(s["preview_ms"] <= s["checked_ms"] <= s["durable_ms"] <= s["out_ms"]
                   for s in report["samples"])


def test_batch_limits_checked_before_creating_files(tmp_path):
    with pytest.raises(ValueError, match="limit"):
        IndependentCommit(tmp_path / "unused", "c" * 64, 0)
