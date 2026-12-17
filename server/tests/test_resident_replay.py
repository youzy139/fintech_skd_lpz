from __future__ import annotations

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from aiokafka import TopicPartition

from server.benchmarks.resident_replay import Lane, ResidentManager, SESSION, barrier


def test_resident_job_uses_benchmark_only_flag_and_default_period():
    manager = ResidentManager(dict(rest_url="http://unused", output_topic="out", late_topic="late",
                                   checkpoint_interval_ms=5000, checkpoint_dir="dir",
                                   replay_shadow=True, replay_rolling=True, second="b" * 32))
    args = manager._program_args(SESSION, "a" * 32, dict(bootstrap_servers="kafka", topic="in"))
    options = dict(zip(args[::2], args[1::2]))
    assert options["--benchmarkSecondRun"] == "b" * 32
    assert options["--replayRolling"] == "true"
    assert options["--checkpointInterval"] == "5000"


def test_both_groups_must_cover_input_before_return(monkeypatch):
    calls = []
    lanes = [SimpleNamespace(source=k, run=k, report={"input_target": 10}) for k in ("a", "b")]

    async def offsets(group):
        calls.append(group)
        key = group[-1]
        value = 9 if len(calls) == 2 else 10
        return {TopicPartition(key, 0): SimpleNamespace(offset=value)}

    monkeypatch.setattr(asyncio, "sleep", AsyncMock())
    stats = {}
    manager = SimpleNamespace(ensure_running=AsyncMock(), final_checkpoint=AsyncMock())
    asyncio.run(barrier(manager, "job", SimpleNamespace(list_consumer_group_offsets=offsets), lanes, stats))
    assert calls == ["marketlens-flink-a", "marketlens-flink-b", "marketlens-flink-b"]
    manager.final_checkpoint.assert_awaited_once_with("job")
    assert stats["offsets"] == {"a": [10, 10], "b": [10, 10]}


def test_failed_checkpoint_cannot_be_treated_as_committed():
    manager = SimpleNamespace(ensure_running=AsyncMock(), final_checkpoint=AsyncMock(side_effect=RuntimeError("failed")))
    with pytest.raises(RuntimeError, match="failed"):
        asyncio.run(barrier(manager, "job", None, [], {}))


def test_resident_input_budget_fails_before_send():
    lane = object.__new__(Lane)
    lane.report = {"sent_bytes": 4 * 1024 * 1024}
    with pytest.raises(ValueError, match="4 MiB"):
        asyncio.run(lane.send(None, b"x"))
