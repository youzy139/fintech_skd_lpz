from __future__ import annotations

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest

from benchmarks import p4_commit_rebalance as probe


def setup_probe(monkeypatch):
    run = uuid4().hex
    client = probe.Probe(dict(run_id=run, day="2020-04-16", partitions=list(range(7))), 5)
    client._created = run
    client.read = dict.fromkeys(client.parts, 1)
    client.targets = client.read.copy()
    client.manager.settings["source_commit"] = "wake"
    client.job = "job"
    stage = dict(restored_rows=0, seed_prime_offsets=client.read.copy())
    member = SimpleNamespace(start=AsyncMock(), stop=AsyncMock(), assignment=lambda: set(client.inputs),
                             pause=Mock())
    monkeypatch.setattr(probe, "AIOKafkaConsumer", Mock(return_value=member))
    active = [("id", "probe-" + run)]

    async def groups(names):
        assert names == [client.input_group]
        members = active if member.start.await_count and not member.stop.await_count else []
        return [SimpleNamespace(groups=[(0, names[0], "Stable" if members else "Empty", "", "", members)])]

    async def offsets(group):
        assert group == client.input_group
        return dict.fromkeys(client.inputs, SimpleNamespace(offset=1)) if member.stop.await_count else {}

    client.admin = SimpleNamespace(describe_consumer_groups=groups, list_consumer_group_offsets=offsets)
    checkpoints = iter((1, 1, 2, 3))

    async def status(path):
        if path == "/checkpoints":
            return dict(counts=dict(failed=0), latest=dict(completed=dict(id=next(checkpoints))))
        if path == "":
            return dict(vertices=[dict(id="v", parallelism=2, name="Source: Partitioned incremental source")])
        assert path.startswith("/vertices/v/subtasks/")
        return [dict(id="s.KafkaSourceReader.commitsFailed", value="1")]

    client._status = status
    return client, member, stage


def test_rejected_commits_require_a_later_checkpoint_and_original_broker_barrier(monkeypatch):
    client, member, stage = setup_probe(monkeypatch)
    asyncio.run(client.wait_seed_commit(stage))
    record = stage["rebalance_probe"]
    assert record["held"]["state"] == "Stable" and record["after"]["state"] == "Empty"
    assert record["stopped_ns"] <= stage["seed_barrier_ns"]
    assert record["samples"][-1]["failed_commits"] == [1, 1]
    assert record["samples"][-1]["offsets"] == [None] * 7
    assert record["recovered_checkpoint"] == 3 and stage["seed_ready_offsets"] == client.targets
    assert stage["seed_ready_polls"] > 1
    args, kwargs = probe.AIOKafkaConsumer.call_args
    assert args == (client.topics["in"],) and kwargs["group_id"] == client.input_group
    assert kwargs["enable_auto_commit"] is False and kwargs["isolation_level"] == "read_committed"
    member.pause.assert_called_once_with(*client.inputs)
    member.stop.assert_awaited_once()
    with pytest.raises(ValueError, match="fresh"):
        asyncio.run(client.wait_seed_commit(stage))


@pytest.mark.parametrize("invalid", ["topic", "seeds", "restored", "stock", "unowned"])
def test_no_collision_outside_fresh_owner(monkeypatch, invalid):
    client, _, stage = setup_probe(monkeypatch)
    if invalid == "topic":
        client.topics["in"] = "unrelated"
    elif invalid == "seeds":
        client.read[6] = 0
    elif invalid == "restored":
        stage["restored_rows"] = 1
    elif invalid == "stock":
        client.manager.settings["source_commit"] = "stock"
    else:
        del client._created
    with pytest.raises(ValueError, match="fresh"):
        asyncio.run(client.wait_seed_commit(stage))
    probe.AIOKafkaConsumer.assert_not_called()


@pytest.mark.parametrize("problem", ["early", "timeout", "foreign"])
def test_challenge_fails_closed_and_stops_its_own_member(monkeypatch, problem):
    client, member, stage = setup_probe(monkeypatch)
    if problem == "timeout":
        member.start.side_effect = TimeoutError
    elif problem == "foreign":
        client.admin.describe_consumer_groups = AsyncMock(return_value=[SimpleNamespace(groups=[
            (0, client.input_group, "Stable", "", "", [("id", "other")])])])
    else:
        async def early(group):
            return {client.inputs[0]: SimpleNamespace(offset=1)} if member.start.await_count else {}
        client.admin.list_consumer_group_offsets = early
    with pytest.raises(ExceptionGroup):
        asyncio.run(client.wait_seed_commit(stage))
    if problem == "foreign":
        probe.AIOKafkaConsumer.assert_not_called()
    else:
        member.stop.assert_awaited_once()
    assert "seed_ready_at" not in stage


def test_probe_entrypoint_is_separate_and_worker_binding_is_scoped(monkeypatch):
    flags = ("--restore --warmup --source-commit wake --vector --limit 16 --business-commit "
             "--source-pipeline --source-batch 8 --merge-rows 16 --incremental-audit --isolation process "
             "--storage stream --journal worker --model pipe --audit process").split()
    assert probe.options(flags).rebalance_probe
    for args in ([], flags + ["--seal-pipeline"], flags + ["--source-commit", "stock"]):
        with pytest.raises(ValueError):
            probe.options(args)
    original = probe.driver.Partitioned
    calls = []
    monkeypatch.setattr(probe.lanes, "_worker", lambda: calls.append(probe.driver.Partitioned))
    probe._worker()
    assert calls == [probe.Probe] and probe.driver.Partitioned is original
