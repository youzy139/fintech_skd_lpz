from __future__ import annotations

import asyncio
from datetime import date
from io import StringIO
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from server.benchmarks.resident_replay import ResidentManager, SESSION, isolated_topics, receive_batches
from server.benchmarks.transaction_visibility import TransactionProbe, observe_first, stages


def timing():
    return dict(sent_ms=50, eligible_ms=75, window_emitted_ms=100, window_end=10, watermark_ms=9,
                feature_start_ms=105, feature_end_ms=110, feature_ns=4_987_654, previous_snapshot=4,
                visible_ms=410, input_to_read_ms=360)


def history():
    return [dict(id=i, trigger_timestamp=trigger, latest_ack_timestamp=trigger + 40,
                 status="COMPLETED", is_savepoint=False) for i, trigger in [(6, 350), (5, 320), (4, 2)]]


def test_trace_is_opt_in_only():
    manager = ResidentManager(dict(rest_url="http://unused", output_topic="out", late_topic="late",
                                   checkpoint_interval_ms=5000, checkpoint_dir="dir",
                                   replay_shadow=True, replay_rolling=True, second="b" * 32))
    args = SESSION, "a" * 32, {"bootstrap_servers": "kafka", "topic": "in"}
    baseline = manager._program_args(*args)
    assert "--benchmarkTransactionVisibility" not in baseline
    assert "--benchmarkChainWindows" not in baseline
    manager.settings["visibility"] = True
    assert manager._program_args(*args) == [*baseline, "--benchmarkTransactionVisibility", "true"]


def test_chain_requires_an_isolated_visibility_probe():
    manager = ResidentManager(dict(rest_url="http://unused", output_topic="out", late_topic="late",
                                   checkpoint_interval_ms=5000, checkpoint_dir="dir", chain_windows=True,
                                   replay_shadow=True, replay_rolling=True, second="b" * 32))
    args = SESSION, "a" * 32, {"bootstrap_servers": "kafka", "topic": "in"}
    with pytest.raises(ValueError, match="transaction probe"):
        manager._program_args(*args)
    manager.settings["visibility"] = True
    options = manager._program_args(*args)
    assert options[-4:] == ["--benchmarkTransactionVisibility", "true", "--benchmarkChainWindows", "true"]
    assert options[options.index("--checkpointInterval") + 1] == "5000"


def test_probe_retains_historical_records_without_overriding_kafka_timestamps():
    lanes = [SimpleNamespace(source=f"{i}.in", output=f"{i}.out", late=f"{i}.late",
                             report={"first": f"{i}-04-12"}) for i in (2020, 2018)]
    today = date(2026, 12, 17)
    assert all(not t.topic_configs for t in isolated_topics(lanes, False, today))
    configs = {t.name: t.topic_configs for t in isolated_topics(lanes, True, today)}
    assert len(configs) == 6
    for lane in lanes:
        assert configs[lane.source] == {}
        age = (today - date.fromisoformat(lane.report["first"])).days
        assert configs[lane.output] == configs[lane.late] == {"retention.ms": str((age + 7) * 86_400_000)}


def test_next_snapshot_matches_even_if_later_checkpoint_closer_to_read():
    assert stages(timing(), history()) == dict(checkpoint=5, trigger_ms=320, last_ack_ms=360,
                                               wait_input_ms=25, eligible_to_window_ms=25,
                                               window_to_operator_ms=5, operator_ms=4.987654,
                                               operator_to_trigger_ms=210, checkpoint_ms=40,
                                               ack_to_read_ms=50, input_to_read_ms=360)


@pytest.mark.parametrize("change", [{"watermark_ms": 8}, {"visible_ms": 350}, {"feature_ns": -1},
                                     {"eligible_ms": 120}, {"previous_snapshot": 2}, {"previous_snapshot": 6}])
def test_inconsistent_clocks_or_missing_history_fail_closed(change):
    with pytest.raises(ValueError):
        stages(timing() | change, history())


@pytest.mark.parametrize("change", [{"status": "FAILED"}, {"status": "IN_PROGRESS"}, {"is_savepoint": True}])
def test_failed_ambiguous_snapshot_never_credited(change):
    snapshots = history()
    snapshots[1].update(change)
    with pytest.raises(ValueError, match="ambiguous"):
        stages(timing(), snapshots)


@pytest.mark.parametrize("hint,failed", [(False, False), (True, False), (True, True)])
def test_only_one_optional_request_and_still_requires_actual_read(hint, failed):
    consumer = SimpleNamespace(highwater=Mock(side_effect=[None, 3, 6]), last_stable_offset=Mock(return_value=1))
    request = Mock(return_value={"request-id": "optional"}, side_effect=RuntimeError() if failed else None)
    stats = {}

    async def run():
        task = asyncio.get_running_loop().create_future()
        await observe_first(consumer, "out", 5, task, SimpleNamespace(_request_sync=request), "job", hint, stats)
        assert not task.done()
        task.cancel()

    asyncio.run(run())
    assert stats["highwater"] == 6 and stats["stable_offset"] == 1
    if hint:
        request.assert_called_once_with("/jobs/job/checkpoints", {}, "POST")
        assert stats["request_accepted"] is not failed
    else:
        request.assert_not_called()


def test_already_read_input_does_not_request_a_checkpoint():
    async def run():
        task = asyncio.get_running_loop().create_future()
        task.set_result(True)
        await observe_first(None, "out", 5, task, None, "job", True, {})

    asyncio.run(run())


def test_missing_first_metadata_leaves_actual_read_alive():
    async def run():
        reader = asyncio.get_running_loop().create_future()
        consumer = SimpleNamespace(highwater=Mock(side_effect=RuntimeError("metadata unavailable")))
        stats = {}
        await observe_first(consumer, "out", 5, reader, None, "job", False, stats)
        assert stats["metadata_error"] == "RuntimeError"
        reader.set_result("committed")
        assert await reader == "committed"

    asyncio.run(run())


def test_captured_eligibility_uses_first_qualifying_send_and_final_control():
    events = [SimpleNamespace(value=json.dumps(timing()), offset=i) for i in range(5)]
    lane = SimpleNamespace(output="out", report={"days": 0}, run="run", events=events,
                           sent_at=dict.fromkeys(range(5), 1),
                           sent_ms={0: 2, 1: 3, 2: 5, 3: 4, 4: 6, 5: 7})
    probe = TransactionProbe(None, "job", {}, False, StringIO())
    captured = asyncio.run(probe.capture(SimpleNamespace(getone=AsyncMock(side_effect=events)), lane, 5))
    assert [row[0] for row in captured] == events
    assert [e["eligible_ms"] for e in probe.events] == [4, 6, 7, 7, 7]


def test_tail_consumption_on_both_partitions_precedes_any_python_comparison():
    events = []

    async def capture(consumer, lane, count):
        await asyncio.sleep(0)
        events.append("read-" + lane.run)
        return [lane.run]

    async def receive(consumer, count, log, captured):
        events.append("compare-" + next(captured))

    lanes = [SimpleNamespace(run=k, receive=receive) for k in ("a", "b")]
    asyncio.run(receive_batches(None, lanes, 1, None, SimpleNamespace(capture=capture)))
    assert events == ["read-a", "read-b", "compare-a", "compare-b"]
