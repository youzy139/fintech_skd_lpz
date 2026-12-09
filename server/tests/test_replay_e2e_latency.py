from __future__ import annotations

import asyncio
import json

import pytest

from server.benchmarks.replay_e2e_latency import (
    audit_persisted_result,
    execute,
    receive_visible_result,
    run_once,
    summarize_runs,
)

DAY = "2023-11-13"


class FakeClock:
    def __init__(self):
        self.now = 100.0

    def __call__(self):
        return self.now

    def advance(self, milliseconds):
        self.now += milliseconds / 1000


def session(session_id="s1", status="pending"):
    return {
        "id": session_id,
        "run_id": "run-1",
        "mode": "local",
        "start_date": DAY,
        "end_date": DAY,
        "status": status,
        "processed_days": 1 if status == "completed" else 0,
        "total_days": 1,
        "timing": {
            "engine_start_ms": 900.0,
            "pipeline_start_ms": 0.0,
            "last_day": {
                "event_date": DAY,
                "input_ms": 1.25,
                "model_ms": 4.5,
                "ack_ms": 0.25,
                "total_ms": 6.0,
            }
        },
    }


def result():
    return {
        "event_time": DAY,
        "replay_time": "2026-12-09T12:00:00+00:00",
        "input_records": 3,
        "state": {"label": "震荡", "confidence": 0.5},
    }


def day_message(session_id="s1"):
    return {"type": "replay_day", "sequence": 1, "session": session(session_id, "completed"), "result": result()}


def result_page(session_id="s1"):
    persisted = {**result(), "replay_time": "2026-12-09T12:00:01+00:00"}
    return {
        "session_id": session_id,
        "results": [{"sequence": 1, "event_date": DAY, "result": persisted}],
        "next_sequence": 1,
        "has_more": False,
    }


class FakeSocket:
    def __init__(self, messages=()):
        self.messages = asyncio.Queue()
        for message in messages:
            self.messages.put_nowait(message)
        self.clock = None

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return None

    async def recv(self):
        message = await self.messages.get()
        if isinstance(message, dict) and message.get("type") == "replay_day" and self.clock:
            self.clock.advance(12)
        return json.dumps(message)


class FakeConnector:
    def __init__(self):
        self.sockets = []
        self.urls = []

    def __call__(self, url, timeout):
        self.urls.append((url, timeout))
        socket = FakeSocket([{"type": "replay_snapshot", "session": session(f"s{len(self.sockets) + 1}")}])
        self.sockets.append(socket)
        return socket


class FakeApi:
    def __init__(self, connector, clock, incomplete=False):
        self.connector = connector
        self.clock = clock
        self.incomplete = incomplete
        self.paths = []

    async def __call__(self, opener, base_url, path, payload=None, timeout=60):
        self.paths.append(path)
        if path == "/api/replay/sessions":
            self.clock.advance(2)
            return session(f"s{len(self.connector.sockets) + 1}")
        if path.endswith("/start"):
            socket = self.connector.sockets[-1]
            socket.clock = self.clock
            # The result arrives while the start request is still in flight.
            socket.messages.put_nowait({"type": "replay_status", "session": session("s1", "running")})
            socket.messages.put_nowait(day_message())
            await asyncio.sleep(0)
            self.clock.advance(30)
            return session("s1", "running")
        if "/results?" in path:
            self.clock.advance(4)
            if self.incomplete:
                return {"session_id": "s1", "results": [], "next_sequence": 0, "has_more": False}
            return result_page()
        raise AssertionError(path)


def test_full_flow_measures_push_before_start_response_without_clamping():
    clock = FakeClock()
    connector = FakeConnector()
    api = FakeApi(connector, clock)
    run = asyncio.run(run_once(None, "http://test", "local", DAY, 10, 1, 1, api, connector, clock))

    assert run["input_to_visible_ms"] == 12
    assert run["start_request_ms"] == 42
    assert run["visible_after_start_response_ms"] == -30
    assert run["session_create_ms"] == 2
    assert run["result_readback_ms"] == 4
    assert run["server_day_timing"]["total_ms"] == 6
    assert run["persistence_audit"]["complete"] is True
    assert connector.urls[0][0] == "ws://test/ws/replay/s1"
    assert not any(path == "/api/replay/sessions/s1" for path in api.paths), "主测量不得使用 HTTP 状态轮询"


def test_receiver_ignores_status_and_rejects_wrong_sequence_date_and_failure():
    async def scenario(messages, match=None):
        socket = FakeSocket(messages)
        if match:
            with pytest.raises(RuntimeError, match=match):
                await receive_visible_result(socket, "s1", DAY, 0.1)
        else:
            _, message = await receive_visible_result(socket, "s1", DAY, 0.1)
            assert message["sequence"] == 1

    async def all_scenarios():
        await scenario([
            {"type": "replay_snapshot", "session": session("s1", "running")},
            {"type": "replay_status", "session": session("s1", "running")},
            day_message(),
        ])
        wrong_sequence = {**day_message(), "sequence": 2}
        await scenario([wrong_sequence], "序列错误")
        wrong_date = {**day_message(), "result": {**result(), "event_time": "2023-11-14"}}
        await scenario([wrong_date], "日期错误")
        failed = {"type": "replay_status", "session": session("s1", "failed")}
        await scenario([failed], "回放失败")

    asyncio.run(all_scenarios())


def test_receiver_rejects_timeout():
    class StalledSocket:
        async def recv(self):
            await asyncio.sleep(1)

    with pytest.raises(TimeoutError, match="结果可见推送超过"):
        asyncio.run(receive_visible_result(StalledSocket(), "s1", DAY, 0.001))


def test_persistence_audit_detects_missing_changed_and_wrong_cursor_results():
    message = day_message()
    assert audit_persisted_result(message, result_page(), "s1", DAY)["complete"] is True

    missing = audit_persisted_result(message, {"session_id": "s1", "results": [], "next_sequence": 0, "has_more": False}, "s1", DAY)
    assert missing["complete"] is False
    assert missing["checks"]["exactly_one_persisted_result"] is False

    changed = result_page()
    changed["results"][0]["result"]["state"]["label"] = "趋势上涨"
    audit = audit_persisted_result(message, changed, "s1", DAY)
    assert audit["complete"] is False
    assert audit["checks"]["push_matches_persisted_result"] is False

    wrong_cursor = {**result_page(), "has_more": True}
    assert audit_persisted_result(message, wrong_cursor, "s1", DAY)["complete"] is False


def measured_run(latency, stage_total=6.0, complete=True):
    return {
        "temperature": "cold",
        "input_to_visible_ms": latency,
        "start_request_ms": 20.0,
        "visible_after_start_response_ms": -5.0,
        "websocket_connect_ms": 2.0,
        "websocket_initial_snapshot_ms": 3.0,
        "result_readback_ms": 1.0,
        "session_create_ms": 10.0,
        "server_engine_start_ms": 900.0,
        "server_pipeline_start_ms": 0.0,
        "server_day_timing": {"input_ms": 1.0, "model_ms": 4.0, "ack_ms": 1.0, "total_ms": stage_total},
        "persistence_audit": {"complete": complete},
    }


def test_summary_reports_nearest_rank_percentiles_and_strict_p95_target():
    summary = summarize_runs([measured_run(value) for value in (1, 2, 3, 100)])
    primary = summary["input_to_visible_ms"]
    assert primary == {"samples": 4, "p50": 2, "p95": 100, "p99": 100, "min": 1, "max": 100}
    assert summary["target_evaluation"]["completion_and_integrity_passed"] is True
    assert summary["target_evaluation"]["passes_provisional_target"] is False

    passing = summarize_runs([measured_run(value) for value in (1, 2, 3, 99.999)])
    assert passing["target_evaluation"]["passes_provisional_target"] is True


def test_summary_preserves_channel_stages_but_never_uses_total_as_primary():
    runs = []
    for mode, latency, model_ms in (("local", 80, 4), ("kafka", 90, 20), ("flink", 95, 40)):
        run = measured_run(latency, stage_total=200)
        run["mode"] = mode
        run["server_day_timing"]["model_ms"] = model_ms
        runs.append(run)
    summary = summarize_runs(runs)
    assert summary["input_to_visible_ms"]["p50"] == 90
    assert summary["server_day_timing_ms"]["model_ms"]["p50"] == 20
    assert summary["server_day_timing_ms"]["total_ms"]["p50"] == 200
    assert "不得代替端到端主指标" in summary["server_timing_note"]


def test_execute_preserves_samples_but_fails_target_when_integrity_fails():
    clock = FakeClock()
    connector = FakeConnector()
    api = FakeApi(connector, clock, incomplete=True)
    report = asyncio.run(execute(None, "http://test", "local", DAY, 10, 1, 2, 100, api, connector, clock))

    assert report["report_type"] == "replay_e2e_latency"
    assert len(report["runs"]) == 1
    assert report["complete"] is False
    assert report["failure"]["run_index"] == 1
    assert report["summary"]["input_to_visible_ms"]["samples"] == 1
    assert report["summary"]["target_evaluation"]["completion_and_integrity_passed"] is False
    assert report["summary"]["target_evaluation"]["passes_provisional_target"] is False
