"""Measure replay input submission to committed-result WebSocket visibility.

One independent single-day session is used per run. Session creation is excluded;
the input boundary is immediately before the start POST. The visibility boundary
is receipt of the matching replay_day message, followed by a persisted-result
readback. No HTTP polling or timestamp clocks are used for the primary latency.
"""
from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import os
import platform
import time
import urllib.request
from copy import deepcopy
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Awaitable, Callable

import websockets

from app.core.auth import outgoing_auth_headers
from app.core.observability import percentile
from app.services.feature_proxy import websocket_url
from app.services.replay_benchmark import api_request, comparable_result, git_revision, result_digest, results_close

ROOT = Path(__file__).resolve().parents[2]
ApiCall = Callable[..., Awaitable[dict[str, Any]]]
Connector = Callable[..., Any]


async def async_api_request(opener, base_url: str, path: str, payload: dict[str, Any] | None = None, timeout: float = 60) -> dict[str, Any]:
    return await asyncio.to_thread(api_request, opener, base_url, path, payload, timeout=timeout)


def open_websocket(url: str, timeout: float):
    return websockets.connect(
        url,
        additional_headers=outgoing_auth_headers(),
        proxy=None,
        open_timeout=min(10, timeout),
    )


def _session_error(message: dict[str, Any]) -> None:
    session = message.get("session")
    if isinstance(session, dict) and session.get("status") == "failed":
        raise RuntimeError(f"回放失败: {session.get('error') or '未提供错误信息'}")


async def receive_visible_result(
    socket,
    session_id: str,
    expected_date: str,
    timeout: float,
    clock: Callable[[], float] = time.monotonic,
) -> tuple[float, dict[str, Any]]:
    """Return the receive time immediately after the matching WebSocket recv."""
    try:
        async with asyncio.timeout(timeout):
            while True:
                raw = await socket.recv()
                received_at = clock()
                message = json.loads(raw) if isinstance(raw, str) else raw
                if not isinstance(message, dict):
                    raise RuntimeError("回放 WebSocket 消息不是对象")
                _session_error(message)
                message_type = message.get("type")
                if message_type in {"replay_snapshot", "replay_status"}:
                    continue
                if message_type != "replay_day":
                    continue
                if message.get("sequence") != 1:
                    raise RuntimeError(f"单日回放结果序列错误: {message.get('sequence')!r}")
                result = message.get("result")
                if not isinstance(result, dict) or result.get("event_time") != expected_date:
                    actual = result.get("event_time") if isinstance(result, dict) else None
                    raise RuntimeError(f"单日回放结果日期错误: {actual!r}")
                session = message.get("session")
                if not isinstance(session, dict) or session.get("id") != session_id:
                    raise RuntimeError("回放结果推送属于其他会话")
                return received_at, message
    except TimeoutError as error:
        raise TimeoutError(f"等待 {expected_date} 的结果可见推送超过 {timeout} 秒") from error


def audit_persisted_result(
    message: dict[str, Any],
    page: dict[str, Any],
    session_id: str,
    expected_date: str,
) -> dict[str, Any]:
    results = page.get("results")
    item = results[0] if isinstance(results, list) and len(results) == 1 and isinstance(results[0], dict) else None
    pushed = message.get("result")
    persisted = item.get("result") if item else None
    session = message.get("session")
    checks = {
        "result_page_session_matches": page.get("session_id") == session_id,
        "exactly_one_persisted_result": isinstance(results, list) and len(results) == 1,
        "persisted_sequence_is_one": bool(item and item.get("sequence") == 1),
        "persisted_event_date_matches": bool(item and item.get("event_date") == expected_date),
        "result_page_cursor_complete": page.get("next_sequence") == 1 and page.get("has_more") is False,
        "push_matches_persisted_result": bool(
            isinstance(pushed, dict) and isinstance(persisted, dict)
            and results_close(comparable_result(pushed), comparable_result(persisted))
        ),
        "visible_session_completed": bool(
            isinstance(session, dict) and session.get("status") == "completed"
            and session.get("processed_days") == 1 and session.get("total_days") == 1
        ),
    }
    return {
        "complete": all(checks.values()),
        "checks": checks,
        "persisted_result_count": len(results) if isinstance(results, list) else None,
        "result_sha256": result_digest(persisted) if isinstance(persisted, dict) else None,
    }


def latency_summary(values: list[float]) -> dict[str, Any]:
    return {
        "samples": len(values),
        "p50": percentile(values, 0.5),
        "p95": percentile(values, 0.95),
        "p99": percentile(values, 0.99),
        "min": round(min(values), 3) if values else None,
        "max": round(max(values), 3) if values else None,
    }


def summarize_runs(runs: list[dict[str, Any]], target_ms: float = 100) -> dict[str, Any]:
    fields = (
        "input_to_visible_ms", "start_request_ms", "visible_after_start_response_ms",
        "websocket_connect_ms", "websocket_initial_snapshot_ms", "result_readback_ms", "session_create_ms",
        "server_engine_start_ms", "server_pipeline_start_ms",
    )
    complete = bool(runs) and all(run.get("persistence_audit", {}).get("complete") is True for run in runs)
    primary = [float(run["input_to_visible_ms"]) for run in runs]
    primary_summary = latency_summary(primary)
    p95_below_target = complete and primary_summary["p95"] is not None and primary_summary["p95"] < target_ms
    stages = {}
    for key in ("input_ms", "model_ms", "ack_ms", "total_ms"):
        values = [float(run["server_day_timing"][key]) for run in runs if isinstance(run.get("server_day_timing"), dict) and run["server_day_timing"].get(key) is not None]
        stages[key] = latency_summary(values)
    return {
        "input_to_visible_ms": primary_summary,
        **{field: latency_summary([float(run[field]) for run in runs if run.get(field) is not None]) for field in fields if field != "input_to_visible_ms"},
        "server_day_timing_ms": stages,
        "server_timing_note": "input_ms 可包含通道消费和 Flink 窗口等待；model_ms 是 Python 模型处理；ack_ms 是通道确认；total_ms 在结果持久化及客户端可见之前结束，均不得代替端到端主指标",
        "temperature": {
            "cold_runs": sum(run.get("temperature") == "cold" for run in runs),
            "warm_runs": sum(run.get("temperature") == "warm" for run in runs),
            "note": "仅首轮标记 cold；后续轮次是同进程 warm，不代表全新冷进程",
        },
        "target_evaluation": {
            "target_p95_ms_exclusive": target_ms,
            "completion_and_integrity_passed": complete,
            "input_to_visible_p95_below_target": p95_below_target,
            "passes_provisional_target": p95_below_target,
            "note": "仅在所有轮次完成且推送与持久化结果一致时评价；p95 必须严格小于目标，测量完成不等于性能达标",
        },
    }


def _validate_created(created: dict[str, Any], expected_date: str, mode: str) -> str:
    session_id = created.get("id")
    if not isinstance(session_id, str) or not session_id:
        raise RuntimeError("回放创建响应缺少会话 ID")
    checks = (
        created.get("start_date") == expected_date,
        created.get("end_date") == expected_date,
        created.get("total_days") == 1,
        created.get("status") == "pending",
        created.get("mode") == mode,
    )
    if not all(checks):
        raise RuntimeError("基准要求新建、待启动且只有一个交易日的回放会话")
    return session_id


async def run_once(
    opener,
    base_url: str,
    mode: str,
    event_date: str,
    speed: float,
    timeout: float,
    run_index: int,
    call: ApiCall = async_api_request,
    connector: Connector = open_websocket,
    clock: Callable[[], float] = time.monotonic,
) -> dict[str, Any]:
    create_started = clock()
    created = await call(opener, base_url, "/api/replay/sessions", {
        "start_date": event_date, "end_date": event_date, "speed": speed, "mode": mode,
    }, timeout=timeout)
    create_finished = clock()
    session_id = _validate_created(created, event_date, mode)
    path = f"/api/replay/sessions/{session_id}"
    url = websocket_url(base_url, f"/ws/replay/{session_id}", "")
    connect_started = clock()
    async with connector(url, timeout=timeout) as socket:
        connected_at = clock()
        raw_snapshot = await asyncio.wait_for(socket.recv(), timeout)
        snapshot_received_at = clock()
        snapshot = json.loads(raw_snapshot) if isinstance(raw_snapshot, str) else raw_snapshot
        if not isinstance(snapshot, dict) or snapshot.get("type") != "replay_snapshot":
            raise RuntimeError("回放 WebSocket 首条消息不是会话快照")
        _validate_created(snapshot.get("session", {}), event_date, mode)
        if snapshot["session"].get("id") != session_id:
            raise RuntimeError("回放 WebSocket 快照属于其他会话")

        visible_task = asyncio.create_task(receive_visible_result(socket, session_id, event_date, timeout, clock))
        await asyncio.sleep(0)
        try:
            input_started_at = clock()
            await call(opener, base_url, path + "/start", {}, timeout=timeout)
            start_response_at = clock()
            visible_at, message = await visible_task
        finally:
            if not visible_task.done():
                visible_task.cancel()
            await asyncio.gather(visible_task, return_exceptions=True)

        readback_started_at = clock()
        page = await call(opener, base_url, path + "/results?after=0&limit=100", timeout=timeout)
        readback_finished_at = clock()
    audit = audit_persisted_result(message, page, session_id, event_date)
    session = message["session"]
    timing = session.get("timing", {}).get("last_day")
    result = message["result"]
    return {
        "run_index": run_index,
        "temperature": "cold" if run_index == 1 else "warm",
        "session_id": session_id,
        "run_id": session.get("run_id"),
        "mode": mode,
        "event_date": event_date,
        "sequence": message["sequence"],
        "input_records": result.get("input_records"),
        "input_to_visible_ms": round((visible_at - input_started_at) * 1000, 3),
        "start_request_ms": round((start_response_at - input_started_at) * 1000, 3),
        "visible_after_start_response_ms": round((visible_at - start_response_at) * 1000, 3),
        "websocket_connect_ms": round((connected_at - connect_started) * 1000, 3),
        "websocket_initial_snapshot_ms": round((snapshot_received_at - connect_started) * 1000, 3),
        "result_readback_ms": round((readback_finished_at - readback_started_at) * 1000, 3),
        "session_create_ms": round((create_finished - create_started) * 1000, 3),
        "server_engine_start_ms": session.get("timing", {}).get("engine_start_ms"),
        "server_pipeline_start_ms": session.get("timing", {}).get("pipeline_start_ms"),
        "server_day_timing": deepcopy(timing),
        "persistence_audit": audit,
    }


async def execute(
    opener,
    base_url: str,
    mode: str,
    event_date: str,
    speed: float,
    timeout: float,
    runs_count: int,
    target_ms: float,
    call: ApiCall = async_api_request,
    connector: Connector = open_websocket,
    clock: Callable[[], float] = time.monotonic,
    inter_run_delay: float = 0,
) -> dict[str, Any]:
    runs: list[dict[str, Any]] = []
    failure = None
    for index in range(1, runs_count + 1):
        try:
            run = await run_once(opener, base_url, mode, event_date, speed, timeout, index, call, connector, clock)
            runs.append(run)
            if not run["persistence_audit"]["complete"]:
                raise RuntimeError("结果可见推送与持久化结果完整性复核失败")
            if index < runs_count and inter_run_delay > 0:
                await asyncio.sleep(inter_run_delay)
        except Exception as error:
            failure = {"run_index": index, "type": type(error).__name__, "message": str(error)}
            break
    summary = summarize_runs(runs, target_ms)
    complete = failure is None and len(runs) == runs_count and summary["target_evaluation"]["completion_and_integrity_passed"]
    if not complete:
        summary["target_evaluation"]["completion_and_integrity_passed"] = False
        summary["target_evaluation"]["input_to_visible_p95_below_target"] = False
        summary["target_evaluation"]["passes_provisional_target"] = False
    return {
        "report_type": "replay_e2e_latency",
        "performance_version": "replay-e2e-latency-v1",
        "schema_version": 1,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "benchmark_source_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        "configuration": {
            "base_url": base_url,
            "mode": mode,
            "date": event_date,
            "speed": speed,
            "runs": runs_count,
            "timeout_seconds": timeout,
            "inter_run_delay_seconds": inter_run_delay,
            "inter_run_delay_note": "轮间等待用于遵守现有 control/ws 配额，发生在上一轮结果复核之后、下一轮会话创建之前，不进入任何单轮计时",
            "target_p95_ms_exclusive": target_ms,
            "session_create_excluded": True,
            "input_boundary": "start POST 发出前的客户端 monotonic 时刻；历史回放没有独立的逐条输入公共 API",
            "visibility_boundary": "收到匹配 replay_day WebSocket 推送的客户端 monotonic 时刻；服务端已提交逐日结果和会话快照",
            "result_integrity": "推送后立即读取 /results?after=0&limit=100，与推送结果逐字段比较（replay_time 除外）",
            "measurement_method": "独立单日会话，WebSocket 推送；不使用 HTTP 轮询或结果内 UTC 时间计算主指标",
        },
        "environment": {
            "platform": platform.platform(),
            "python": platform.python_version(),
            "cpu_count": os.cpu_count(),
            "monotonic_resolution_seconds": time.get_clock_info("monotonic").resolution,
            "git_revision": git_revision(),
            "resource_usage": "not_collected",
        },
        "complete": complete,
        "failure": failure,
        "runs": runs,
        "summary": summary,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", default="http://127.0.0.1:18000")
    parser.add_argument("--mode", choices=["local", "kafka", "flink"], default="local")
    parser.add_argument("--date", required=True, help="必须是有行情的单个交易日，YYYY-MM-DD")
    parser.add_argument("--speed", type=float, default=10)
    parser.add_argument("--runs", type=int, default=20)
    parser.add_argument("--timeout", type=float, default=120)
    parser.add_argument("--inter-run-delay", type=float, default=6.5, help="轮间等待秒数，遵守默认 control/ws 配额；不计入单轮延迟")
    parser.add_argument("--target-ms", type=float, default=100)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    try:
        date.fromisoformat(args.date)
    except ValueError:
        parser.error("date 必须使用 YYYY-MM-DD")
    if args.runs < 1 or min(args.speed, args.timeout, args.target_ms) <= 0 or args.inter_run_delay < 0:
        parser.error("runs 必须为正整数，speed、timeout 和 target-ms 必须为正数，inter-run-delay 不能为负数")
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    report = asyncio.run(execute(
        opener, args.base_url, args.mode, args.date, args.speed, args.timeout,
        args.runs, args.target_ms, inter_run_delay=args.inter_run_delay,
    ))
    output = args.output or ROOT / "server" / "data" / "benchmarks" / f"replay-e2e-latency-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}.json"
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({
        "output": str(output),
        "complete": report["complete"],
        "failure": report["failure"],
        "input_to_visible_ms": report["summary"]["input_to_visible_ms"],
        "target_evaluation": report["summary"]["target_evaluation"],
    }, ensure_ascii=False, indent=2))
    if not report["complete"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
