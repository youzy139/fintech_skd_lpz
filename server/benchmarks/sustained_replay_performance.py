"""Measure sustained, committed replay throughput without dropping intermediate days.

The target must be an isolated replay service. Original inputs stay read-only;
CPU/memory and external broker resource usage require separate collection.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import platform
import time
import urllib.request
from collections import Counter
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Callable

from app.core.observability import percentile
from app.services.replay_benchmark import api_request, comparable_result, git_revision, result_digest, results_close

ROOT = Path(__file__).resolve().parents[2]
Request = Callable[..., dict[str, Any]]


def read_all_results(
    opener,
    base_url: str,
    session_id: str,
    timeout: float,
    page_size: int = 100,
    request: Request = api_request,
) -> list[dict[str, Any]]:
    if not 1 <= page_size <= 100:
        raise ValueError("结果分页大小必须在 1 到 100 之间")
    results: list[dict[str, Any]] = []
    after = 0
    for _ in range(100000):
        page = request(
            opener,
            base_url,
            f"/api/replay/sessions/{session_id}/results?after={after}&limit={page_size}",
            timeout=timeout,
        )
        if page.get("session_id") != session_id:
            raise RuntimeError("回放结果分页返回了其他会话")
        batch = page.get("results")
        next_sequence = page.get("next_sequence")
        has_more = page.get("has_more")
        if not isinstance(batch, list) or not isinstance(next_sequence, int) or not isinstance(has_more, bool):
            raise RuntimeError("回放结果分页结构不完整")
        results.extend(batch)
        if has_more:
            if not batch or next_sequence <= after:
                raise RuntimeError("回放结果分页游标未前进")
        elif next_sequence != (batch[-1]["sequence"] if batch else after):
            raise RuntimeError("回放结果末页游标不一致")
        after = next_sequence
        if not has_more:
            return results
    raise RuntimeError("回放结果分页超过安全上限")


def audit_results(results: list[dict[str, Any]], expected_days: int) -> dict[str, Any]:
    if expected_days < 1:
        raise ValueError("持续回放至少需要一个交易日")
    sequences = [item.get("sequence") for item in results]
    dates = [item.get("event_date") for item in results]
    valid_sequences = all(type(sequence) is int for sequence in sequences)
    sequence_counts = Counter(sequences) if valid_sequences else Counter()
    date_counts = Counter(dates)
    missing = sorted(set(range(1, expected_days + 1)) - set(sequences)) if valid_sequences else list(range(1, expected_days + 1))
    unexpected = sorted(set(sequences) - set(range(1, expected_days + 1))) if valid_sequences else []
    duplicate_sequences = sorted(sequence for sequence, count in sequence_counts.items() if count > 1)
    duplicate_dates = sorted(day for day, count in date_counts.items() if count > 1)
    ordered_dates = all(isinstance(day, str) for day in dates) and all(left < right for left, right in zip(dates, dates[1:]))
    invalid_records = []
    daily = []
    digest = hashlib.sha256()
    for item in results:
        result = item.get("result", {})
        records = result.get("input_records")
        if type(records) is not int or records < 0:
            invalid_records.append(item.get("sequence"))
            records = 0
        result_hash = result_digest(result)
        sequence = item.get("sequence")
        event_date = item.get("event_date")
        daily.append({"sequence": sequence, "event_date": event_date, "input_records": records, "result_sha256": result_hash})
        digest.update(json.dumps([sequence, event_date, result_hash], ensure_ascii=False, separators=(",", ":")).encode("utf-8"))
    complete = (
        valid_sequences
        and sequences == list(range(1, expected_days + 1))
        and ordered_dates
        and not duplicate_dates
        and not invalid_records
    )
    return {
        "complete": complete,
        "expected_days": expected_days,
        "persisted_days": len(results),
        "input_records": sum(item["input_records"] for item in daily),
        "missing_sequences": missing,
        "unexpected_sequences": unexpected,
        "duplicate_sequences": duplicate_sequences,
        "duplicate_event_dates": duplicate_dates,
        "strictly_increasing_event_dates": ordered_dates,
        "invalid_input_record_sequences": invalid_records,
        "result_set_sha256": digest.hexdigest(),
        "daily": daily,
    }


def progress_sample(snapshot: dict[str, Any], observed_seconds: float) -> dict[str, Any]:
    processed = snapshot.get("processed_days", 0)
    stats = snapshot.get("event_stats", {})
    produced = stats.get("produced_events", 0)
    last_day = snapshot.get("timing", {}).get("last_day")
    return {
        "observed_seconds": round(observed_seconds, 6),
        "status": snapshot.get("status"),
        "processed_days": processed,
        "produced_events": produced,
        "consumed_events": stats.get("consumed_events", 0),
        "business_backlog": max(0, produced - processed),
        "last_day": last_day,
    }


def _timing_summary(progress: list[dict[str, Any]], expected_days: int) -> dict[str, Any]:
    by_date = {}
    for sample in progress:
        day = sample.get("last_day")
        if day and day.get("event_date"):
            by_date[day["event_date"]] = day
    timings = list(by_date.values())
    return {
        "observed_days": len(timings),
        "expected_days": expected_days,
        "complete_coverage": len(timings) == expected_days,
        "note": "只统计轮询实际观察到的逐日计时；完整性以持久化结果审计为准",
        "total_ms": {name: percentile([float(item["total_ms"]) for item in timings], quantile) for name, quantile in (("p50", 0.5), ("p95", 0.95), ("p99", 0.99))},
        "model_ms": {name: percentile([float(item["model_ms"]) for item in timings], quantile) for name, quantile in (("p50", 0.5), ("p95", 0.95), ("p99", 0.99))},
        "max_total_ms": round(max((float(item["total_ms"]) for item in timings), default=0), 3) if timings else None,
    }


def summarize_measurement(
    results: list[dict[str, Any]],
    final: dict[str, Any],
    progress: list[dict[str, Any]],
    first_result_seconds: float | None,
    completed_seconds: float,
    minimum_sustained_seconds: float,
    target_records_per_second: float,
) -> dict[str, Any]:
    expected_days = final.get("total_days", 0)
    audit = audit_results(results, expected_days)
    sustained_seconds = completed_seconds - first_result_seconds if first_result_seconds is not None else None
    first_records = next((item["input_records"] for item in audit["daily"] if item["sequence"] == 1), 0)
    sustained_records = audit["input_records"] - first_records
    sustained_throughput = sustained_records / sustained_seconds if sustained_seconds and sustained_seconds > 0 and len(results) > 1 else None
    overall_throughput = audit["input_records"] / completed_seconds if completed_seconds > 0 else None
    latest_matches = bool(results) and results_close(comparable_result(results[-1]["result"]), comparable_result(final["latest_result"]))
    duplicate_events = final.get("event_stats", {}).get("duplicate_events", 0)
    integrity = audit["complete"] and latest_matches and final.get("status") == "completed"
    sufficient = sustained_seconds is not None and sustained_seconds >= minimum_sustained_seconds
    target_passed = sustained_throughput is not None and sustained_throughput > target_records_per_second
    return {
        "overall_seconds": round(completed_seconds, 6),
        "first_result_observed_seconds": round(first_result_seconds, 6) if first_result_seconds is not None else None,
        "sustained_seconds": round(sustained_seconds, 6) if sustained_seconds is not None else None,
        "sustained_records_excluding_first_day": sustained_records,
        "overall_records_per_second": round(overall_throughput, 3) if overall_throughput is not None else None,
        "sustained_records_per_second": round(sustained_throughput, 3) if sustained_throughput is not None else None,
        "server_stage_seconds": round(final.get("timing", {}).get("total_day_ms", 0) / 1000, 6),
        "max_observed_business_backlog": max((item["business_backlog"] for item in progress), default=None),
        "final_business_backlog": progress[-1]["business_backlog"] if progress else None,
        "backlog_note": "本地通道在启动时登记整个剩余区间，初始业务积压不等于 Kafka broker lag；只按已产生事件减去已提交状态日计算",
        "latest_result_matches_persisted_result": latest_matches,
        "duplicate_events": duplicate_events,
        "duplicate_event_note": "传输重复单独报告；结果完整性按持久化序列、日期和最终快照判断，重试去重不等于结果重复",
        "result_audit": audit,
        "observed_day_timing": _timing_summary(progress, expected_days),
        "progress_samples": progress,
        "target_evaluation": {
            "minimum_sustained_seconds": minimum_sustained_seconds,
            "sustained_window_sufficient": sufficient,
            "target_records_per_second_exclusive": target_records_per_second,
            "sustained_throughput_above_target": target_passed,
            "completion_and_integrity_passed": integrity,
            "passes_provisional_target": integrity and sufficient and target_passed,
            "note": "持续区间从首个结果可见观察到完成可见，扣除首日记录；整体吞吐另列。测量完成不等于性能达标",
        },
    }


def _metrics(opener, base_url: str, timeout: float, request: Request) -> dict[str, Any]:
    try:
        return {"status": "collected", "value": request(opener, base_url, "/api/system/metrics", timeout=timeout)}
    except Exception as error:
        return {"status": "unavailable", "error_type": type(error).__name__}


def execute_sustained(
    opener,
    base_url: str,
    mode: str,
    start: str,
    end: str,
    speed: float,
    timeout: float,
    poll_interval: float,
    minimum_sustained_seconds: float,
    target_records_per_second: float,
    request: Request = api_request,
    clock: Callable[[], float] = time.monotonic,
    sleeper: Callable[[float], None] = time.sleep,
    context: dict[str, Any] | None = None,
) -> dict[str, Any]:
    context = context if context is not None else {}
    context["metrics_before"] = _metrics(opener, base_url, timeout, request)
    create_started = clock()
    created = request(opener, base_url, "/api/replay/sessions", {"start_date": start, "end_date": end, "speed": speed, "mode": mode}, timeout=timeout)
    context["create_seconds"] = clock() - create_started
    session_id = created["id"]
    context["session_id"] = session_id
    started = clock()
    current = request(opener, base_url, f"/api/replay/sessions/{session_id}/start", {}, timeout=timeout)
    first_result_seconds = None
    progress = []
    context["progress"] = progress
    while True:
        observed = clock() - started
        progress.append(progress_sample(current, observed))
        if first_result_seconds is None and current.get("processed_days", 0) >= 1 and current.get("latest_result"):
            first_result_seconds = observed
        if current.get("status") == "completed":
            completed_seconds = observed
            break
        if current.get("status") == "failed":
            raise RuntimeError(f"{mode} 回放失败: {current.get('error')}")
        if observed >= timeout:
            raise TimeoutError(f"{mode} 回放在 {timeout} 秒内未完成")
        sleeper(min(poll_interval, max(0, timeout - observed)))
        current = request(opener, base_url, f"/api/replay/sessions/{session_id}", timeout=timeout)
    context["final_snapshot"] = current
    results = read_all_results(opener, base_url, session_id, timeout, request=request)
    context["persisted_result_count"] = len(results)
    context["metrics_after"] = _metrics(opener, base_url, timeout, request)
    return summarize_measurement(results, current, progress, first_result_seconds, completed_seconds, minimum_sustained_seconds, target_records_per_second)


def _resource_report(before: dict[str, Any], after: dict[str, Any]) -> dict[str, Any]:
    delta = None
    if before["status"] == after["status"] == "collected":
        first, last = before["value"], after["value"]
        delta = {key: last.get(key, 0) - first.get(key, 0) for key in ("request_count", "error_count", "server_error_count")}
    return {
        "scope": "HTTP 进程请求指标；不包含容器、宿主机、Kafka 或 Flink 的 CPU/内存",
        "cpu": "not_collected",
        "memory": "not_collected",
        "before": before,
        "after": after,
        "request_count_delta": delta,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", default="http://127.0.0.1:18000")
    parser.add_argument("--mode", choices=["local", "kafka", "flink"], default="local")
    parser.add_argument("--start", required=True)
    parser.add_argument("--end", required=True)
    parser.add_argument("--speed", type=float, default=10)
    parser.add_argument("--timeout", type=float, default=600)
    parser.add_argument("--poll-interval", type=float, default=0.3)
    parser.add_argument("--minimum-sustained-seconds", type=float, default=60)
    parser.add_argument("--target-records-per-second", type=float, default=100000)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    try:
        if date.fromisoformat(args.start) > date.fromisoformat(args.end):
            parser.error("开始日期不能晚于结束日期")
    except ValueError:
        parser.error("开始和结束日期必须使用 YYYY-MM-DD")
    if min(args.speed, args.timeout, args.poll_interval, args.target_records_per_second) <= 0 or args.minimum_sustained_seconds < 0:
        parser.error("speed、timeout、poll-interval 和吞吐目标必须为正数，持续时长不能为负数")
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    output = args.output or ROOT / "server" / "data" / "benchmarks" / f"sustained-replay-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}.json"
    context: dict[str, Any] = {}
    measurement = None
    failure = None
    try:
        measurement = execute_sustained(
            opener, args.base_url, args.mode, args.start, args.end, args.speed, args.timeout,
            args.poll_interval, args.minimum_sustained_seconds, args.target_records_per_second, context=context,
        )
    except Exception as error:
        failure = {"type": type(error).__name__, "message": str(error)}
    report = {
        "report_type": "sustained_replay_performance",
        "performance_version": "sustained-replay-performance-v1",
        "schema_version": 1,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "benchmark_source_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        "configuration": {
            "base_url": args.base_url, "mode": args.mode, "start": args.start, "end": args.end,
            "speed": args.speed, "timeout_seconds": args.timeout, "poll_interval_seconds": args.poll_interval,
            "minimum_sustained_seconds": args.minimum_sustained_seconds,
            "target_records_per_second_exclusive": args.target_records_per_second,
            "measurement_excludes_session_create": True,
            "result_source": "paginated_persisted_replay_results",
        },
        "environment": {
            "platform": platform.platform(), "python": platform.python_version(), "cpu_count": os.cpu_count(),
            "git_revision": os.getenv("MARKETLENS_GIT_REVISION") or git_revision(),
        },
        "resource_usage": _resource_report(context.get("metrics_before", {"status": "not_collected"}), context.get("metrics_after", {"status": "not_collected"})),
        "execution": context,
        "measurement": measurement,
        "failure": failure,
    }
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({
        "output": str(output), "failure": failure,
        "overall_records_per_second": measurement.get("overall_records_per_second") if measurement else None,
        "sustained_records_per_second": measurement.get("sustained_records_per_second") if measurement else None,
        "max_observed_business_backlog": measurement.get("max_observed_business_backlog") if measurement else None,
        "target_evaluation": measurement.get("target_evaluation") if measurement else None,
    }, ensure_ascii=False, indent=2))
    if failure or not measurement or not measurement["target_evaluation"]["completion_and_integrity_passed"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
