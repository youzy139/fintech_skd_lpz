from __future__ import annotations

import json
import math
from pathlib import Path
from typing import Any

PROFILES_VERSION = "feature-visible-profiles-v1"
DEFAULT_WORKLOAD = {"lanes": 8, "seconds": 20, "rate_per_lane": 12500, "assets": 39, "redis_batch": 256}
PROFILES = {
    "throughput": {"lanes": 8, "seconds": 20, "rate_per_lane": 13000, "assets": 39, "redis_batch": 256},
    "latency": {"lanes": 8, "seconds": 20, "rate_per_lane": 5000, "assets": 39, "redis_batch": 256},
}
PROFILE_LABELS = {"throughput": "高吞吐档", "latency": "低时延档"}
MAX_REPORT_BYTES = 32 * 1024 * 1024
ARCHIVE_VERSION = "feature-visible-profiles-archive-v1"
ARCHIVE_PATH = Path(__file__).resolve().parents[1] / "resources" / "feature_visible_profiles.json"


def resolve_workload(profile: str, *, lanes: int | None = None, seconds: int | None = None,
                     rate_per_lane: int | None = None, assets: int | None = None,
                     redis_batch: int | None = None) -> dict[str, int]:
    if profile != "custom" and profile not in PROFILES:
        raise ValueError(f"unknown FEATURE_VISIBLE profile: {profile}")
    workload = dict(DEFAULT_WORKLOAD)
    if profile != "custom":
        workload.update(PROFILES[profile])
    overrides = {"lanes": lanes, "seconds": seconds, "rate_per_lane": rate_per_lane,
                 "assets": assets, "redis_batch": redis_batch}
    workload.update({name: value for name, value in overrides.items() if value is not None})
    return workload


def _number(value: Any) -> int | float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        return None
    return value


def _boolean(value: Any) -> bool | None:
    return value if isinstance(value, bool) else None


def _mapping(value: Any) -> dict[str, Any]:
    return value if isinstance(value, dict) else {}


def _digest(value: Any, length: int) -> str | None:
    if isinstance(value, str) and len(value) == length and all(character in "0123456789abcdef" for character in value):
        return value
    return None


def _read_report(path: Path) -> dict[str, Any] | None:
    try:
        if path.stat().st_size > MAX_REPORT_BYTES:
            return None
        report = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return report if isinstance(report, dict) else None


def _profile_for(report: dict[str, Any]) -> str | None:
    if report.get("benchmark") != "FEATURE_VISIBLE" or report.get("complete") is not True:
        return None
    workload = report.get("workload")
    if not isinstance(workload, dict):
        return None
    for name, expected in PROFILES.items():
        if all(workload.get(key) == value for key, value in expected.items()):
            return name
    return None


def _available_entry(name: str, report: dict[str, Any], path: Path, source: str) -> dict[str, Any]:
    workload = PROFILES[name]
    steady = _mapping(report.get("steady"))
    latency = _mapping(steady.get("input_to_feature_visible_ms"))
    p95 = latency.get("p95") if "p95" in latency else steady.get("p95_ms")
    p99 = latency.get("p99") if "p99" in latency else steady.get("p99_ms")
    targets = _mapping(report.get("reference_targets"))
    readback = _mapping(report.get("readback"))
    started = report.get("measurement_start_utc") or report.get("started_utc")
    return {
        "profile": name,
        "label": PROFILE_LABELS[name],
        "available": True,
        "source": source,
        "run_id": str(report.get("run") or path.parent.name),
        "started_at": started if isinstance(started, str) else None,
        "git_revision": _digest(report.get("git_revision"), 40),
        "driver_sha256": _digest(report.get("driver_sha256"), 64),
        "workload": {**workload, "offered_per_s": workload["lanes"] * workload["rate_per_lane"]},
        "steady": {
            "feature_visible_per_s": _number(steady.get("feature_visible_per_s")),
            "offered_per_s": _number(steady.get("offered_per_s")),
            "p95_ms": _number(p95),
            "p99_ms": _number(p99),
            "backlog_at_start": _number(steady.get("backlog_at_start")),
            "backlog_at_end": _number(steady.get("backlog_at_end")),
            "backlog_change": _number(steady.get("backlog_change")),
        },
        "records": _number(report.get("records")),
        "readback_records": _number(readback.get("records")),
        "reference_targets": {
            "throughput_over_100k": _boolean(targets.get("throughput_over_100k")),
            "p95_under_100ms": _boolean(targets.get("p95_under_100ms")),
            "backlog_not_growing": _boolean(targets.get("backlog_not_growing")),
        },
    }


def _missing_entry(name: str) -> dict[str, Any]:
    workload = PROFILES[name]
    return {
        "profile": name,
        "label": PROFILE_LABELS[name],
        "available": False,
        "workload": {**workload, "offered_per_s": workload["lanes"] * workload["rate_per_lane"]},
        "message": "本机尚无该档位的完整压测报告；运行隔离压测后重新进入系统页查看。",
    }


def load_feature_visible_profiles(database_path: Path, *, archive_path: Path | None = None) -> dict[str, Any]:
    root = Path(database_path).parent / "feature-visible"
    latest: dict[str, dict[str, Any]] = {}
    try:
        candidates = sorted(root.glob("*/report.json"), key=lambda path: path.stat().st_mtime, reverse=True)
    except OSError:
        candidates = []
    for path in candidates[:1000]:
        if len(latest) == len(PROFILES):
            break
        report = _read_report(path)
        if report is None:
            continue
        name = _profile_for(report)
        if name is None or name in latest:
            continue
        latest[name] = _available_entry(name, report, path, "local")
    if len(latest) < len(PROFILES):
        archive = _read_report(archive_path or ARCHIVE_PATH)
        if archive is not None and archive.get("archive_version") == ARCHIVE_VERSION:
            archived = _mapping(archive.get("profiles"))
            for name in PROFILES:
                if name in latest:
                    continue
                payload = archived.get(name)
                if isinstance(payload, dict) and _profile_for(payload) == name:
                    latest[name] = _available_entry(name, payload, Path("archive"), "archive")
    return {
        "report_type": "feature_visible_profiles",
        "report_version": PROFILES_VERSION,
        "profiles": [latest.get(name) or _missing_entry(name) for name in PROFILES],
        "scope": "Kafka → Flink 增量特征 → Redis 可读；不含模型推理、预警、持久化、审计或正式回放。",
        "note": "赛方允许吞吐与延迟分别测试，不要求同一负载同时达标。面板并列展示高吞吐档与低时延档；吞吐档用于验证吞吐参考项，低时延档用于验证时延参考项，各项目标与原始 p95/p99 按已保存报告如实显示。面板优先显示本机最近完整报告，缺失时显示随仓库交付的最终验收归档并标明来源；不启动压测，也不改变默认业务运行模式。",
        "limitations": [
            "仅反映 FEATURE_VISIBLE 热特征子链路的隔离合成压测，不代表完整业务系统吞吐或正式容量保证。",
            "结果依赖主机、资源配额和运行配置；本机报告优先，无本机报告时显示随仓库交付的最终验收归档，均不构成对其他环境的保证。",
        ],
    }
