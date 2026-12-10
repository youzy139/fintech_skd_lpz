from __future__ import annotations

import copy
import hashlib
import json
import math
from collections import Counter
from datetime import date
from typing import Any, Mapping, Sequence
from urllib.parse import urlsplit

from market_core.models.alert_episodes import DEFAULT_RULES, evaluate_alert_episodes

ALERT_EVENT_EVALUATION_VERSION = "alert-event-evaluation-v1"
PROTOCOL_VERSION = "evaluation-v1-draft"
PRIMARY_WINDOW_STATE_DAYS = 5
SENSITIVITY_WINDOWS_STATE_DAYS = (1, 10)
DEFAULT_FIXED_INTERVAL_STATE_DAYS = 63
REVIEW_REQUIRED_FIELDS = (
    "event_id", "category", "event_date", "applicable_rules",
    "published_at", "timezone", "window_start", "window_end",
    "source_url", "source_title", "retrieved_at", "annotator", "reviewer",
    "review_status", "asset_scope", "relevance", "uncertainty", "partition",
)
SUMMARY_FIELDS = (
    "raw_daily_alert_count", "episode_count", "event_count",
    "matched_episode_count", "matched_event_count", "episode_precision",
    "event_recall", "unassociated_episode_count",
    "unassociated_episodes_per_100_state_days", "lead_lag_state_days",
    "confidence_intervals",
)


def _json_digest(value: Any) -> str:
    serialized = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return hashlib.sha256(serialized.encode("utf-8")).hexdigest()


def _nonempty(value: Any) -> bool:
    if isinstance(value, str):
        return bool(value.strip())
    if isinstance(value, (list, tuple, dict)):
        return bool(value)
    return value is not None


def _metadata_date(value: Any, field: str, event_id: str) -> str:
    if not isinstance(value, str):
        raise ValueError(f"事件 {event_id} 的 {field} 必须是 ISO 日期")
    try:
        parsed = date.fromisoformat(value)
    except ValueError as error:
        raise ValueError(f"事件 {event_id} 的 {field} 必须是 ISO 日期") from error
    if parsed.isoformat() != value:
        raise ValueError(f"事件 {event_id} 的 {field} 必须是 YYYY-MM-DD")
    return value


def _reviewed_events(events: Sequence[Mapping[str, Any]]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    approved: list[dict[str, Any]] = []
    excluded: list[dict[str, Any]] = []
    for index, event in enumerate(events):
        event_id = str(event.get("event_id", "")).strip() or f"index-{index}"
        status = str(event.get("review_status", "")).strip()
        if status != "approved":
            excluded.append({
                "event_id": event_id,
                "review_status": status or None,
                "reason": "review_status_not_approved",
            })
            continue
        missing = [field for field in REVIEW_REQUIRED_FIELDS if not _nonempty(event.get(field))]
        if missing:
            raise ValueError(f"复核通过事件缺少必填信息: {event_id}:{','.join(missing)}")
        if str(event["annotator"]).strip() == str(event["reviewer"]).strip():
            raise ValueError(f"标注人与独立复核人不能相同: {event_id}")
        if event["partition"] not in {"development", "validation", "holdout"}:
            raise ValueError(f"事件分区必须是 development、validation 或 holdout: {event_id}")
        window_start = _metadata_date(event["window_start"], "window_start", event_id)
        window_end = _metadata_date(event["window_end"], "window_end", event_id)
        event_date = _metadata_date(event["event_date"], "event_date", event_id)
        if window_start > window_end or not window_start <= event_date <= window_end:
            raise ValueError(f"事件公开日期必须位于研究窗口内: {event_id}")
        source = urlsplit(str(event["source_url"]))
        if source.scheme not in {"http", "https"} or not source.netloc:
            raise ValueError(f"事件来源必须是可复核的 HTTP(S) 地址: {event_id}")
        approved.append(dict(event))
    approved.sort(key=lambda item: (str(item["event_date"]), str(item["event_id"])))
    excluded.sort(key=lambda item: (str(item["event_id"]), str(item["review_status"])))
    return approved, excluded


def fixed_interval_alerts(
    state_days: Sequence[str],
    interval_state_days: int = DEFAULT_FIXED_INTERVAL_STATE_DAYS,
) -> list[dict[str, str]]:
    """Produce a deterministic calendar-free baseline, not a financial model."""
    if isinstance(interval_state_days, bool) or not isinstance(interval_state_days, int) or interval_state_days < 1:
        raise ValueError("固定间隔基线必须是正整数状态日")
    days = sorted(state_days)
    if len(set(days)) != len(days):
        raise ValueError("状态日不能重复")
    return [
        {"date": day, "rule": "REGIME_CHANGE", "level": "baseline"}
        for index, day in enumerate(days, start=1)
        if index % interval_state_days == 0
    ]


def _wilson_interval(successes: int, total: int) -> dict[str, Any]:
    if total == 0:
        return {"lower": None, "upper": None, "confidence": 0.95, "method": "wilson-score"}
    z = 1.959963984540054
    proportion = successes / total
    denominator = 1 + z * z / total
    center = (proportion + z * z / (2 * total)) / denominator
    margin = z * math.sqrt(proportion * (1 - proportion) / total + z * z / (4 * total * total)) / denominator
    return {
        "lower": max(0.0, center - margin),
        "upper": min(1.0, center + margin),
        "confidence": 0.95,
        "method": "wilson-score",
    }


def _with_confidence_intervals(result: Mapping[str, Any]) -> dict[str, Any]:
    enriched = copy.deepcopy(dict(result))
    for rule_result in enriched["rules"].values():
        rule_result["confidence_intervals"] = {
            "episode_precision": _wilson_interval(rule_result["matched_episode_count"], rule_result["episode_count"]),
            "event_recall": _wilson_interval(rule_result["matched_event_count"], rule_result["event_count"]),
        }
    return enriched


def _summary(result: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "window_state_days": result["window_state_days"],
        "state_days": dict(result["state_days"]),
        "input_digests": dict(result["input_digests"]),
        "rules": {
            rule: {field: rule_result[field] for field in SUMMARY_FIELDS}
            for rule, rule_result in result["rules"].items()
        },
    }


def build_alert_event_evaluation(
    states: Sequence[Mapping[str, Any]],
    alerts: Sequence[Mapping[str, Any]],
    events: Sequence[Mapping[str, Any]],
    annotation_version: str,
    fixed_interval_state_days: int = DEFAULT_FIXED_INTERVAL_STATE_DAYS,
    lineage: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Evaluate reviewed events without changing market data, rules or replay results."""
    if not annotation_version.strip():
        raise ValueError("annotation_version 不能为空")
    if not states:
        raise ValueError("状态历史为空，不能生成预警事件评估")
    approved, excluded = _reviewed_events(events)
    if not approved:
        raise ValueError("没有复核通过的事件，不能生成金融事件评估指标")
    days = [str(state["date"]) for state in states]
    primary = _with_confidence_intervals(evaluate_alert_episodes(
        days, alerts, approved, PRIMARY_WINDOW_STATE_DAYS, DEFAULT_RULES,
    ))
    sensitivity = {
        str(window): _summary(_with_confidence_intervals(evaluate_alert_episodes(
            days, alerts, approved, window, DEFAULT_RULES,
        )))
        for window in SENSITIVITY_WINDOWS_STATE_DAYS
    }

    single_metric_alerts = [
        dict(alert) for alert in alerts
        if alert.get("rule") in {"HIGH_VOLATILITY", "HIGH_CORRELATION"}
    ]
    baseline_alerts = single_metric_alerts + fixed_interval_alerts(days, fixed_interval_state_days)
    baseline = _with_confidence_intervals(evaluate_alert_episodes(
        days, baseline_alerts, approved, PRIMARY_WINDOW_STATE_DAYS, DEFAULT_RULES,
    ))
    identity = {
        "evaluation_version": ALERT_EVENT_EVALUATION_VERSION,
        "protocol_version": PROTOCOL_VERSION,
        "annotation_version": annotation_version,
        "primary_window_state_days": PRIMARY_WINDOW_STATE_DAYS,
        "sensitivity_windows_state_days": list(SENSITIVITY_WINDOWS_STATE_DAYS),
        "fixed_interval_state_days": fixed_interval_state_days,
        "input_digests": primary["input_digests"],
    }
    partition_counts = Counter(str(event["partition"]) for event in approved)
    report = {
        "schema_version": 1,
        "report_type": "alert_event_evaluation",
        "evaluation_version": ALERT_EVENT_EVALUATION_VERSION,
        "evaluation_id": "alert-events-" + _json_digest(identity),
        "protocol_version": PROTOCOL_VERSION,
        "protocol_status": "draft_pending_team_review",
        "event_set": {
            "annotation_version": annotation_version,
            "submitted_count": len(events),
            "approved_count": len(approved),
            "excluded_count": len(excluded),
            "partition_counts": dict(sorted(partition_counts.items())),
            "approved_events": approved,
            "excluded_events": excluded,
            "review_boundary": "复核元数据由调用方提供；系统不验证人员身份、来源内容或真实标注过程。",
        },
        "state_days": primary["state_days"],
        "rule_versions": sorted({str(alert["rule_version"]) for alert in alerts if alert.get("rule_version")}),
        "model_versions": sorted({str(state["model_version"]) for state in states if state.get("model_version")}),
        "trained_through": max((str(state["trained_through"]) for state in states if state.get("trained_through")), default=None),
        "lineage": dict(lineage or {}),
        "primary": primary,
        "summary": _summary(primary),
        "sensitivity": sensitivity,
        "baseline": {
            "name": "single_metric_and_fixed_interval",
            "window_state_days": PRIMARY_WINDOW_STATE_DAYS,
            "fixed_interval_state_days": fixed_interval_state_days,
            "description": "高波动和高相关沿用各自单指标规则；状态切换使用每 N 个状态日一次的固定间隔提示。",
            "summary": _summary(baseline),
        },
        "metric_definitions": {
            **primary["metric_definitions"],
            "confidence_interval": "episode 关联比例和事件召回率使用 Wilson score 95% 区间；空分母为 null。",
            "baseline": "固定间隔基线不是金融模型；单指标规则与当前规则中的对应分项相同，不据此宣称改进。",
        },
        "limitations": [
            "只有调用方声明为 approved 且标注人与复核人不同的事件进入指标；系统不伪造或自动审核真实标注。",
            "未关联 episode 不自动称为误报，只有事件集覆盖充分且类别适用时才可进一步解释。",
            "±N 状态日窗口包含事件后日期时，结果称为事件关联，不称为纯预测准确率。",
            "敏感性窗口全部展示，不得只选择较好结果；协议仍待团队确认。",
        ],
    }
    json.dumps(report, ensure_ascii=False, allow_nan=False)
    return report
