from __future__ import annotations

import bisect
import hashlib
import json
import statistics
from collections import defaultdict
from datetime import date
from typing import Any, Mapping, Sequence

ALERT_EPISODE_VERSION = "alert-episode-v1"
DEFAULT_RULES = ("HIGH_VOLATILITY", "HIGH_CORRELATION", "REGIME_CHANGE")
ALERT_LEVELS = ("high", "medium", "info")


def _iso_date(value: Any, field: str) -> str:
    if not isinstance(value, str):
        raise ValueError(f"{field} 必须是 ISO 日期")
    try:
        parsed = date.fromisoformat(value)
    except ValueError as error:
        raise ValueError(f"{field} 必须是 ISO 日期") from error
    if parsed.isoformat() != value:
        raise ValueError(f"{field} 必须是 YYYY-MM-DD")
    return value


def _state_days(state_days: Sequence[str]) -> list[str]:
    days = [_iso_date(value, "状态日") for value in state_days]
    if len(set(days)) != len(days):
        raise ValueError("状态日不能重复")
    return sorted(days)


def _rules(rules: Sequence[str]) -> tuple[str, ...]:
    normalized = tuple(dict.fromkeys(str(rule) for rule in rules))
    if not normalized or any(not rule for rule in normalized):
        raise ValueError("评估规则不能为空")
    return normalized


def _json_digest(value: Any) -> str:
    serialized = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(serialized.encode("utf-8")).hexdigest()


def _canonical_records(records: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    normalized = [dict(record) for record in records]
    return sorted(normalized, key=lambda record: json.dumps(record, ensure_ascii=False, sort_keys=True, separators=(",", ":")))


def group_alert_episodes(
    state_days: Sequence[str],
    alerts: Sequence[Mapping[str, Any]],
    rules: Sequence[str] = DEFAULT_RULES,
) -> list[dict[str, Any]]:
    """Merge adjacent state-day alerts within each rule, never across rules."""
    days = _state_days(state_days)
    selected_rules = _rules(rules)
    day_indexes = {day: index for index, day in enumerate(days)}
    alerts_by_rule_day: dict[tuple[str, str], Mapping[str, Any]] = {}
    for alert in alerts:
        rule = str(alert.get("rule", ""))
        day = _iso_date(alert.get("date"), "预警日期")
        if rule not in selected_rules:
            continue
        if day not in day_indexes:
            raise ValueError(f"预警日期不在状态日序列中: {rule}:{day}")
        key = (rule, day)
        if key in alerts_by_rule_day:
            raise ValueError(f"同一规则和状态日不能有多条预警: {rule}:{day}")
        alerts_by_rule_day[key] = alert

    episodes: list[dict[str, Any]] = []
    for rule in selected_rules:
        active: dict[str, Any] | None = None
        for index, day in enumerate(days):
            if (rule, day) not in alerts_by_rule_day:
                if active is not None:
                    episodes.append(active)
                    active = None
                continue
            if active is None:
                active = {
                    "episode_id": f"{rule}:{day}",
                    "rule": rule,
                    "start_date": day,
                    "end_date": day,
                    "start_index": index,
                    "end_index": index,
                    "alert_count": 1,
                }
            else:
                active["end_date"] = day
                active["end_index"] = index
                active["alert_count"] += 1
        if active is not None:
            episodes.append(active)
    return sorted(episodes, key=lambda item: (item["rule"], item["start_date"]))


def summarize_alert_episodes(
    state_days: Sequence[str],
    alerts: Sequence[Mapping[str, Any]],
    rules: Sequence[str] = DEFAULT_RULES,
) -> dict[str, Any]:
    """Build a recent-first episode view while keeping every daily alert.

    Episodes merge adjacent state-day alerts only within the same rule. The
    newest end date is presented first for operational review, but no alert is
    removed, split across rules, or promoted to a different severity.
    """
    days = _state_days(state_days)
    selected_rules = _rules(rules)
    grouped = group_alert_episodes(days, alerts, selected_rules)
    alerts_by_rule_day: dict[tuple[str, str], dict[str, Any]] = {}
    for alert in alerts:
        rule = str(alert.get("rule", ""))
        if rule not in selected_rules:
            continue
        day = _iso_date(alert.get("date"), "预警日期")
        if day not in days:
            raise ValueError(f"预警日期不在状态日序列中: {rule}:{day}")
        alerts_by_rule_day[(rule, day)] = dict(alert)

    level_rank = {level: position for position, level in enumerate(ALERT_LEVELS)}
    raw_by_level = {level: 0 for level in ALERT_LEVELS}
    for alert in alerts_by_rule_day.values():
        level = str(alert.get("level", "info"))
        raw_by_level[level] = raw_by_level.get(level, 0) + 1

    episode_by_level = {level: 0 for level in ALERT_LEVELS}
    enriched: list[dict[str, Any]] = []
    for episode in grouped:
        rule = episode["rule"]
        members = [
            alerts_by_rule_day[(rule, day)]
            for day in days[episode["start_index"]:episode["end_index"] + 1]
            if (rule, day) in alerts_by_rule_day
        ]
        if len(members) != episode["alert_count"]:
            raise ValueError(f"episode 记录不完整: {episode['episode_id']}")
        levels = {str(alert.get("level", "info")) for alert in members}
        level = max(levels, key=lambda value: level_rank.get(value, -1))
        episode_by_level[level] = episode_by_level.get(level, 0) + 1
        latest = members[-1]
        enriched.append({
            **episode,
            "level": level,
            "title": str(latest.get("title", "")),
            "first_alert": members[0],
            "latest_alert": latest,
            "alerts": members,
        })

    enriched.sort(
        key=lambda item: (item["end_date"], item["start_date"], item["rule"], item["episode_id"]),
        reverse=True,
    )
    return {
        "episode_version": ALERT_EPISODE_VERSION,
        "state_days": len(days),
        "raw_alert_count": len(alerts_by_rule_day),
        "episode_count": len(enriched),
        "alerts_by_level": raw_by_level,
        "episodes_by_level": episode_by_level,
        "episodes": enriched,
        "limitations": [
            "episode 仅合并同一规则在相邻状态日产生的预警，不跨规则合并，也不改变原始预警。",
            "聚合后数量减少不代表误报减少；当前没有完成真实金融事件标注与独立复核。",
            "不同级别按原始规则保留：高波动为高级别，相关性异常为中级别，状态切换仅为状态提示。",
        ],
    }


def _event_anchor(day: str, days: Sequence[str]) -> int:
    """Use the first state day on/after publication, or the last available day."""
    return min(bisect.bisect_left(days, day), len(days) - 1)


def _offset_summary(offsets: Sequence[int]) -> dict[str, Any]:
    return {
        "count": len(offsets),
        "early": sum(value < 0 for value in offsets),
        "on_event_state_day": sum(value == 0 for value in offsets),
        "late": sum(value > 0 for value in offsets),
        "min": min(offsets) if offsets else None,
        "median": float(statistics.median(offsets)) if offsets else None,
        "max": max(offsets) if offsets else None,
    }


def evaluate_alert_episodes(
    state_days: Sequence[str],
    alerts: Sequence[Mapping[str, Any]],
    events: Sequence[Mapping[str, Any]],
    window_state_days: int = 5,
    rules: Sequence[str] = DEFAULT_RULES,
) -> dict[str, Any]:
    """Evaluate deterministic one-to-one event/episode associations per rule.

    Episode time is its first alert state day. Negative offsets are early, zero is
    the event anchor state day, and positive offsets are late. Unmatched episodes
    are called unassociated, never automatically labelled false positives.
    """
    days = _state_days(state_days)
    selected_rules = _rules(rules)
    if not isinstance(window_state_days, int) or isinstance(window_state_days, bool) or window_state_days < 0:
        raise ValueError("匹配窗口必须是非负整数状态日")
    episodes = group_alert_episodes(days, alerts, selected_rules)
    episodes_by_rule: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for episode in episodes:
        episodes_by_rule[episode["rule"]].append(episode)

    normalized_events: list[dict[str, Any]] = []
    event_ids: set[str] = set()
    for event in events:
        event_id = str(event.get("event_id", ""))
        category = str(event.get("category", ""))
        if not event_id or not category:
            raise ValueError("事件必须包含 event_id 和 category")
        if event_id in event_ids:
            raise ValueError(f"event_id 不能重复: {event_id}")
        event_ids.add(event_id)
        event_date = _iso_date(event.get("event_date"), "事件公开日期")
        applicable = event.get("applicable_rules")
        if not isinstance(applicable, (list, tuple)) or not applicable:
            raise ValueError(f"事件必须显式声明适用规则: {event_id}")
        unknown = set(applicable) - set(selected_rules)
        if unknown:
            raise ValueError(f"事件包含未登记适用规则: {event_id}:{sorted(unknown)}")
        if len(set(applicable)) != len(applicable):
            raise ValueError(f"事件适用规则不能重复: {event_id}")
        normalized_events.append({
            "event_id": event_id,
            "category": category,
            "event_date": event_date,
            "applicable_rules": tuple(str(rule) for rule in applicable),
            "anchor_index": _event_anchor(event_date, days) if days else None,
            "anchor_date": days[_event_anchor(event_date, days)] if days else None,
        })

    raw_counts = {rule: 0 for rule in selected_rules}
    for alert in alerts:
        rule = str(alert.get("rule", ""))
        if rule in raw_counts:
            raw_counts[rule] += 1

    results: dict[str, Any] = {}
    for rule in selected_rules:
        rule_episodes = episodes_by_rule[rule]
        rule_events = sorted(
            (event for event in normalized_events if rule in event["applicable_rules"]),
            key=lambda event: (event["event_date"], event["event_id"]),
        )
        candidates = []
        for event in rule_events:
            for episode in rule_episodes:
                if event["anchor_index"] is None:
                    continue
                offset = episode["start_index"] - event["anchor_index"]
                if abs(offset) <= window_state_days:
                    candidates.append({
                        "event": event,
                        "episode": episode,
                        "offset_state_days": offset,
                    })
        candidates.sort(key=lambda item: (
            abs(item["offset_state_days"]),
            item["episode"]["start_date"],
            item["event"]["event_id"],
        ))
        matched_event_ids: set[str] = set()
        matched_episode_ids: set[str] = set()
        matches: list[dict[str, Any]] = []
        conflicts: list[dict[str, Any]] = []
        for candidate in candidates:
            event = candidate["event"]
            episode = candidate["episode"]
            event_matched = event["event_id"] in matched_event_ids
            episode_matched = episode["episode_id"] in matched_episode_ids
            base = {
                "event_id": event["event_id"],
                "episode_id": episode["episode_id"],
                "offset_state_days": candidate["offset_state_days"],
            }
            if event_matched or episode_matched:
                conflicts.append({
                    **base,
                    "reason": "event_and_episode_already_matched" if event_matched and episode_matched
                    else "event_already_matched" if event_matched else "episode_already_matched",
                })
                continue
            matched_event_ids.add(event["event_id"])
            matched_episode_ids.add(episode["episode_id"])
            matches.append({
                **base,
                "rule": rule,
                "category": event["category"],
                "event_date": event["event_date"],
                "event_anchor_date": event["anchor_date"],
                "episode_start_date": episode["start_date"],
                "episode_end_date": episode["end_date"],
                "timing": "early" if candidate["offset_state_days"] < 0
                else "on_event_state_day" if candidate["offset_state_days"] == 0 else "late",
            })
        matches.sort(key=lambda item: (item["episode_start_date"], item["event_id"]))
        unmatched_episodes = [
            {key: episode[key] for key in ("episode_id", "start_date", "end_date", "alert_count")}
            for episode in rule_episodes if episode["episode_id"] not in matched_episode_ids
        ]
        unmatched_events = [
            {key: event[key] for key in ("event_id", "category", "event_date", "anchor_date")}
            for event in rule_events if event["event_id"] not in matched_event_ids
        ]
        not_applicable_events = [
            {
                "event_id": event["event_id"],
                "category": event["category"],
                "event_date": event["event_date"],
                "applicable_rules": list(event["applicable_rules"]),
            }
            for event in sorted(normalized_events, key=lambda item: (item["event_date"], item["event_id"]))
            if rule not in event["applicable_rules"]
        ]
        offsets = [match["offset_state_days"] for match in matches]
        episode_count = len(rule_episodes)
        event_count = len(rule_events)
        results[rule] = {
            "raw_daily_alert_count": raw_counts[rule],
            "episode_count": episode_count,
            "event_count": event_count,
            "matched_episode_count": len(matched_episode_ids),
            "matched_event_count": len(matched_event_ids),
            "episode_precision": len(matched_episode_ids) / episode_count if episode_count else None,
            "event_recall": len(matched_event_ids) / event_count if event_count else None,
            "unassociated_episode_count": len(unmatched_episodes),
            "unassociated_episodes_per_100_state_days": len(unmatched_episodes) * 100 / len(days) if days else None,
            "lead_lag_state_days": _offset_summary(offsets),
            "episodes": rule_episodes,
            "matches": matches,
            "conflicts": conflicts,
            "unassociated_episodes": unmatched_episodes,
            "unmatched_events": unmatched_events,
            "not_applicable_events": not_applicable_events,
        }

    return {
        "schema_version": 1,
        "matching_version": ALERT_EPISODE_VERSION,
        "window_state_days": window_state_days,
        "state_days": {
            "count": len(days),
            "first": days[0] if days else None,
            "last": days[-1] if days else None,
        },
        "input_digests": {
            "algorithm": "sha256",
            "state_days": _json_digest(days),
            "alerts": _json_digest(_canonical_records(alerts)),
            "events": _json_digest(_canonical_records(events)),
        },
        "rules": results,
        "metric_definitions": {
            "episode_time": "episode 以同规则连续状态日预警的首日作为匹配时间；不同规则不合并。",
            "event_anchor": "公开日期对应首个不早于公开日期的状态日；晚于最后状态日时锚定最后状态日。",
            "offset_state_days": "episode 首日索引减事件锚点索引；负数为提前，零为事件锚点当日，正数为滞后。",
            "episode_precision": "已关联 episode 数 / 全部 episode 数；事件集覆盖不足时只表示关联比例，不等于无误报。",
            "event_recall": "已关联事件数 / 该规则适用事件数；无适用事件时为 null。",
        },
        "limitations": [
            "未关联 episode 不自动称为误报，只有事件集覆盖充分且类别适用时才可进一步解释。",
            "±N 状态日窗口包含事件后日期时，结果称为事件关联，不称为纯预测准确率。",
            "本算法不生成、审核或替代真实事件标注与独立复核。",
        ],
    }
