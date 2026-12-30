from __future__ import annotations

import json

import pytest

from market_core.models.alert_episodes import evaluate_alert_episodes, group_alert_episodes, summarize_alert_episodes


def alert(day: str, rule: str = "HIGH_VOLATILITY") -> dict[str, str]:
    return {"date": day, "rule": rule}


def event(event_id: str, day: str, rules: list[str] | None = None) -> dict[str, object]:
    return {
        "event_id": event_id,
        "category": "synthetic-test-event",
        "event_date": day,
        "applicable_rules": ["HIGH_VOLATILITY"] if rules is None else rules,
    }


def test_consecutive_state_days_merge_within_each_rule_only():
    days = ["2024-01-01", "2024-01-02", "2024-01-05", "2024-01-06", "2024-01-08"]
    alerts = [
        alert("2024-01-01"), alert("2024-01-02"), alert("2024-01-05"),
        alert("2024-01-02", "HIGH_CORRELATION"), alert("2024-01-08"),
    ]
    episodes = group_alert_episodes(days, alerts)
    assert [(item["rule"], item["start_date"], item["end_date"], item["alert_count"]) for item in episodes] == [
        ("HIGH_CORRELATION", "2024-01-02", "2024-01-02", 1),
        ("HIGH_VOLATILITY", "2024-01-01", "2024-01-05", 3),
        ("HIGH_VOLATILITY", "2024-01-08", "2024-01-08", 1),
    ]


def test_episode_summary_is_recent_first_and_keeps_every_daily_alert():
    days = ["2024-01-01", "2024-01-02", "2024-01-05", "2024-01-08"]
    alerts = [
        {"date": "2024-01-01", "rule": "HIGH_VOLATILITY", "level": "high", "title": "波动", "evidence": "首日"},
        {"date": "2024-01-02", "rule": "HIGH_VOLATILITY", "level": "high", "title": "波动", "evidence": "次日"},
        {"date": "2024-01-01", "rule": "REGIME_CHANGE", "level": "info", "title": "切换", "evidence": "提示"},
        {"date": "2024-01-08", "rule": "HIGH_CORRELATION", "level": "medium", "title": "相关", "evidence": "尾部"},
    ]
    summary = summarize_alert_episodes(days, alerts)

    assert summary["raw_alert_count"] == 4
    assert summary["episode_count"] == 3
    assert summary["alerts_by_level"] == {"high": 2, "medium": 1, "info": 1}
    assert summary["episodes_by_level"] == {"high": 1, "medium": 1, "info": 1}
    assert [(item["rule"], item["start_date"], item["end_date"], item["alert_count"]) for item in summary["episodes"]] == [
        ("HIGH_CORRELATION", "2024-01-08", "2024-01-08", 1),
        ("HIGH_VOLATILITY", "2024-01-01", "2024-01-02", 2),
        ("REGIME_CHANGE", "2024-01-01", "2024-01-01", 1),
    ]
    volatility = summary["episodes"][1]
    assert [item["evidence"] for item in volatility["alerts"]] == ["首日", "次日"]
    assert volatility["first_alert"]["evidence"] == "首日"
    assert volatility["latest_alert"]["evidence"] == "次日"
    assert "不代表误报减少" in summary["limitations"][1]
    json.dumps(summary, allow_nan=False)


def test_one_to_one_conflicts_use_distance_then_earlier_episode_and_event_id():
    days = [f"2024-01-0{index}" for index in range(1, 6)]
    alerts = [alert("2024-01-02"), alert("2024-01-04")]
    events = [event("event-b", "2024-01-03"), event("event-a", "2024-01-03")]
    result = evaluate_alert_episodes(days, alerts, events, window_state_days=1)["rules"]["HIGH_VOLATILITY"]
    assert [(item["event_id"], item["episode_id"]) for item in result["matches"]] == [
        ("event-a", "HIGH_VOLATILITY:2024-01-02"),
        ("event-b", "HIGH_VOLATILITY:2024-01-04"),
    ]
    assert result["matched_event_count"] == 2
    assert len(result["conflicts"]) == 2

    single = evaluate_alert_episodes(days, alerts[:1], events, window_state_days=5)["rules"]["HIGH_VOLATILITY"]
    assert [item["event_id"] for item in single["matches"]] == ["event-a"]
    assert [item["event_id"] for item in single["unmatched_events"]] == ["event-b"]


def test_weekend_publication_uses_next_state_day_and_preserves_signed_offset():
    days = ["2024-01-01", "2024-01-02", "2024-01-05", "2024-01-08"]
    result = evaluate_alert_episodes(
        days, [alert("2024-01-05")], [event("weekend", "2024-01-06")], window_state_days=1,
    )["rules"]["HIGH_VOLATILITY"]
    assert result["matches"][0]["event_anchor_date"] == "2024-01-08"
    assert result["matches"][0]["offset_state_days"] == -1
    assert result["matches"][0]["timing"] == "early"
    assert result["lead_lag_state_days"] == {
        "count": 1, "early": 1, "on_event_state_day": 0, "late": 0,
        "min": -1, "median": -1.0, "max": -1,
    }


def test_metrics_keep_raw_alerts_unassociated_episodes_and_rule_applicability():
    days = ["2024-01-01", "2024-01-02", "2024-01-03", "2024-01-04"]
    alerts = [alert("2024-01-01"), alert("2024-01-02"), alert("2024-01-04")]
    result = evaluate_alert_episodes(days, alerts, [event("one", "2024-01-02")])
    volatility = result["rules"]["HIGH_VOLATILITY"]
    assert volatility["raw_daily_alert_count"] == 3
    assert volatility["episode_count"] == 2
    assert volatility["episode_precision"] == 0.5
    assert volatility["event_recall"] == 1
    assert volatility["unassociated_episode_count"] == 1
    assert volatility["unassociated_episodes_per_100_state_days"] == 25
    assert volatility["unassociated_episodes"][0]["episode_id"] == "HIGH_VOLATILITY:2024-01-04"
    assert result["rules"]["HIGH_CORRELATION"]["event_count"] == 0
    assert result["rules"]["HIGH_CORRELATION"]["event_recall"] is None
    assert result["rules"]["HIGH_CORRELATION"]["not_applicable_events"] == [{
        "event_id": "one", "category": "synthetic-test-event", "event_date": "2024-01-02",
        "applicable_rules": ["HIGH_VOLATILITY"],
    }]
    assert result["rules"]["REGIME_CHANGE"]["raw_daily_alert_count"] == 0


def test_empty_state_days_and_out_of_window_events_remain_explicitly_unmatched():
    empty = evaluate_alert_episodes([], [], [event("empty", "2024-01-02")])
    assert empty["state_days"] == {"count": 0, "first": None, "last": None}
    assert empty["rules"]["HIGH_VOLATILITY"]["unmatched_events"][0]["anchor_date"] is None
    assert empty["rules"]["HIGH_VOLATILITY"]["unassociated_episodes_per_100_state_days"] is None

    result = evaluate_alert_episodes(
        ["2024-01-01", "2024-01-02", "2024-01-03"], [alert("2024-01-01")],
        [event("later", "2024-01-03")], window_state_days=0,
    )["rules"]["HIGH_VOLATILITY"]
    assert result["matches"] == []
    assert result["unassociated_episode_count"] == 1
    assert result["unmatched_events"][0]["event_id"] == "later"
    json.dumps(result, allow_nan=False)


def test_input_order_does_not_change_reproducible_output():
    days = ["2024-01-03", "2024-01-01", "2024-01-02"]
    alerts = [alert("2024-01-03"), alert("2024-01-01"), alert("2024-01-02")]
    events = [event("b", "2024-01-02"), event("a", "2024-01-02")]
    first = evaluate_alert_episodes(days, alerts, events)
    second = evaluate_alert_episodes(list(reversed(days)), list(reversed(alerts)), list(reversed(events)))
    assert first == second
    assert first["input_digests"]["algorithm"] == "sha256"
    assert all(len(value) == 64 for key, value in first["input_digests"].items() if key != "algorithm")
    json.dumps(first, allow_nan=False)


@pytest.mark.parametrize("days,alerts,events,window,message", [
    (["2024-01-01", "2024-01-01"], [], [], 5, "状态日不能重复"),
    (["2024-01-01"], [alert("2024-01-01"), alert("2024-01-01")], [], 5, "同一规则和状态日"),
    (["2024-01-01"], [alert("2024-01-02")], [], 5, "不在状态日序列"),
    (["2024-01-01"], [], [event("a", "2024-01-01"), event("a", "2024-01-02")], 5, "event_id 不能重复"),
    (["2024-01-01"], [], [event("a", "2024-01-01", [])], 5, "适用规则"),
    (["2024-01-01"], [], [event("a", "2024-01-01", ["UNKNOWN"])], 5, "未登记适用规则"),
    (["2024-01-01"], [], [], -1, "非负整数"),
    (["2024-01-01"], [], [], True, "非负整数"),
])
def test_validation_rejects_ambiguous_or_invalid_inputs(days, alerts, events, window, message):
    with pytest.raises(ValueError, match=message):
        evaluate_alert_episodes(days, alerts, events, window_state_days=window)
