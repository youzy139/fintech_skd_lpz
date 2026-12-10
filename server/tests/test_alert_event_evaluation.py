from __future__ import annotations

import copy
import json
from datetime import date, timedelta
from types import SimpleNamespace

import pytest

from app.services.market import MarketService
from market_core.models.alert_evaluation import (
    ALERT_EVENT_EVALUATION_VERSION,
    build_alert_event_evaluation,
    fixed_interval_alerts,
)


def reviewed_event(event_id: str = "event-1", event_date: str = "2024-01-06", rule: str = "HIGH_VOLATILITY") -> dict:
    return {
        "event_id": event_id,
        "category": "synthetic-test",
        "event_date": event_date,
        "applicable_rules": [rule],
        "published_at": f"{event_date}T09:00:00+08:00",
        "timezone": "Asia/Shanghai",
        "window_start": "2024-01-01",
        "window_end": "2024-01-31",
        "source_url": "https://example.com/reviewed-event",
        "source_title": "合成契约测试事件，不是真实金融标注",
        "retrieved_at": "2024-02-01T09:00:00+08:00",
        "annotator": "annotator-a",
        "reviewer": "reviewer-b",
        "review_status": "approved",
        "asset_scope": ["TEST"],
        "relevance": "仅用于验证评估程序契约",
        "uncertainty": "不代表真实金融效果",
        "partition": "development",
    }


def inputs() -> tuple[list[dict], list[dict], list[dict]]:
    days = [(date(2024, 1, 1) + timedelta(days=index)).isoformat() for index in range(130)]
    states = [
        {"date": day, "model_version": "model-test", "trained_through": days[max(0, index - 1)]}
        for index, day in enumerate(days)
    ]
    alerts = [
        {"date": days[5], "rule": "HIGH_VOLATILITY", "rule_version": "rules-test"},
        {"date": days[6], "rule": "HIGH_VOLATILITY", "rule_version": "rules-test"},
        {"date": days[10], "rule": "HIGH_CORRELATION", "rule_version": "rules-test"},
        {"date": days[20], "rule": "REGIME_CHANGE", "rule_version": "rules-test"},
    ]
    return states, alerts, [reviewed_event(event_date=days[5])]


def test_reviewed_event_report_has_intervals_sensitivity_and_deterministic_baseline():
    states, alerts, events = inputs()
    pending = reviewed_event("pending-1", states[63]["date"], "REGIME_CHANGE")
    pending["review_status"] = "pending"
    report = build_alert_event_evaluation(states, alerts, [pending, *events], "annotation-test")

    assert report["evaluation_version"] == ALERT_EVENT_EVALUATION_VERSION
    assert report["event_set"]["approved_count"] == 1
    assert report["event_set"]["excluded_events"] == [{
        "event_id": "pending-1", "review_status": "pending", "reason": "review_status_not_approved",
    }]
    high_volatility = report["primary"]["rules"]["HIGH_VOLATILITY"]
    assert high_volatility["episode_count"] == 1
    assert high_volatility["raw_daily_alert_count"] == 2
    assert high_volatility["matched_event_count"] == 1
    assert high_volatility["event_recall"] == 1
    assert 0 < high_volatility["confidence_intervals"]["event_recall"]["lower"] < 1
    assert report["primary"]["rules"]["HIGH_CORRELATION"]["event_recall"] is None
    assert report["primary"]["rules"]["HIGH_CORRELATION"]["confidence_intervals"]["event_recall"] == {
        "lower": None, "upper": None, "confidence": 0.95, "method": "wilson-score",
    }
    assert list(report["sensitivity"]) == ["1", "10"]
    assert report["sensitivity"]["1"]["window_state_days"] == 1
    assert report["sensitivity"]["10"]["window_state_days"] == 10
    baseline = report["baseline"]["summary"]["rules"]["REGIME_CHANGE"]
    assert baseline["raw_daily_alert_count"] == 2
    assert baseline["episode_count"] == 2
    assert baseline["event_count"] == 0
    assert report["rule_versions"] == ["rules-test"]
    assert report["model_versions"] == ["model-test"]
    json.dumps(report, allow_nan=False)


def test_input_order_does_not_change_report_or_evaluation_id():
    states, alerts, events = inputs()
    pending = reviewed_event("pending-1", states[30]["date"], "REGIME_CHANGE")
    pending["review_status"] = "pending"
    first = build_alert_event_evaluation(states, alerts, [events[0], pending], "annotation-test")
    second = build_alert_event_evaluation(states, alerts, [pending, events[0]], "annotation-test")
    assert first == second
    assert first["evaluation_id"] == second["evaluation_id"]


@pytest.mark.parametrize("mutation, message", [
    (lambda event: event.update(reviewer="annotator-a"), "标注人与独立复核人不能相同"),
    (lambda event: event.update(source_url="ftp://example.com/event"), r"HTTP\(S\)"),
    (lambda event: event.update(source_url="https://"), r"HTTP\(S\)"),
    (lambda event: event.update(window_start="2024-02-01"), "公开日期必须位于研究窗口内"),
    (lambda event: event.update(event_date="2024-02-01"), "公开日期必须位于研究窗口内"),
    (lambda event: event.update(relevance=""), "缺少必填信息"),
    (lambda event: event.update(partition="unknown"), "事件分区必须是"),
])
def test_invalid_reviewed_event_is_rejected(mutation, message: str):
    states, alerts, events = inputs()
    mutation(events[0])
    with pytest.raises(ValueError, match=message):
        build_alert_event_evaluation(states, alerts, events, "annotation-test")


def test_only_unreviewed_events_do_not_produce_metrics():
    states, alerts, events = inputs()
    events[0]["review_status"] = "draft"
    with pytest.raises(ValueError, match="没有复核通过的事件"):
        build_alert_event_evaluation(states, alerts, events, "annotation-test")


def test_duplicate_reviewed_event_ids_are_rejected():
    states, alerts, events = inputs()
    duplicate = copy.deepcopy(events[0])
    duplicate["category"] = "another-category"
    with pytest.raises(ValueError, match="event_id 不能重复"):
        build_alert_event_evaluation(states, alerts, [events[0], duplicate], "annotation-test")


def test_fixed_interval_baseline_is_calendar_free_and_validated():
    days = [f"2024-01-{index:02d}" for index in range(1, 8)]
    assert fixed_interval_alerts(days, 3) == [
        {"date": "2024-01-03", "rule": "REGIME_CHANGE", "level": "baseline"},
        {"date": "2024-01-06", "rule": "REGIME_CHANGE", "level": "baseline"},
    ]
    with pytest.raises(ValueError, match="正整数"):
        fixed_interval_alerts(days, 0)
    with pytest.raises(ValueError, match="不能重复"):
        fixed_interval_alerts([days[0], days[0]], 3)


def test_market_service_binds_current_lineage_without_rebuilding_unchanged_rules():
    states, alerts, events = inputs()
    service = MarketService.__new__(MarketService)
    service.states = states
    service.alerts = alerts
    service.alert_rule_version = "rules-test"
    service.rule_manager = SimpleNamespace(current=lambda: {
        "version": "rules-test",
        "settings": {"volatility_quantile": 0.9, "correlation_quantile": 0.9, "minimum_history": 60, "regime_change_enabled": True},
    })
    service._feature_metadata = {
        "input_version": "input-test",
        "feature_contract": {"feature_version": "features-test"},
        "model_parameters": {"cluster_count": 3},
        "data_version": "data-test",
    }
    service.rebuild_alerts = lambda: (_ for _ in ()).throw(AssertionError("规则未变化时不应重建"))

    report = service.alert_event_evaluation({"annotation_version": "annotation-test", "events": events})
    assert report["lineage"]["input_version"] == "input-test"
    assert report["lineage"]["feature_version"] == "features-test"
    assert report["lineage"]["alert_rule_version"] == "rules-test"
    assert set(report["lineage"]["source_sha256"]) == {"alert_episodes.py", "alert_evaluation.py"}
    assert all(len(digest) == 64 for digest in report["lineage"]["source_sha256"].values())
