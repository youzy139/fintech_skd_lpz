from __future__ import annotations

import pytest

from server.benchmarks.sustained_replay_performance import (
    audit_results,
    execute_sustained,
    progress_sample,
    read_all_results,
    summarize_measurement,
)


def result_item(sequence: int, day: str, records: int = 10) -> dict:
    return {
        "sequence": sequence,
        "event_date": day,
        "result": {"event_time": day, "input_records": records, "replay_time": f"{day}T00:00:00Z"},
    }


def final_snapshot(results: list[dict], status: str = "completed") -> dict:
    return {
        "status": status,
        "total_days": len(results),
        "processed_days": len(results),
        "latest_result": results[-1]["result"],
        "event_stats": {"produced_events": len(results), "consumed_events": len(results), "duplicate_events": 0},
        "timing": {"total_day_ms": 300.0, "last_day": None},
    }


def test_result_audit_uses_every_persisted_day_and_detects_gaps():
    results = [result_item(1, "2026-04-27", 7), result_item(2, "2026-04-28", 11), result_item(3, "2026-04-29", 13)]
    audit = audit_results(results, 3)
    assert audit["complete"] is True
    assert audit["input_records"] == 31
    assert [item["input_records"] for item in audit["daily"]] == [7, 11, 13]
    assert len(audit["result_set_sha256"]) == 64

    broken = [results[0], results[0], result_item(4, "2026-04-26", -1)]
    audit = audit_results(broken, 3)
    assert audit["complete"] is False
    assert audit["missing_sequences"] == [2, 3]
    assert audit["unexpected_sequences"] == [4]
    assert audit["duplicate_sequences"] == [1]
    assert audit["duplicate_event_dates"] == ["2026-04-27"]
    assert audit["strictly_increasing_event_dates"] is False
    assert audit["invalid_input_record_sequences"] == [4]


def test_result_pagination_follows_cursor_and_rejects_stalled_pages():
    pages = {
        0: {"session_id": "s1", "results": [result_item(1, "2026-04-27"), result_item(2, "2026-04-28")], "next_sequence": 2, "has_more": True},
        2: {"session_id": "s1", "results": [result_item(3, "2026-04-29")], "next_sequence": 3, "has_more": False},
    }
    calls = []

    def request(opener, base_url, path, payload=None, timeout=60):
        after = int(path.split("after=")[1].split("&")[0])
        calls.append(after)
        return pages[after]

    results = read_all_results(None, "http://test", "s1", 1, page_size=2, request=request)
    assert [item["sequence"] for item in results] == [1, 2, 3]
    assert calls == [0, 2]

    pages[2] = {**pages[2], "results": [], "next_sequence": 2, "has_more": True}
    with pytest.raises(RuntimeError, match="分页游标未前进"):
        read_all_results(None, "http://test", "s1", 1, page_size=2, request=request)


def test_sustained_window_excludes_first_day_and_requires_duration_and_strict_target():
    results = [result_item(1, "2026-04-27", 10), result_item(2, "2026-04-28", 20), result_item(3, "2026-04-29", 30)]
    progress = [
        progress_sample({**final_snapshot(results), "status": "running", "processed_days": 1}, 1.0),
        progress_sample(final_snapshot(results), 3.0),
    ]
    summary = summarize_measurement(results, final_snapshot(results), progress, 1.0, 3.0, 2.0, 25)
    assert summary["overall_records_per_second"] == 20
    assert summary["sustained_records_excluding_first_day"] == 50
    assert summary["sustained_records_per_second"] == 25
    assert summary["target_evaluation"]["sustained_window_sufficient"] is True
    assert summary["target_evaluation"]["sustained_throughput_above_target"] is False
    assert summary["target_evaluation"]["completion_and_integrity_passed"] is True
    assert summary["target_evaluation"]["passes_provisional_target"] is False

    longer = summarize_measurement(results, final_snapshot(results), progress, 0.5, 3.0, 2.0, 19)
    assert longer["sustained_records_per_second"] == 20
    assert longer["target_evaluation"]["passes_provisional_target"] is True


def test_integrity_distinguishes_transport_duplicates_from_result_corruption():
    results = [result_item(1, "2026-04-27"), result_item(2, "2026-04-28")]
    final = final_snapshot(results)
    final["event_stats"]["duplicate_events"] = 1
    progress = [progress_sample(final, 1.0)]
    summary = summarize_measurement(results, final, progress, 0.2, 1.0, 0, 1)
    assert summary["duplicate_events"] == 1
    assert summary["result_audit"]["duplicate_sequences"] == []
    assert summary["target_evaluation"]["completion_and_integrity_passed"] is True

    final = final_snapshot(results)
    final["latest_result"] = {**final["latest_result"], "input_records": 999}
    summary = summarize_measurement(results, final, progress, 0.2, 1.0, 0, 1)
    assert summary["latest_result_matches_persisted_result"] is False
    assert summary["target_evaluation"]["completion_and_integrity_passed"] is False


def test_execute_reads_all_results_even_when_poll_skips_intermediate_days():
    results = [result_item(1, "2026-04-27", 7), result_item(2, "2026-04-28", 11), result_item(3, "2026-04-29", 13)]
    calls = {"detail": 0, "ticks": 0}

    def clock():
        calls["ticks"] += 1
        return calls["ticks"] * 0.1

    def request(opener, base_url, path, payload=None, timeout=60):
        if path == "/api/system/metrics":
            return {"request_count": 1, "error_count": 0, "server_error_count": 0}
        if path == "/api/replay/sessions":
            return {"id": "s1"}
        if path.endswith("/start"):
            snapshot = final_snapshot(results)
            return {**snapshot, "status": "running", "processed_days": 0, "latest_result": None, "event_stats": {"produced_events": 3, "consumed_events": 0, "duplicate_events": 0}}
        if path == "/api/replay/sessions/s1":
            calls["detail"] += 1
            snapshot = final_snapshot(results)
            if calls["detail"] == 1:
                return {**snapshot, "status": "running", "processed_days": 3}
            return snapshot
        if "/results?" in path:
            return {"session_id": "s1", "results": results, "next_sequence": 3, "has_more": False}
        raise AssertionError(path)

    context = {}
    summary = execute_sustained(
        None, "http://test", "local", "2026-04-27", "2026-04-29", 10, 5, 0.01, 0, 1,
        request=request, clock=clock, sleeper=lambda _: None, context=context,
    )
    assert calls["detail"] == 2
    assert context["persisted_result_count"] == 3
    assert summary["result_audit"]["complete"] is True
    assert summary["result_audit"]["input_records"] == 31
    assert summary["observed_day_timing"]["complete_coverage"] is False
    assert summary["target_evaluation"]["completion_and_integrity_passed"] is True
