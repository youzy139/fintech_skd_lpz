from __future__ import annotations

import json
import os
from pathlib import Path

from fastapi.testclient import TestClient

import app.api.system as system_api
from app.main import create_app
from app.services.feature_visible_profiles import PROFILES_VERSION, load_feature_visible_profiles
from server.tests.test_api import fake_service


def profile_report(rate_per_lane: int, *, run: str, complete: bool = True,
                   assets: int = 39, throughput: float = 104003.8,
                   p95: float = 590.903, records: int = 2_080_000) -> dict:
    return {
        "benchmark": "FEATURE_VISIBLE",
        "run": run,
        "complete": complete,
        "started_utc": "2026-12-21T09:01:33.818350+00:00",
        "records": records,
        "workload": {"lanes": 8, "seconds": 20, "rate_per_lane": rate_per_lane,
                     "assets": assets, "redis_batch": 256},
        "steady": {
            "feature_visible_per_s": throughput,
            "offered_per_s": throughput - 1,
            "input_to_feature_visible_ms": {"p95": p95, "p99": p95 + 1},
            "backlog_at_start": 10,
            "backlog_at_end": 8,
            "backlog_change": -2,
        },
        "readback": {"records": records},
        "reference_targets": {"throughput_over_100k": throughput > 100_000,
                              "p95_under_100ms": p95 < 100, "backlog_not_growing": True},
    }


def write_report(root: Path, run: str, payload: dict, mtime: float) -> Path:
    path = root / run / "report.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload), encoding="utf-8")
    os.utime(path, (mtime, mtime))
    return path


def test_loader_selects_latest_complete_throughput_and_latency_reports(tmp_path):
    root = tmp_path / "feature-visible"
    write_report(root, "old-throughput", profile_report(13000, run="old-throughput", throughput=100_000.0), 100)
    write_report(root, "new-throughput", profile_report(13000, run="new-throughput"), 300)
    write_report(root, "incomplete-throughput", profile_report(13000, run="incomplete-throughput", complete=False), 400)
    write_report(root, "mismatched-throughput", profile_report(13000, run="mismatched-throughput", assets=3), 500)
    write_report(root, "latency", profile_report(5000, run="latency", throughput=40_003.0, p95=6.92, records=800_000), 200)

    result = load_feature_visible_profiles(tmp_path / "market.db")

    assert result["report_type"] == "feature_visible_profiles"
    assert result["report_version"] == PROFILES_VERSION
    assert [item["profile"] for item in result["profiles"]] == ["throughput", "latency"]
    throughput, latency = result["profiles"]
    assert throughput["run_id"] == "new-throughput"
    assert throughput["source"] == "local"
    assert throughput["workload"]["offered_per_s"] == 104_000
    assert throughput["steady"]["feature_visible_per_s"] == 104003.8
    assert throughput["steady"]["p95_ms"] == 590.903
    assert throughput["readback_records"] == 2_080_000
    assert throughput["reference_targets"]["throughput_over_100k"] is True
    assert throughput["reference_targets"]["p95_under_100ms"] is False
    assert latency["run_id"] == "latency"
    assert latency["workload"]["offered_per_s"] == 40_000
    assert latency["steady"]["feature_visible_per_s"] == 40_003.0
    assert latency["steady"]["p95_ms"] == 6.92
    assert "赛方允许吞吐与延迟分别测试，不要求同一负载同时达标" in result["note"]


def test_loader_keeps_missing_profiles_explicit_and_ignores_bad_reports(tmp_path):
    root = tmp_path / "feature-visible"
    (root / "broken").mkdir(parents=True)
    (root / "broken" / "report.json").write_text("not-json", encoding="utf-8")
    write_report(root, "incomplete", profile_report(5000, run="incomplete", complete=False), 10)

    result = load_feature_visible_profiles(tmp_path / "market.db", archive_path=tmp_path / "missing-archive.json")

    assert [item["available"] for item in result["profiles"]] == [False, False]
    assert all("尚无该档位" in item["message"] for item in result["profiles"])
    assert all(item["workload"]["offered_per_s"] > 0 for item in result["profiles"])
    assert result["limitations"]


def test_loader_falls_back_to_tracked_final_reports_when_local_reports_are_missing(tmp_path):
    result = load_feature_visible_profiles(tmp_path / "market.db")

    throughput, latency = result["profiles"]
    assert throughput["available"] is True
    assert throughput["source"] == "archive"
    assert throughput["run_id"] == "714316f2fa894e3299028b2e8f1e1c81"
    assert throughput["steady"]["feature_visible_per_s"] == 104054.8
    assert throughput["steady"]["p95_ms"] == 39.42198900001585
    assert throughput["git_revision"] == "7352885a1721305fe8b1aafa11c5871f535277d3"
    assert throughput["driver_sha256"] == "15f297e79f2b009f3bb1d3098aeb9fcb66799469e64084605988ab4c5c572674"
    assert throughput["reference_targets"] == {"throughput_over_100k": True, "p95_under_100ms": True, "backlog_not_growing": True}
    assert latency["available"] is True
    assert latency["source"] == "archive"
    assert latency["run_id"] == "c91bdd58824343388c8bed17f2dc3f5e"
    assert latency["steady"]["feature_visible_per_s"] == 40000.0
    assert latency["steady"]["p95_ms"] == 2.2929404499677726
    assert "随仓库交付" in result["note"]


def test_feature_visible_profiles_endpoint_returns_read_only_report(monkeypatch):
    expected = {"report_type": "feature_visible_profiles", "profiles": []}
    monkeypatch.setattr(system_api, "load_feature_visible_profiles", lambda _: expected)
    with TestClient(create_app(fake_service(), initialize=False)) as http:
        response = http.get("/api/system/feature-visible-profiles")
    assert response.status_code == 200
    assert response.json() == expected
