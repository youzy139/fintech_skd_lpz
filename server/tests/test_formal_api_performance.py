import json
import sys

import pytest

from server.benchmarks import formal_api_performance as benchmark


def test_nginx_timing_preserves_last_numeric_attempt_and_ignores_bad_fields():
    nginx = "header=0.005, - : 0.012, -;connect=-;upstream=bad, 0.010;request=0.015;now=123.4"
    report = benchmark._hop_summary([(16, 200, "/api/assets", None, nginx)])
    assert report["nginx"]["header"]["p95"] == 12
    assert report["nginx"]["upstream"]["p95"] == 10
    assert "connect" not in report["nginx"]
    assert "now" not in report["nginx"]
    assert benchmark._hop_summary([(1, 502, "/api/assets", None, "header=NaN;upstream=inf")])["nginx"] == {}


def test_export_uses_only_request_diagnostics_and_preserves_failed_requests(tmp_path):
    path = tmp_path / "samples.jsonl"
    spans = json.dumps([{"service": "marketlens-api", "asgi_entered_unix_ms": 10015,
                         "asgi_to_headers_ms": 9, "extra": "discard"}])
    new_row = (25, 200, "/api/assets", spans, "request=0.020;header=0.015;now=10.025",
               10000, 10024, 3, "report-1")
    keep_row = (40, 0, "/api/alerts?limit=100", None, None, 11000, None, None, "bad id")
    benchmark._write_request_samples(path, [(1, "new_connection", [new_row]), (2, "keep_alive", [keep_row])])
    first, second = map(json.loads, path.read_text(encoding="utf-8").splitlines())
    assert first["request_id"] == "report-1"
    assert first["services"] == [{"service": "marketlens-api", "asgi_entered_unix_ms": 10015,
                                   "asgi_to_headers_ms": 9}]
    assert first["derived"] == {
        "client_to_backend_asgi_ms": 15.0,
        "client_to_nginx_start_estimate_ms": 5.0,
        "nginx_start_to_backend_asgi_estimate_ms": 10.0,
    }
    assert second["run"] == 2
    assert second["mode"] == "keep_alive"
    assert second["http_status"] == 0
    assert second["request_id"] is None
    assert second["derived"] == {}
    with pytest.raises(FileExistsError):
        benchmark._write_request_samples(path, [])


def passing_run():
    return {
        "requests": 505, "successful": 505, "statuses": {"200": 505},
        "latency_ms": {"p95": 49.9}, "p95_within_50ms": True, "throughput_requests_per_second": 2500,
        "hop_timing": {"nginx": {"request": {"count": 505}}},
    }


@pytest.mark.parametrize("options, expected", [
    ([], ["warm-keep", "keep", "warm-keep", "keep", "warm-keep", "keep"]),
    (["--include-new-connections"], ["warm-keep", "keep", "warm-keep", "keep", "warm-keep", "keep", "warm-new", "new"]),
])
def test_cli_keep_alive_is_the_only_acceptance_mode(monkeypatch, tmp_path, options, expected):
    output = tmp_path / "result.json"
    calls = []
    monkeypatch.setattr(sys, "argv", ["benchmark", "--auth-database", "unused", "--output", str(output), *options])
    monkeypatch.setattr(benchmark, "provision_tokens", lambda path, users, prefix: [f"synthetic-{i}" for i in range(users)])
    monkeypatch.setattr(benchmark, "execute_persistent", lambda *args: calls.append("warm-keep"))
    monkeypatch.setattr(benchmark, "execute_mixed", lambda *args: calls.append("warm-new"))

    def measure(url, paths, sessions, rounds, timeout, processes, mode, capture):
        assert url == "http://frontend:8080"
        assert len(sessions) == 101 and rounds == 5 and processes == 8
        calls.append("keep" if mode == benchmark.KEEP_ALIVE else "new")
        summary = passing_run()
        if mode == benchmark.NEW_CONNECTION:
            summary.update(successful=504, p95_within_50ms=False)
        return summary, []

    monkeypatch.setattr(benchmark, "run_multiprocess", measure)
    benchmark.main()

    report = json.loads(output.read_text(encoding="utf-8"))
    assert calls == expected
    assert report["acceptance_mode"] == benchmark.KEEP_ALIVE
    assert report["target_evaluation"]["passes_provisional_target"] is True
    assert len(report["keep_alive_runs"]) == 3
    assert ("new_connection_diagnostic" in report) == bool(options)


@pytest.mark.parametrize("failed_run", [
    {"p95_within_50ms": False},
    {"successful": 504},
    {"requests": 504, "successful": 504},
    {"hop_timing": {"nginx": {}}},
])
def test_one_incomplete_or_slow_run_fails_acceptance(failed_run):
    measurement = [passing_run(), {**passing_run(), **failed_run}]
    assert benchmark._evaluate_target(measurement, 101, 5)["passes_provisional_target"] is False


def test_single_passing_run_does_not_establish_stability():
    result = benchmark._evaluate_target([passing_run()], 101, 5)
    assert result["api_p95_below_50ms"] is True
    assert result["multiple_runs"] is False
    assert result["passes_provisional_target"] is False
