"""Measure repeated keep-alive API loads through a running Nginx/multi-service stack.

Runs outside the service processes (typically an isolated container on the Compose
network). It never reads production accounts or prints credentials; if an explicit
disposable auth database path is supplied, it creates unique synthetic accounts there.
"""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import http.client
import json
import math
import multiprocessing as mp
import os
from pathlib import Path
import secrets
import socket
import sys
from time import perf_counter, time
from urllib.parse import urlsplit

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT), str(ROOT / "server")]

from app.core.auth import AuthStore
from app.core.observability import REQUEST_ID_PATTERN
from server.benchmarks.api_performance import SCENARIOS, summarize
from server.benchmarks.independent_user_performance import execute_mixed, execute_persistent

_WORKER_BARRIER = None
KEEP_ALIVE = "keep_alive_per_user"
NEW_CONNECTION = "new_connection_per_request"
_SPAN_FIELDS = (
    "total_ms", "auth_ms", "governance_ms", "handler_ms", "proxy_ms",
    "asgi_to_middleware_ms", "asgi_to_headers_ms", "asgi_output_overhead_ms",
    "asgi_entered_unix_ms", "asgi_headers_unix_ms",
)
_EPOCH_FIELDS = {"asgi_entered_unix_ms", "asgi_headers_unix_ms"}
_SERVICES = {"marketlens-api", "marketlens-feature", "marketlens-alert", "marketlens-data", "marketlens-replay"}


def _init_worker(barrier):
    global _WORKER_BARRIER
    _WORKER_BARRIER = barrier


def _worker(base_url, paths, tokens, rounds, timeout, mode, capture_request_ids):
    barrier = _WORKER_BARRIER
    parsed = urlsplit(base_url)
    port = parsed.port or (443 if parsed.scheme == "https" else 80)
    resolved = socket.getaddrinfo(parsed.hostname, port, type=socket.SOCK_STREAM)[0][4][0]
    host_header = parsed.netloc

    def new_request(item):
        token, path = item
        started = perf_counter()
        started_wall_ms = time() * 1000
        headers_wall_ms = None
        connect_ms = None
        timing = nginx = request_id = None
        status = 0
        connection = http.client.HTTPConnection(resolved, port, timeout=timeout)
        try:
            connection.connect()
            connect_ms = (perf_counter() - started) * 1000
            connection.request("GET", path, headers={
                "Accept": "application/json", "Host": host_header, "Authorization": "Bearer " + token})
            response = connection.getresponse()
            headers_wall_ms = time() * 1000
            status = response.status
            timing = response.getheader("X-MarketLens-Timing")
            nginx = response.getheader("X-Nginx-Timing")
            if capture_request_ids:
                request_id = response.getheader("X-Request-ID")
            response.read()
        except (OSError, http.client.HTTPException):
            status = 0
        finally:
            connection.close()
        return ((perf_counter() - started) * 1000, status, path, timing, nginx,
                started_wall_ms, headers_wall_ms, connect_ms, request_id)

    def per_user(user_index):
        connection = http.client.HTTPConnection(resolved, port, timeout=timeout)
        rows = []
        try:
            for round_index in range(rounds):
                path = paths[(user_index + round_index) % len(paths)]
                begin = perf_counter()
                started_wall_ms = time() * 1000
                headers_wall_ms = None
                timing = nginx = request_id = None
                try:
                    connection.request("GET", path, headers={
                        "Accept": "application/json", "Host": host_header,
                        "Authorization": "Bearer " + tokens[user_index]})
                    response = connection.getresponse()
                    headers_wall_ms = time() * 1000
                    timing = response.getheader("X-MarketLens-Timing")
                    nginx = response.getheader("X-Nginx-Timing")
                    if capture_request_ids:
                        request_id = response.getheader("X-Request-ID")
                    response.read()
                    status = response.status
                except (OSError, http.client.HTTPException):
                    status = 0
                    connection.close()
                    connection = http.client.HTTPConnection(resolved, port, timeout=timeout)
                rows.append(((perf_counter() - begin) * 1000, status, path, timing, nginx,
                             started_wall_ms, headers_wall_ms, None, request_id))
        finally:
            connection.close()
        return rows

    if mode == NEW_CONNECTION:
        assignments = [(tokens[index % len(tokens)], paths[(index % len(tokens) + index // len(tokens)) % len(paths)])
                       for index in range(len(tokens) * rounds)]
        barrier.wait(timeout=60)
        started = perf_counter()
        with ThreadPoolExecutor(max_workers=len(tokens)) as pool:
            rows = list(pool.map(new_request, assignments))
    else:
        barrier.wait(timeout=60)
        started = perf_counter()
        with ThreadPoolExecutor(max_workers=len(tokens)) as pool:
            rows = [item for group in pool.map(per_user, range(len(tokens))) for item in group]
    return rows, perf_counter() - started


def _rows_summary(rows, elapsed):
    result = summarize([row[0] for row in rows], [row[1] for row in rows], elapsed)
    result["wall_ms"] = round(elapsed * 1000, 3)
    result["p95_within_50ms"] = result["latency_ms"]["p95"] < 50
    result["hop_timing"] = _hop_summary(rows)
    result["scenarios"] = {}
    for path in sorted({row[2] for row in rows}):
        selected = [row for row in rows if row[2] == path]
        result["scenarios"][path] = summarize([row[0] for row in selected], [row[1] for row in selected])
        result["scenarios"][path]["hop_timing"] = _hop_summary(selected)
    return result


def _nginx_timing(header: str | None) -> dict[str, float]:
    timing = {}
    for part in (header or "").split(";"):
        key, separator, values = part.partition("=")
        key = key.strip()
        if not separator or key not in {"request", "upstream", "connect", "header", "now"}:
            continue
        # Nginx joins attempts with commas and upstream groups with " : ".
        for attempt in reversed(values.replace(" : ", ",").split(",")):
            try:
                milliseconds = float(attempt) * 1000
            except ValueError:
                continue
            if math.isfinite(milliseconds) and milliseconds >= 0:
                timing[key] = milliseconds
                break
    return timing


def _service_timing(header: str | None) -> list[dict]:
    try:
        spans = json.loads(header or "[]")
    except ValueError:
        return []
    if not isinstance(spans, list):
        return []
    fields = []
    for span in spans:
        if isinstance(span, dict) and isinstance(span.get("service"), str):
            times = {name: float(span[name]) for name in _SPAN_FIELDS
                     if type(span.get(name)) in (float, int) and math.isfinite(span[name])}
            fields.append({"service": span["service"], **times})
    return fields


def _request_sample(row, mode: str) -> dict:
    client_ms, status, path, spans, nginx, started_ms, headers_ms, connect_ms, request_id = row
    services = [span for span in _service_timing(spans) if span["service"] in _SERVICES]
    timing = _nginx_timing(nginx)
    backend = next((span for span in reversed(services) if span["service"] == "marketlens-api"), {})
    asgi_entered = backend.get("asgi_entered_unix_ms")
    nginx_start = timing["now"] - timing["request"] if {"now", "request"} <= timing.keys() else None
    derived = {}
    if asgi_entered is not None:
        derived["client_to_backend_asgi_ms"] = asgi_entered - started_ms
    if nginx_start is not None:
        derived["client_to_nginx_start_estimate_ms"] = nginx_start - started_ms
        if asgi_entered is not None:
            derived["nginx_start_to_backend_asgi_estimate_ms"] = asgi_entered - nginx_start
    return {
        "mode": mode, "http_status": status, "path": path, "client_elapsed_ms": client_ms,
        "request_id": request_id if request_id and REQUEST_ID_PATTERN.fullmatch(request_id) else None,
        "client_start_unix_ms": started_ms, "client_headers_unix_ms": headers_ms,
        "client_connect_ms": connect_ms,
        "nginx": timing, "services": services, "derived": derived,
    }


def _write_request_samples(path: Path, runs) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("x", encoding="utf-8", newline="\n") as output:
        for run, mode, rows in runs:
            for row in rows:
                sample = {"run": run, **_request_sample(row, mode)}
                output.write(json.dumps(sample, allow_nan=False) + "\n")


def _hop_summary(rows):
    spans: dict[str, dict[str, list[float]]] = {}
    nginx: dict[str, list[float]] = {}
    derived: dict[str, list[float]] = {}
    for row in rows:
        service_timing = _service_timing(row[3] if len(row) > 3 else None)
        for span in service_timing:
            service = span["service"]
            for field in _SPAN_FIELDS:
                if field not in _EPOCH_FIELDS and field in span:
                    spans.setdefault(service, {}).setdefault(field, []).append(span[field])
        backend = next((span for span in reversed(service_timing) if span["service"] == "marketlens-api"), {})
        own_asgi_ms = backend.get("asgi_to_headers_ms")
        own_entry_epoch_ms = backend.get("asgi_entered_unix_ms")
        own_headers_epoch_ms = backend.get("asgi_headers_unix_ms")
        nginx_values = _nginx_timing(row[4] if len(row) > 4 else None)
        for key, value in nginx_values.items():
            if key != "now":
                nginx.setdefault(key, []).append(value)
        client_ms = float(row[0])
        started_wall_ms = float(row[5]) if len(row) > 5 and row[5] is not None else None
        headers_wall_ms = float(row[6]) if len(row) > 6 and row[6] is not None else None
        if len(row) > 7 and row[6] is not None and row[7] is not None:
            derived.setdefault("client_connect_ms", []).append(float(row[7]))
        if own_asgi_ms is not None:
            derived.setdefault("client_minus_asgi_headers_ms", []).append(client_ms - own_asgi_ms)
        if own_entry_epoch_ms is not None and started_wall_ms is not None:
            derived.setdefault("client_request_to_backend_asgi_entry_ms", []).append(
                own_entry_epoch_ms - started_wall_ms)
        if own_headers_epoch_ms is not None and headers_wall_ms is not None:
            derived.setdefault("backend_asgi_headers_to_client_headers_ms", []).append(
                headers_wall_ms - own_headers_epoch_ms)
        if nginx_values:
            if "request" in nginx_values:
                derived.setdefault("client_minus_nginx_request_ms", []).append(client_ms - nginx_values["request"])
            if "request" in nginx_values and "upstream" in nginx_values:
                derived.setdefault("nginx_request_minus_upstream_ms", []).append(
                    nginx_values["request"] - nginx_values["upstream"])
            if "header" in nginx_values and "connect" in nginx_values:
                derived.setdefault("upstream_header_minus_connect_ms", []).append(
                    nginx_values["header"] - nginx_values["connect"])
            if own_asgi_ms is not None and "header" in nginx_values:
                derived.setdefault("nginx_header_minus_asgi_headers_ms", []).append(
                    nginx_values["header"] - own_asgi_ms)
            if "now" in nginx_values and own_headers_epoch_ms is not None:
                derived.setdefault("backend_asgi_headers_to_nginx_now_ms", []).append(
                    nginx_values["now"] - own_headers_epoch_ms)
            if "now" in nginx_values and headers_wall_ms is not None:
                derived.setdefault("nginx_now_to_client_headers_ms", []).append(
                    headers_wall_ms - nginx_values["now"])
            if "now" in nginx_values and "request" in nginx_values:
                derived.setdefault("client_headers_to_nginx_request_start_ms", []).append(
                    headers_wall_ms - (nginx_values["now"] - nginx_values["request"])
                    if headers_wall_ms is not None else 0.0)

    def summarize_values(values):
        if not values:
            return None
        ordered = sorted(values)
        def quantile(q):
            return round(ordered[max(0, int(len(ordered) * q + 0.999999) - 1)], 3)
        return {"p50": quantile(0.5), "p95": quantile(0.95), "p99": quantile(0.99), "count": len(ordered)}
    return {
        "services": {service: {field: summarize_values(values) for field, values in fields.items()}
                     for service, fields in spans.items()},
        "nginx": {key: summarize_values(values) for key, values in nginx.items()},
        "derived": {key: summarize_values(values) for key, values in derived.items()},
    }


def run_multiprocess(base_url, paths, tokens, rounds, timeout, processes, mode, capture_request_ids):
    context = mp.get_context("spawn")
    barrier = context.Barrier(processes)
    chunks = [tokens[index::processes] for index in range(processes)]
    with context.Pool(processes, initializer=_init_worker, initargs=(barrier,)) as pool:
        results = pool.starmap(
            _worker,
            [(base_url, paths, chunk, rounds, timeout, mode, capture_request_ids) for chunk in chunks])
    rows = [row for worker_rows, _ in results for row in worker_rows]
    elapsed = max(worker_elapsed for _, worker_elapsed in results)
    return _rows_summary(rows, elapsed), rows


def _evaluate_target(persistent_runs, users: int, rounds: int) -> dict[str, bool]:
    expected = users * rounds
    checks = {
        "independent_users_above_100": users >= 101,
        "multiple_runs": len(persistent_runs) >= 2,
        "all_requests_successful": all(run["requests"] == run["successful"] == expected for run in persistent_runs),
        "api_p95_below_50ms": all(run["p95_within_50ms"] for run in persistent_runs),
        "nginx_observed": all(
            run["hop_timing"]["nginx"].get("request", {}).get("count") == expected for run in persistent_runs),
    }
    return {**checks, "passes_provisional_target": all(checks.values())}


def provision_tokens(path: Path, users: int, prefix: str) -> list[str]:
    if os.getenv("FORMAL_BENCH_ALLOW_SYNTHETIC_USERS") != "1":
        raise RuntimeError("set FORMAL_BENCH_ALLOW_SYNTHETIC_USERS=1 for disposable auth database")
    store = AuthStore(path)
    password = secrets.token_urlsafe(24)
    tokens = []
    try:
        for index in range(users):
            username = f"formalbench-{prefix}-{index:03d}"
            store.save_user("benchmark", username, password, "observer", ["market", "catalog"], True, create=True)
            tokens.append(store.login(username, password))
    finally:
        store.close()
    return tokens


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", default="http://frontend:8080")
    parser.add_argument("--users", type=int, default=101)
    parser.add_argument("--rounds", type=int, default=5, help="requests per user in each run")
    parser.add_argument("--runs", type=int, default=3, help="complete keep-alive runs (one is diagnostic only)")
    parser.add_argument("--include-new-connections", action="store_true",
                        help="measure a separate new-connection run after keep-alive acceptance")
    parser.add_argument("--warmup", type=int, default=10)
    parser.add_argument("--timeout", type=float, default=10)
    parser.add_argument("--tokens-file", type=Path)
    parser.add_argument("--auth-database", type=Path)
    parser.add_argument("--client-processes", type=int, default=8)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--request-samples", type=Path, help="export per-request JSONL with run numbers")
    args = parser.parse_args()
    if args.users < 101 or args.rounds < 5 or min(args.runs, args.warmup, args.timeout) <= 0:
        parser.error("require at least 101 users, at least five requests per user, and positive runs/warmup/timeout")
    if not 1 <= args.client_processes <= args.users:
        parser.error("--client-processes must be between one and the number of users")
    if args.request_samples is not None:
        if args.request_samples.exists() or args.request_samples.resolve() == args.output.resolve():
            parser.error("--request-samples must use a new path separate from --output")
    if args.auth_database:
        prefix = secrets.token_hex(4)
        tokens = provision_tokens(args.auth_database, args.users, prefix)
    elif args.tokens_file:
        tokens = json.loads(args.tokens_file.read_text(encoding="utf-8"))
        if not isinstance(tokens, list) or len(tokens) < args.users:
            raise ValueError("tokens file has too few tokens")
        tokens = tokens[:args.users]
    else:
        parser.error("provide --auth-database or --tokens-file")
    if any(not isinstance(item, str) or not item for item in tokens) or len(set(tokens)) != args.users:
        parser.error("provide one distinct synthetic session per user")

    paths = list(SCENARIOS.values())
    capture_samples = args.request_samples is not None
    runs = []
    samples = []
    for run in range(1, args.runs + 1):
        execute_persistent(args.base_url, paths, tokens, args.warmup, args.timeout)
        summary, rows = run_multiprocess(
            args.base_url, paths, tokens, args.rounds, args.timeout, args.client_processes, KEEP_ALIVE, capture_samples)
        runs.append({"run": run, **summary})
        if capture_samples:
            samples.append((run, "keep_alive", rows))

    report = {
        "report_type": "formal_nginx_multiservice_api_performance",
        "report_schema_version": 2,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "base_url": args.base_url,
        "users": args.users,
        "rounds": args.rounds,
        "warmup_rounds": args.warmup,
        "client_processes": args.client_processes,
        "scenarios": SCENARIOS,
        "acceptance_mode": KEEP_ALIVE,
        "keep_alive_runs": runs,
        "target_evaluation": _evaluate_target(runs, args.users, args.rounds),
        "note": "isolated Compose Nginx -> backend -> data/feature/alert service path; synthetic accounts; zero think time",
    }
    if args.include_new_connections:
        execute_mixed(args.base_url, paths, tokens, args.warmup, args.timeout)
        summary, rows = run_multiprocess(
            args.base_url, paths, tokens, args.rounds, args.timeout, args.client_processes, NEW_CONNECTION, capture_samples)
        report["new_connection_diagnostic"] = summary
        if capture_samples:
            samples.append((1, "new_connection", rows))
    if args.request_samples is not None:
        _write_request_samples(args.request_samples, samples)
        report["request_samples"] = str(args.request_samples)

    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({
        "output": str(args.output),
        "keep_alive_runs": [
            {"run": item["run"], "statuses": item["statuses"], "p95_ms": item["latency_ms"]["p95"],
             "throughput_requests_per_second": item["throughput_requests_per_second"]} for item in runs],
        "passes_provisional_target": report["target_evaluation"]["passes_provisional_target"],
    }, ensure_ascii=False))


if __name__ == "__main__":
    main()
