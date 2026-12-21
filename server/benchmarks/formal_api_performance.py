"""101 independent synthetic users against a running Nginx/multi-service stack.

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
import multiprocessing as mp
import os
from pathlib import Path
import secrets
import sys
from time import perf_counter
from urllib.parse import urlsplit

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT), str(ROOT / "server")]

from app.core.auth import AuthStore
from server.benchmarks.api_performance import SCENARIOS, call, summarize
from server.benchmarks.independent_user_performance import execute_mixed, execute_persistent

_WORKER_BARRIER = None


def _init_worker(barrier):
    global _WORKER_BARRIER
    _WORKER_BARRIER = barrier


def _worker(base_url, paths, tokens, rounds, timeout):
    barrier = _WORKER_BARRIER
    parsed = urlsplit(base_url)
    assignments = [(tokens[index % len(tokens)], paths[(index % len(tokens) + index // len(tokens)) % len(paths)])
                   for index in range(len(tokens) * rounds)]

    def new_request(item):
        token, path = item
        duration, status = call(base_url, path, token, timeout)
        return duration, status, path

    barrier.wait(timeout=60)
    new_started = perf_counter()
    with ThreadPoolExecutor(max_workers=len(tokens)) as pool:
        new_rows = list(pool.map(new_request, assignments))
    new_elapsed = perf_counter() - new_started
    barrier.wait(timeout=60)
    keep_started = perf_counter()

    def per_user(user_index):
        connection = http.client.HTTPConnection(parsed.hostname, parsed.port, timeout=timeout)
        rows = []
        try:
            for round_index in range(rounds):
                path = paths[(user_index + round_index) % len(paths)]
                begin = perf_counter()
                try:
                    connection.request("GET", path, headers={
                        "Accept": "application/json", "Authorization": "Bearer " + tokens[user_index]})
                    response = connection.getresponse()
                    response.read()
                    status = response.status
                except (OSError, http.client.HTTPException):
                    status = 0
                    connection.close()
                    connection = http.client.HTTPConnection(parsed.hostname, parsed.port, timeout=timeout)
                rows.append(((perf_counter() - begin) * 1000, status, path))
        finally:
            connection.close()
        return rows

    with ThreadPoolExecutor(max_workers=len(tokens)) as pool:
        nested = list(pool.map(per_user, range(len(tokens))))
    keep_rows = [item for group in nested for item in group]
    return new_rows, keep_rows, new_elapsed, perf_counter() - keep_started


def _rows_summary(rows, elapsed):
    result = summarize([row[0] for row in rows], [row[1] for row in rows], elapsed)
    result["wall_ms"] = round(elapsed * 1000, 3)
    result["p95_within_50ms"] = result["latency_ms"]["p95"] < 50
    result["scenarios"] = {}
    for path in sorted({row[2] for row in rows}):
        selected = [row for row in rows if row[2] == path]
        result["scenarios"][path] = summarize([row[0] for row in selected], [row[1] for row in selected])
    return result


def run_multiprocess(base_url, paths, tokens, rounds, timeout, processes):
    context = mp.get_context("spawn")
    barrier = context.Barrier(processes)
    chunks = [tokens[index::processes] for index in range(processes)]
    with context.Pool(processes, initializer=_init_worker, initargs=(barrier,)) as pool:
        results = pool.starmap(
            _worker,
            [(base_url, paths, chunk, rounds, timeout) for chunk in chunks])
    new_rows = [row for item in results for row in item[0]]
    keep_rows = [row for item in results for row in item[1]]
    new_elapsed = max(item[2] for item in results)
    keep_elapsed = max(item[3] for item in results)
    return _rows_summary(new_rows, new_elapsed), _rows_summary(keep_rows, keep_elapsed)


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
    parser.add_argument("--rounds", type=int, default=5)
    parser.add_argument("--warmup", type=int, default=10)
    parser.add_argument("--timeout", type=float, default=10)
    parser.add_argument("--tokens-file", type=Path)
    parser.add_argument("--auth-database", type=Path)
    parser.add_argument("--client-processes", type=int, default=1)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if min(args.users, args.rounds, args.warmup) < 1 or args.users < 101:
        parser.error("require at least 101 users and positive rounds/warmup")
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
    paths = list(SCENARIOS.values())
    if args.warmup:
        execute_mixed(args.base_url, paths, tokens, 1, args.timeout)
    if args.client_processes > 1:
        new_connections, persistent = run_multiprocess(
            args.base_url, paths, tokens, args.rounds, args.timeout, args.client_processes)
    else:
        new_connections = execute_mixed(args.base_url, paths, tokens, args.rounds, args.timeout)
        persistent = execute_persistent(args.base_url, paths, tokens, args.rounds, args.timeout)
    report = {
        "report_type": "formal_nginx_multiservice_api_performance",
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "base_url": args.base_url,
        "users": args.users,
        "rounds": args.rounds,
        "scenarios": SCENARIOS,
        "new_connection_per_request": new_connections,
        "keep_alive_per_user": persistent,
        "target_evaluation": {
            "all_requests_successful": all(
                item["successful"] == item["requests"] for item in (new_connections, persistent)),
            "api_p95_below_50ms": all(item["p95_within_50ms"] for item in (new_connections, persistent)),
            "independent_users_above_100": args.users > 100,
            "passes_provisional_target": args.users > 100 and all(
                item["successful"] == item["requests"] and item["p95_within_50ms"] for item in (new_connections, persistent)),
        },
        "note": "isolated Compose Nginx -> backend -> data/feature service path; synthetic accounts; zero think time",
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({
        "output": str(args.output),
        "new_connection": {"statuses": new_connections["statuses"], "p50_ms": new_connections["latency_ms"]["p50"],
                           "p95_ms": new_connections["latency_ms"]["p95"]},
        "keep_alive": {"statuses": persistent["statuses"], "p50_ms": persistent["latency_ms"]["p50"],
                       "p95_ms": persistent["latency_ms"]["p95"], "throughput_requests_per_second": persistent["throughput_requests_per_second"]},
        "passes_provisional_target": report["target_evaluation"]["passes_provisional_target"],
    }, ensure_ascii=False))


if __name__ == "__main__":
    main()
