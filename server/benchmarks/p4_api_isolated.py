"""Fixed, loopback-only P4 API diagnostic. Run in a fresh process, never as a service."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager, nullcontext
from datetime import datetime, timezone
from hashlib import sha256
from http.client import HTTPConnection, HTTPException
import json
import logging
import math
import multiprocessing as mp
import os
from pathlib import Path
import platform
import secrets
import socket
import tempfile
from threading import Barrier
from time import perf_counter_ns
from uuid import uuid4

from app.core.observability import percentile
from app.services.api_performance import source_sha256
from app.services.replay_benchmark import git_revision
from server.benchmarks.api_performance import SCENARIOS, summarize
from server.benchmarks.e2e_server import prepare
from server.benchmarks.independent_user_performance import wait_ready


USERS = 101
HOST = "127.0.0.1"
WORKSPACE = "/api/research/workspace"
ROUTES = {**SCENARIOS, "workspace_put": WORKSPACE}
STAGES = ("before_asgi", "auth", "governance", "asgi_to_headers", "after_headers")


def _timed(app, trace_writes=False):
    """Add local timestamps only inside this isolated Uvicorn child."""
    async def wrapped(scope, receive, send):
        if scope["type"] != "http":
            return await app(scope, receive, send)
        entered = perf_counter_ns()
        trace = None
        if trace_writes and scope.get("method") == "PUT" and scope.get("path") == WORKSPACE:
            from server.benchmarks.p4_api_write_trace import WriteTrace, current
            trace = WriteTrace(entered)
            token = current.set(trace)

        async def timed_send(message):
            if message["type"] == "http.response.start":
                state = scope["state"]
                data = [entered, perf_counter_ns(), state.get("auth_verification_ms"), state.get("governance_ms")]
                if trace and message["status"] == 200:
                    message.setdefault("headers", []).append((b"x-workspace-spans", json.dumps(trace.result()).encode()))
                message.setdefault("headers", []).append((b"x-benchmark-spans", json.dumps(data).encode()))
            await send(message)

        try:
            return await app(scope, receive, timed_send)
        finally:
            if trace:
                current.reset(token)
    return wrapped


def _serve(sock, stop, trace_writes):
    import uvicorn
    logging.disable(logging.CRITICAL)
    from app.main import app

    class LocalServer(uvicorn.Server):
        async def on_tick(self, counter):
            return stop.is_set() or await super().on_tick(counter)

    from server.benchmarks.p4_api_write_trace import instrument_writes
    config = uvicorn.Config(_timed(app, trace_writes), host=HOST, log_config=None, access_log=False)
    with sock, (instrument_writes() if trace_writes else nullcontext()):
        LocalServer(config).run(sockets=[sock])


@contextmanager
def _server(trace_writes=False):
    ctx = mp.get_context("spawn")
    stop = ctx.Event()
    with socket.socket() as sock:
        sock.bind((HOST, 0))
        port = sock.getsockname()[1]
        if port in (5174, 18000):
            raise RuntimeError("reserved port")
        child = ctx.Process(target=_serve, args=(sock, stop, trace_writes), daemon=True)
        child.start()
        try:
            class ChildStatus:
                @staticmethod
                def poll():
                    return child.exitcode

            wait_ready(ChildStatus(), f"http://{HOST}:{port}", timeout=60)
            yield port
        finally:
            stop.set()
            child.join(12)
            if child.is_alive():
                child.terminate()
                child.join(5)
            code = child.exitcode
            child.close()
            if code != 0:
                raise RuntimeError("isolated server failed")


def _spans(raw: str, sent: int, received: int) -> dict:
    entered, headers, auth, governor = json.loads(raw)
    if (not all(type(x) is int for x in (entered, headers)) or not sent <= entered <= headers <= received
            or any(type(x) not in (float, int) or x < 0 or not math.isfinite(x) for x in (auth, governor))
            or (auth + governor) > (headers - entered) / 1e6):
        raise ValueError("invalid request timing")
    return dict(before_asgi=(entered - sent) / 1e6, auth=auth, governance=governor,
                asgi_to_headers=(headers - entered) / 1e6, after_headers=(received - headers) / 1e6)


def _request(connection, token, user, index, revision, *, verify=False, trace_writes=False):
    scenario = "workspace_get" if verify else tuple(ROUTES)[(user + index) % len(ROUTES)]
    request_id = f"bench-{revision}-{user}-{index}"
    marker = f"sample-{user}-{revision}"
    write = scenario == "workspace_put"
    body = json.dumps({"search": marker}) if write else None
    headers = {"Authorization": "Bearer " + token, "X-Request-ID": request_id, "Content-Type": "application/json"}
    record = dict(user=user, round=index, scenario=scenario, verified=False, status=0)
    start = perf_counter_ns()
    try:
        connection.request("PUT" if write else "GET", WORKSPACE if verify else ROUTES[scenario], body, headers)
        port = connection.sock.getsockname()[1]
        response = connection.getresponse()
        payload = response.read()
        end = perf_counter_ns()
        record.update(status=response.status, duration=(end - start) / 1e6, sent=start, received=end, port=port)
        if (response.status != 200 or response.getheader("X-Request-ID") != request_id
                or response.getheader("X-RateLimit-Mode") != "local"):
            return record
        record.update(_spans(response.getheader("X-Benchmark-Spans"), start, end))
        data = json.loads(payload)
        if write and trace_writes:
            spans = json.loads(response.getheader("X-Workspace-Spans"))
            keys = ("before_save", "prepare", "open", "upsert", "select", "fetch", "commit_close", "return")
            if (tuple(spans) != keys or any(type(x) not in (int, float) or not math.isfinite(x) or x < 0
                                            for x in spans.values())
                    or record["auth"] + record["governance"] > spans["before_save"] + 1e-6
                    or sum(spans.values()) > record["asgi_to_headers"] + 1e-6):
                raise ValueError("invalid workspace clocks")
            record["storage_ms"] = spans
        if write or verify:
            if data["search"] != marker or data["revision"] != revision:
                return record
        record["verified"] = True
    except (OSError, HTTPException, TypeError, ValueError, KeyError) as error:
        record.setdefault("duration", (perf_counter_ns() - start) / 1e6)
        record["error"] = type(error).__name__
        connection.close()
    return record


def _summary(rows):
    result = summarize([r["duration"] for r in rows], [r["status"] for r in rows])
    verified = [r for r in rows if r["verified"]]
    result["verified"] = len(verified)
    result["stage_p95_ms"] = {stage: percentile([r[stage] for r in verified], .95) for stage in STAGES}
    return result


def _measure(port, tokens, revision, persistent, trace_writes=False):
    # A single common start, then zero think time. Retain connection startup for every user.
    barrier = Barrier(len(tokens), timeout=30)

    def per_user(user):
        with closing(HTTPConnection(HOST, port, timeout=10)) as connection:
            barrier.wait()
            rows = []
            for index in range(len(ROUTES)):
                rows.append(_request(connection, tokens[user], user, index, revision, trace_writes=trace_writes))
                if not persistent:
                    connection.close()
            return rows

    with ThreadPoolExecutor(max_workers=len(tokens)) as pool:
        nested = list(pool.map(per_user, range(len(tokens))))
    rows = [row for group in nested for row in group]
    # Read every workspace over HTTP only after all measured requests finish.
    with closing(HTTPConnection(HOST, port, timeout=10)) as connection:
        checks = [_request(connection, t, i, len(ROUTES), revision, verify=True) for i, t in enumerate(tokens)]
    expected = 1 if persistent else len(ROUTES)
    ok = (all(row["verified"] for row in rows + checks) and
          all(len({row["port"] for row in group}) == expected for group in nested))
    summary = _summary(rows)
    if trace_writes and ok:
        spans = [row["storage_ms"] for row in rows if row["scenario"] == "workspace_put"]
        ok = len(spans) == USERS
        summary["write_p95_ms"] = {k: percentile([span[k] for span in spans], .95) for k in spans[0]}
    if ok:
        elapsed = (max(row["received"] for row in rows) - min(row["sent"] for row in rows)) / 1e9
        summary["throughput_requests_per_second"] = len(rows) / elapsed
    return dict(complete=ok, overall=summary, within_50ms=ok and summary["latency_ms"]["p95"] < 50,
                first_round=_summary(rows[::len(ROUTES)]), later=_summary([r for r in rows if r["round"]]),
                scenarios={k: _summary([r for r in rows if r["scenario"] == k]) for k in ROUTES},
                samples=rows, readbacks=checks)


def main():
    import argparse
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trace-writes", action="store_true", help="profile each isolated workspace write")
    trace_writes = parser.parse_args().trace_writes
    # The CLI owns this process. Do not inherit external storage or identity configuration.
    for key in tuple(os.environ):
        if key.startswith(("AUTH_", "MARKETLENS_", "STORAGE_", "RATE_LIMIT_", "SERVER_THREAD_",
                           "KAFKA_", "FLINK_", "CLICKHOUSE_", "MYSQL_", "MINIO_", "REDIS_")):
            del os.environ[key]
    out = Path(__file__).resolve().parents[1] / "data" / ("rt13-api-" + uuid4().hex[:12])
    out.mkdir(exist_ok=False)
    print(out, flush=True)
    report = dict(complete=False, p4_closed=False, users=USERS, rounds=len(ROUTES), scenarios=ROUTES,
                  scope="local synthetic, loopback Uvicorn, local rate limits, login outside measurement",
                  started=datetime.now(timezone.utc).isoformat(), revision=git_revision(), source=source_sha256(),
                  driver_sha256=sha256(Path(__file__).read_bytes()).hexdigest(),
                  python=platform.python_version(), cpu_count=os.cpu_count(), modes={})
    if trace_writes:
        report["trace_sha256"] = sha256(Path(__file__).with_name("p4_api_write_trace.py").read_bytes()).hexdigest()
    try:
        with tempfile.TemporaryDirectory(dir=out) as directory:
            prepare(Path(directory))
            from app.core.auth import auth_store, store_for
            store = auth_store()
            try:
                tokens = []
                for index in range(USERS):
                    user = f"bench-{index:03d}"
                    password = secrets.token_urlsafe(24)
                    store.save_user("benchmark", user, password, "observer", ["market", "catalog"], True, create=True)
                    tokens.append(store.login(user, password))
                if len(set(tokens)) != USERS:
                    raise RuntimeError("non-unique local sessions")
                for revision, mode in enumerate(("new_connection", "keep_alive"), 1):
                    with _server(trace_writes) as port:
                        result = _measure(port, tokens, revision, mode == "keep_alive", trace_writes)
                        report["modes"][mode] = result
                    print(mode, result["complete"], result["overall"]["latency_ms"], flush=True)
                if not all(m["complete"] for m in report["modes"].values()):
                    raise RuntimeError("unverified requests")
            finally:
                store.close()
                store_for.cache_clear()
        report["complete"] = True
    except Exception as exc:
        report["error"] = type(exc).__name__
        raise
    finally:
        report["finished"] = datetime.now(timezone.utc).isoformat()
        with (out / "report.json").open("x", encoding="utf-8") as stream:
            json.dump(report, stream, allow_nan=False, indent=2)


if __name__ == "__main__":
    main()
