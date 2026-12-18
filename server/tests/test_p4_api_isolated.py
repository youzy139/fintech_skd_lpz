from __future__ import annotations

import asyncio
import json

import pytest

from server.benchmarks import p4_api_isolated as api


def test_timing_header_is_local_and_contains_no_identity(monkeypatch):
    async def endpoint(scope, receive, send):
        scope["state"] = dict(auth_verification_ms=4, governance_ms=0.5, principal="private")
        await send({"type": "http.response.start", "headers": []})
        await send({"type": "http.response.body", "body": b"ok"})

    events = []

    async def collect(message):
        events.append(message)

    monkeypatch.setattr(api, "perf_counter_ns", iter([1_000_000, 6_000_000]).__next__)
    asyncio.run(api._timed(endpoint)({"type": "http"}, None, collect))
    ((header, raw),) = events[0]["headers"]
    assert header == b"x-benchmark-spans" and b"private" not in raw
    assert api._spans(raw, 0, 8_000_000) == dict(
        before_asgi=1, asgi_to_headers=5, auth=4, governance=.5, after_headers=2)
    assert events[1]["body"] == b"ok"


@pytest.mark.parametrize("times", [
    [-1, 3, 0, 0], [4, 3, 0, 0], [2, 5, 0, 0], [True, 2, 0, 0], [1, 3, None, 0],
    [1, 3, -1, 0], [1, 3, 0, float("nan")], [1, 3, .001, 0],
])
def test_timing_requires_per_request_containment(times):
    with pytest.raises(ValueError):
        api._spans(json.dumps(times), 0, 4)


class Connection:
    def __init__(self, *, wrong=False):
        self.sock = self
        self.methods = []
        self.wrong = wrong

    def request(self, method, path, body, headers):
        self.methods.append(method)
        self.incoming = headers["X-Request-ID"]
        self.body = json.loads(body) if body else {}

    def getsockname(self):
        return ("127.0.0.1", 4567)

    def getresponse(self):
        self.status = 200
        return self

    def getheader(self, key):
        return {"X-Request-ID": self.incoming, "X-RateLimit-Mode": "local",
                "X-Benchmark-Spans": "[1000000, 5000000, 0, 0]"}[key]

    def read(self):
        return json.dumps({**self.body, "revision": 2 if self.wrong else 1}).encode()


def test_five_reads_one_write_and_credential_free_evidence(monkeypatch):
    monkeypatch.setattr(api, "perf_counter_ns", iter([0, 6_000_000] * 6).__next__)
    conn = Connection()
    results = [api._request(conn, "never-save", 37, i, 1) for i in range(6)]
    assert conn.methods.count("GET") == 5 and conn.methods.count("PUT") == 1
    assert {r["scenario"] for r in results} == set(api.ROUTES)
    assert "never-save" not in json.dumps(results)
    summary = api._summary(results)
    assert summary["requests"] == summary["successful"] == summary["verified"] == 6
    assert summary["latency_ms"]["p95"] == 6


def test_failed_write_verification_keeps_latency_and_status(monkeypatch):
    monkeypatch.setattr(api, "perf_counter_ns", iter([0, 6_000_000]).__next__)
    result = api._request(Connection(wrong=True), "", 0, 5, 1)
    assert result["scenario"] == "workspace_put"
    assert not result["verified"] and result["status"] == 200
    summary = api._summary([result])
    assert summary["verified"] == 0 and summary["latency_ms"]["p95"] == 6
    assert summary["stage_p95_ms"]["auth"] is None


def test_workspace_trace_keeps_writes_and_reports_only_timings(tmp_path):
    from time import perf_counter_ns
    from app.core.auth import AuthStore
    from server.benchmarks.p4_api_write_trace import WriteTrace, current, instrument_writes

    store = AuthStore(tmp_path / "session.db")
    original = AuthStore.connect
    with instrument_writes():
        assert store.research_workspace("example") is None
        trace = WriteTrace(perf_counter_ns())
        token = current.set(trace)
        try:
            record = store.save_research_workspace("example", {"search": "example"})
            assert record["revision"] == 1
        finally:
            current.reset(token)
        assert store.research_workspace("example") == record
    assert AuthStore.connect is original
    assert len(trace.result()) == 8
    assert "example" not in json.dumps(trace.result())
    with pytest.raises(ValueError):
        trace.mark("save")


def test_write_trace_crosses_async_thread_boundary_and_resets_on_exit(tmp_path):
    from app.core.auth import AuthStore
    from server.benchmarks.p4_api_write_trace import current, instrument_writes

    store = AuthStore(tmp_path / "session.db")
    events = []

    async def endpoint(scope, receive, send):
        await asyncio.to_thread(store.save_research_workspace, "local", {"search": "private"})
        await send(dict(type="http.response.start", status=200))

    async def record(event):
        events.append(event)

    async def check():
        with instrument_writes():
            await api._timed(endpoint, True)(
                dict(type="http", path=api.WORKSPACE, method="PUT", state={}), None, record)
            assert current.get() is None

    asyncio.run(check())
    spans = dict(events[0]["headers"])[b"x-workspace-spans"]
    assert b"private" not in spans and b"local" not in spans
    assert json.loads(spans)["commit_close"] >= 0


@pytest.mark.parametrize(("start_ms", "verified"), [(0, False), (1.5, True), (5, False)])
def test_client_validates_write_timing(monkeypatch, start_ms, verified):
    class Traced(Connection):
        def getheader(self, key):
            if key == "X-Benchmark-Spans":
                return "[1000000, 5000000, 1, 0.5]"
            if key == "X-Workspace-Spans":
                return json.dumps(dict(before_save=start_ms, prepare=0, open=0, upsert=1,
                                       select=0, fetch=0, commit_close=0, **{"return": 0}))
            return super().getheader(key)

        def close(self):
            pass

    monkeypatch.setattr(api, "perf_counter_ns", iter([0, 6_000_000, 6_000_000]).__next__)
    result = api._request(Traced(), "", 0, 5, 1, trace_writes=True)
    assert result["verified"] is verified
    assert ("storage_ms" in result) is verified
