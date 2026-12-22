import json

from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.core.observability import (
    AsgiTimingMiddleware,
    RequestMetrics,
    install_asgi_timing,
    install_request_middleware,
    record_upstream_timing,
)


def _app() -> FastAPI:
    app = FastAPI()
    metrics = RequestMetrics()
    install_request_middleware(app, metrics, {}, service_name="marketlens-api")
    install_asgi_timing(app, "marketlens-api")

    @app.get("/probe")
    async def probe():
        record_upstream_timing("upstream-id", json.dumps([{"service": "marketlens-feature", "total_ms": 1.5, "auth_ms": 0.2, "governance_ms": 0.2, "handler_ms": 1.1}]))
        return {"ok": True}

    return app


def test_asgi_timing_header_exposes_entry_and_output_stages():
    with TestClient(_app()) as client:
        response = client.get("/probe", headers={"X-Request-ID": "upstream-id"})
    assert response.status_code == 200
    spans = json.loads(response.headers["X-MarketLens-Timing"])
    assert [span["service"] for span in spans] == ["marketlens-feature", "marketlens-api"]
    own = spans[-1]
    for field in ("total_ms", "auth_ms", "governance_ms", "handler_ms",
                  "asgi_to_middleware_ms", "asgi_to_headers_ms", "asgi_output_overhead_ms",
                  "asgi_entered_unix_ms", "asgi_headers_unix_ms"):
        assert field in own
    assert own["asgi_headers_unix_ms"] >= own["asgi_entered_unix_ms"]
    assert own["asgi_to_middleware_ms"] >= 0
    assert own["asgi_to_headers_ms"] >= own["asgi_to_middleware_ms"]
    assert own["asgi_to_headers_ms"] >= own["total_ms"] - 1
    assert own["asgi_output_overhead_ms"] >= 0


def test_asgi_timing_middleware_ignores_non_http_scope():
    seen = []

    async def app(scope, receive, send):
        seen.append(scope["type"])

    middleware = AsgiTimingMiddleware(app, "marketlens-api")

    import asyncio

    asyncio.run(middleware({"type": "websocket"}, None, None))
    assert seen == ["websocket"]
