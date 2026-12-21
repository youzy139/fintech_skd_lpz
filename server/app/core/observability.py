from __future__ import annotations

import json
import logging
import math
import re
from collections import deque
from contextvars import ContextVar
from datetime import datetime, timezone
from threading import RLock
from time import monotonic, perf_counter
from typing import Any
from uuid import uuid4

from fastapi import FastAPI, HTTPException, Request
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

request_id_context: ContextVar[str] = ContextVar("request_id", default="")
request_logger = logging.getLogger("marketlens.requests")
REQUEST_ID_PATTERN = re.compile(r"[A-Za-z0-9._-]{1,64}")
_upstream_timing: dict[str, list[str]] = {}
_upstream_timing_lock = RLock()


def record_upstream_timing(request_id: str, value: str) -> None:
    if not request_id or not value:
        return
    try:
        parsed = json.loads(value)
        if not isinstance(parsed, list):
            return
    except (TypeError, ValueError):
        return
    with _upstream_timing_lock:
        _upstream_timing[request_id] = parsed
        while len(_upstream_timing) > 2048:
            _upstream_timing.pop(next(iter(_upstream_timing)))


def _take_upstream_timing(request_id: str) -> list[dict[str, Any]]:
    with _upstream_timing_lock:
        return list(_upstream_timing.pop(request_id, []))


def _append_timing_header(response, own: dict[str, Any], request_id: str) -> None:
    spans: list[dict[str, Any]] = []
    existing = response.headers.get("X-MarketLens-Timing")
    if existing:
        try:
            parsed = json.loads(existing)
            if isinstance(parsed, list):
                spans.extend(item for item in parsed if isinstance(item, dict))
        except (TypeError, ValueError):
            pass
    spans.extend(_take_upstream_timing(request_id))
    spans.append(own)
    response.headers["X-MarketLens-Timing"] = json.dumps(spans[-8:], separators=(",", ":"), ensure_ascii=False)


def current_request_id() -> str:
    return request_id_context.get()


def log_event(logger: logging.Logger, event: str, **fields: Any) -> None:
    logger.info(json.dumps({"event": event, **fields}, ensure_ascii=False, default=str))


def error_response(status_code: int, code: str, detail: Any, message: str, headers: dict[str, str] | None = None) -> JSONResponse:
    return JSONResponse(
        status_code=status_code,
        content={"detail": jsonable_encoder(detail), "error": {"code": code, "message": message, "request_id": current_request_id()}},
        headers=headers,
    )


def install_error_handlers(app: FastAPI) -> None:
    @app.exception_handler(HTTPException)
    async def http_error(_: Request, error: HTTPException):
        codes = {400: "bad_request", 401: "unauthorized", 403: "forbidden", 404: "not_found", 409: "conflict", 422: "unprocessable_entity", 429: "rate_limited"}
        message = error.detail if isinstance(error.detail, str) else "请求失败"
        return error_response(error.status_code, codes.get(error.status_code, "http_error"), error.detail, message, error.headers)

    @app.exception_handler(RequestValidationError)
    async def validation_error(_: Request, error: RequestValidationError):
        return error_response(422, "validation_error", error.errors(), "请求参数不符合接口契约")


def percentile(values: list[float], quantile: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    position = max(0, math.ceil(quantile * len(ordered)) - 1)
    return round(ordered[position], 3)


class RequestMetrics:
    def __init__(self, capacity: int = 512):
        self.capacity = capacity
        self.started = monotonic()
        self.started_at = datetime.now(timezone.utc)
        self.lock = RLock()
        self.routes: dict[tuple[str, str], deque[float]] = {}
        self.auth_routes: dict[tuple[str, str], deque[float]] = {}
        self.governance_routes: dict[tuple[str, str], deque[float]] = {}
        self.route_counts: dict[tuple[str, str], int] = {}
        self.request_count = 0
        self.error_count = 0
        self.server_error_count = 0
        self.websocket_connections = 0
        self.websocket_connections_total = 0

    def record(self, method: str, route: str, status: int, duration_ms: float, auth_ms: float | None = None, governance_ms: float | None = None) -> None:
        key = (method, route)
        with self.lock:
            if key not in self.routes:
                self.routes[key] = deque(maxlen=self.capacity)
            self.routes[key].append(duration_ms)
            for values, duration in ((self.auth_routes, auth_ms), (self.governance_routes, governance_ms)):
                if duration is None:
                    continue
                if key not in values:
                    values[key] = deque(maxlen=self.capacity)
                values[key].append(duration)
            self.route_counts[key] = self.route_counts.get(key, 0) + 1
            self.request_count += 1
            self.error_count += int(status >= 400)
            self.server_error_count += int(status >= 500)

    def websocket_connected(self) -> None:
        with self.lock:
            self.websocket_connections += 1
            self.websocket_connections_total += 1

    def websocket_disconnected(self) -> None:
        with self.lock:
            self.websocket_connections = max(0, self.websocket_connections - 1)

    def snapshot(self) -> dict[str, Any]:
        with self.lock:
            routes = []
            for key, durations in self.routes.items():
                method, route = key
                values = list(durations)
                auth_values = list(self.auth_routes.get(key, []))
                governance_values = list(self.governance_routes.get(key, []))
                routes.append({
                    "method": method,
                    "route": route,
                    "requests": self.route_counts[key],
                    "sample_size": len(values),
                    "last_ms": round(values[-1], 3),
                    "p50_ms": percentile(values, 0.5),
                    "p95_ms": percentile(values, 0.95),
                    "p99_ms": percentile(values, 0.99),
                    "max_ms": round(max(values), 3),
                    "auth_p50_ms": percentile(auth_values, 0.5),
                    "auth_p95_ms": percentile(auth_values, 0.95),
                    "auth_p99_ms": percentile(auth_values, 0.99),
                    "governance_p50_ms": percentile(governance_values, 0.5),
                    "governance_p95_ms": percentile(governance_values, 0.95),
                    "governance_p99_ms": percentile(governance_values, 0.99),
                })
            return {
                "scope": "process",
                "started_at": self.started_at.isoformat(),
                "uptime_seconds": round(monotonic() - self.started, 3),
                "request_count": self.request_count,
                "error_count": self.error_count,
                "server_error_count": self.server_error_count,
                "websocket_connections": self.websocket_connections,
                "websocket_connections_total": self.websocket_connections_total,
                "routes": sorted(routes, key=lambda item: (item["route"], item["method"])),
            }


def build_request_middleware(metrics: RequestMetrics, requests: dict[str, deque[float]], service_name: str = "marketlens-api"):
    async def observe(request: Request, call_next):
        incoming = request.headers.get("X-Request-ID", "")
        request_id = incoming if REQUEST_ID_PATTERN.fullmatch(incoming) else uuid4().hex
        token = request_id_context.set(request_id)
        started = perf_counter()
        status = 500
        try:
            try:
                response = await call_next(request)
            except Exception as error:
                request_logger.error(
                    json.dumps({"event": "http_request_failed", "request_id": request_id, "method": request.method, "error_type": type(error).__name__}, ensure_ascii=False),
                    exc_info=(type(error), error, error.__traceback__),
                )
                response = error_response(500, "internal_error", "服务器内部错误", "服务器内部错误")
            status = response.status_code
            response.headers["X-Request-ID"] = request_id
            elapsed_ms = (perf_counter() - started) * 1000
            auth_ms = getattr(request.state, "auth_verification_ms", None)
            governance_ms = getattr(request.state, "governance_ms", None)
            own = {
                "service": service_name,
                "total_ms": round(elapsed_ms, 3),
                "auth_ms": round(auth_ms, 3) if auth_ms is not None else None,
                "governance_ms": round(governance_ms, 3) if governance_ms is not None else None,
                "handler_ms": round(max(0.0, elapsed_ms - (auth_ms or 0.0) - (governance_ms or 0.0)), 3),
            }
            _append_timing_header(response, own, request_id)
            return response
        finally:
            duration_ms = (perf_counter() - started) * 1000
            route = request.scope.get("route")
            route_path = getattr(route, "path", "unmatched")
            metrics.record(request.method, route_path, status, duration_ms, getattr(request.state, "auth_verification_ms", None), getattr(request.state, "governance_ms", None))
            fields = {
                "request_id": request_id,
                "method": request.method,
                "route": route_path,
                "status": status,
                "duration_ms": round(duration_ms, 3),
                "service": service_name,
            }
            session_id = request.path_params.get("session_id")
            if session_id:
                fields["session_id"] = session_id
            log_event(request_logger, "http_request", **fields)
            request_id_context.reset(token)

    return observe
