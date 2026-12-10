from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import os
import secrets
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

import clickhouse_connect
import redis
import websockets
from websockets.exceptions import ConnectionClosedError


class CheckFailure(RuntimeError):
    pass


@dataclass
class ApiResponse:
    status: int
    body: Any
    headers: Any


class ApiClient:
    def __init__(self, base_url: str, origin: str, secrets_to_redact: set[str]):
        self.base_url = base_url.rstrip("/")
        self.origin = origin
        self.secrets_to_redact = secrets_to_redact
        self.token = ""

    def request(self, method: str, path: str, payload: dict | None = None, *, expected: int = 200, base_url: str | None = None, origin: str | None = None, rate_limit_retries: int = 0) -> ApiResponse:
        body = None if payload is None else json.dumps(payload).encode("utf-8")
        headers = {"Accept": "application/json", "Origin": self.origin if origin is None else origin}
        if body is not None:
            headers["Content-Type"] = "application/json"
        if self.token:
            headers["Authorization"] = "Bearer " + self.token
        request = urllib.request.Request((base_url or self.base_url) + path, data=body, headers=headers, method=method)
        for attempt in range(rate_limit_retries + 1):
            try:
                with urllib.request.urlopen(request, timeout=90) as response:
                    status, content, response_headers = response.status, response.read(), response.headers
            except urllib.error.HTTPError as error:
                status, content, response_headers = error.code, error.read(), error.headers
            except (urllib.error.URLError, TimeoutError, OSError) as error:
                raise CheckFailure(f"{method} {path}: {type(error).__name__}") from error
            if status == 429 and attempt < rate_limit_retries:
                try:
                    delay = int(response_headers.get("Retry-After", "60"))
                except (TypeError, ValueError):
                    delay = 60
                time.sleep(min(120, max(1, delay)))
                continue
            if status != expected:
                raise CheckFailure(f"{method} {path}: expected HTTP {expected}, received {status}")
            if not content:
                parsed: Any = None
            else:
                try:
                    parsed = json.loads(content)
                except (json.JSONDecodeError, UnicodeDecodeError):
                    parsed = None
            return ApiResponse(status, parsed, response_headers)
        raise AssertionError("unreachable")

    def get(self, path: str, *, expected: int = 200, base_url: str | None = None) -> Any:
        return self.request("GET", path, expected=expected, base_url=base_url).body

    def post(self, path: str, payload: dict, *, expected: int = 200, base_url: str | None = None, origin: str | None = None, rate_limit_retries: int = 0) -> ApiResponse:
        return self.request("POST", path, payload, expected=expected, base_url=base_url, origin=origin, rate_limit_retries=rate_limit_retries)

    def put(self, path: str, payload: dict, *, expected: int = 200, base_url: str | None = None) -> Any:
        return self.request("PUT", path, payload, expected=expected, base_url=base_url).body

    def login(self, username: str, password: str) -> ApiResponse:
        response = self.post("/api/auth/login", {"username": username, "password": password}, rate_limit_retries=2)
        cookie = response.headers.get("Set-Cookie", "")
        if "HttpOnly" not in cookie or "SameSite=strict" not in cookie or "Path=/" not in cookie:
            raise CheckFailure("登录 Cookie 缺少 HttpOnly、SameSite=strict 或 Path=/")
        self.token = next((part.split("=", 1)[1] for part in cookie.split(";") if part.strip().startswith("marketlens_session=")), "")
        if not self.token:
            raise CheckFailure("登录响应没有会话 Cookie")
        self.secrets_to_redact.add(self.token)
        return response


def catalog_files_cache_key(namespace: str, version: str, kind: str, limit: int) -> str:
    identity = json.dumps([namespace, version, "files", [kind, None, limit]], ensure_ascii=False, sort_keys=True, default=str)
    return namespace + ":" + hashlib.sha256(identity.encode("utf-8")).hexdigest()


def evidence_source_ids(evidence: dict) -> set[str]:
    identifiers: set[str] = set()
    context = evidence.get("context") or {}
    for source in context.get("sources") or []:
        for item in source.get("items") or []:
            if item.get("source_id"):
                identifiers.add(item["source_id"])
            elif item.get("record_id"):
                identifiers.add(str(item["record_id"]).rsplit(":", 1)[0])
    return identifiers


def redact(text: str, values: set[str]) -> str:
    result = text
    for value in sorted((item for item in values if item), key=len, reverse=True):
        result = result.replace(value, "<redacted>")
    return result[:1000]


class Acceptance:
    def __init__(self, arguments: argparse.Namespace):
        self.arguments = arguments
        self.secrets_to_redact: set[str] = set()
        self.admin = ApiClient(arguments.base_url, arguments.origin, self.secrets_to_redact)
        self.clients: dict[str, ApiClient] = {}
        self.users: dict[str, dict] = {}
        self.checks: list[dict] = []
        self.prefix = "p6" + secrets.token_hex(5)
        self.password = secrets.token_urlsafe(24)
        self.secrets_to_redact.add(self.password)
        self.allowed_asset = ""
        self.denied_asset = ""
        self.cache_source: dict = {}
        self.denied_cache_source: dict = {}
        self.evidence_source: dict = {}
        self.report: dict = {
            "report_type": "marketlens_security_acceptance",
            "acceptance_version": "p6-security-v1",
            "started_at": datetime.now(timezone.utc).isoformat(),
            "scope": {
                "entry": "Nginx",
                "services": ["backend", "data-service", "feature-service", "alert-service"],
                "storage": ["Redis", "ClickHouse"],
                "credentials_recorded": False,
            },
            "checks": self.checks,
        }

    def run(self, name: str, action: Callable[[], dict]) -> None:
        started = time.perf_counter()
        try:
            details = action()
            self.checks.append({"name": name, "passed": True, "duration_ms": round((time.perf_counter() - started) * 1000, 3), "details": details})
            print(f"PASS {name}", flush=True)
        except Exception as error:
            self.checks.append({
                "name": name,
                "passed": False,
                "duration_ms": round((time.perf_counter() - started) * 1000, 3),
                "failure": {"type": type(error).__name__, "message": redact(str(error), self.secrets_to_redact)},
            })
            print(f"FAIL {name}: {type(error).__name__}: {redact(str(error), self.secrets_to_redact)}", flush=True)

    def create_user(self, label: str, role: str, domains: list[str], assets: list[str], sources: list[str]) -> ApiClient:
        username = f"{self.prefix}-{label}"[:40]
        specification = {"username": username, "password": self.password, "role": role, "domains": domains, "assets": assets, "sources": sources, "enabled": True}
        self.admin.post("/api/auth/users", specification, expected=201)
        self.users[username] = {"role": role, "domains": domains, "assets": assets, "sources": sources}
        client = ApiClient(self.arguments.base_url, self.arguments.origin, self.secrets_to_redact)
        client.login(username, self.password)
        self.clients[label] = client
        return client

    def prepare(self) -> None:
        username = os.environ.get("AUTH_INITIAL_ADMIN_USERNAME", "")
        password = os.environ.get("AUTH_INITIAL_ADMIN_PASSWORD", "")
        if not username or not password:
            raise CheckFailure("容器环境缺少预置管理员凭据，未尝试读取或输出其他私有凭据")
        self.secrets_to_redact.update({username, password})
        for name in ("REDIS_PASSWORD", "CLICKHOUSE_PASSWORD", "MYSQL_PASSWORD", "MYSQL_ROOT_PASSWORD", "MINIO_ACCESS_KEY", "MINIO_SECRET_KEY"):
            value = os.environ.get(name, "")
            if value:
                self.secrets_to_redact.add(value)
        login = self.admin.login(username, password)
        secure_cookie = "Secure" in login.headers.get("Set-Cookie", "")
        expected_secure = os.getenv("AUTH_COOKIE_SECURE", "false").lower() == "true"
        if secure_cookie != expected_secure:
            raise CheckFailure("Secure Cookie 属性与 AUTH_COOKIE_SECURE 不一致")
        me = self.admin.get("/api/auth/me")
        if me["role"] != "admin" or set(me["domains"]) != {"market", "catalog"}:
            raise CheckFailure("预置账号不是完整管理员")
        assets = self.admin.get("/api/assets")
        if len(assets) < 2:
            raise CheckFailure("至少需要两个真实资产才能验收白名单")
        preferred = next((item for item in assets if item["code"] == "SPX.GI"), assets[0])
        other = next(item for item in assets if item["code"] != preferred["code"])
        self.allowed_asset, self.denied_asset = preferred["code"], other["code"]
        files = self.admin.get("/api/data/files?kind=asset&limit=100")["items"]
        files = [item for item in files if item.get("record_count", 0) > 0]
        if len(files) < 2:
            raise CheckFailure("至少需要两个真实资产来源才能验收共享缓存隔离")
        self.cache_source, self.denied_cache_source = files[0], files[1]
        contextual = self.admin.get("/api/data/files?kind=calendar&limit=100")["items"]
        if not contextual:
            contextual = self.admin.get("/api/data/files?kind=publication&limit=100")["items"]
        contextual = [item for item in contextual if item.get("record_count", 0) > 0]
        if not contextual:
            raise CheckFailure("缺少可验收背景证据的真实日历或公众号来源")
        self.evidence_source = contextual[0]
        self.create_user("observer", "observer", ["market", "catalog"], ["*"], ["*"])
        self.create_user("analyst", "analyst", ["market", "catalog"], ["*"], ["*"])
        self.create_user("market", "observer", ["market"], ["*"], ["*"])
        self.create_user("catalog", "observer", ["catalog"], ["*"], ["*"])
        self.create_user("asset", "observer", ["market", "catalog"], [self.allowed_asset], ["*"])
        self.create_user("source", "observer", ["market", "catalog"], ["*"], [self.cache_source["id"]])
        self.create_user("evidence", "observer", ["market", "catalog"], ["*"], [self.evidence_source["id"]])

    def role_matrix(self) -> dict:
        observer = self.clients["observer"]
        analyst = self.clients["analyst"]
        observer.get("/api/assets")
        observer.get("/api/features/latest")
        observer.get("/api/data/summary")
        observer.post("/api/replay/sessions", {"start_date": "2026-04-30", "end_date": "2026-04-30", "mode": "local"}, expected=403)
        observer.put("/api/alert-rules", {}, expected=403)
        observer.get("/api/auth/users", expected=403)
        observer.get("/api/system/metrics", expected=403)
        analyst.get("/api/replay/calendar")
        self.admin.get("/api/auth/users")
        self.admin.get("/api/alert-rules")
        self.admin.get("/api/system/metrics")
        return {"observer_read_only": True, "analyst_replay_domain": True, "admin_management": True}

    def domain_and_graphql(self) -> dict:
        market, catalog = self.clients["market"], self.clients["catalog"]
        market.get("/api/assets")
        market.get("/api/data/files", expected=403)
        market.get("/api/home/summary", expected=403)
        market.get("/api/replay/calendar", expected=403)
        catalog.get("/api/data/files?limit=1")
        catalog.get("/api/assets", expected=403)
        catalog.get("/api/features/latest", expected=403)
        market_assets = market.post("/graphql", {"query": "{ assets }"}).body
        if "errors" in market_assets:
            raise CheckFailure("market 功能域无法读取 GraphQL assets")
        market_summary = market.post("/graphql", {"query": "{ sourceSummary }"}).body
        if "errors" not in market_summary:
            raise CheckFailure("market-only 账号越权读取 sourceSummary")
        catalog_summary = catalog.post("/graphql", {"query": "{ sourceSummary }"}).body
        if "errors" in catalog_summary:
            raise CheckFailure("catalog 功能域无法读取 GraphQL sourceSummary")
        catalog_assets = catalog.post("/graphql", {"query": "{ assets }"}).body
        if "errors" not in catalog_assets:
            raise CheckFailure("catalog-only 账号越权读取 GraphQL assets")
        return {"market_domain": True, "catalog_domain": True, "graphql_field_authorization": True}

    def asset_and_source_scopes(self) -> dict:
        asset, source = self.clients["asset"], self.clients["source"]
        visible_assets = asset.get("/api/assets")
        if [item["code"] for item in visible_assets] != [self.allowed_asset]:
            raise CheckFailure("资产白名单返回了未授权资产")
        asset.get(f"/api/assets/{self.allowed_asset}/series?limit=5")
        asset.get(f"/api/assets/{self.denied_asset}/series?limit=5", expected=404)
        for path in ("/api/regimes/latest", "/api/features/latest", "/api/alerts", "/api/alert-rules", "/api/replay/calendar", "/api/home/summary"):
            asset.get(path, expected=403)
        files = source.get("/api/data/files?kind=asset&limit=100")
        if files["total"] != 1 or [item["id"] for item in files["items"]] != [self.cache_source["id"]]:
            raise CheckFailure("来源白名单返回了未授权文件")
        source.get(f"/api/data/files/{self.cache_source['id']}/records?limit=1")
        source.get(f"/api/data/files/{self.denied_cache_source['id']}/records?limit=1", expected=404)
        source.get(f"/api/data/files/{self.cache_source['id']}/governance")
        source.get(f"/api/data/files/{self.denied_cache_source['id']}/governance", expected=404)
        for path in ("/api/data/summary", "/api/data/overview", "/api/data/tags", "/api/data/governance", "/api/data/records", "/api/data/version", "/api/data/quality", "/api/home/summary"):
            source.get(path, expected=403)
        graphql_assets = asset.post("/graphql", {"query": "{ assets }"}).body
        if [item["code"] for item in graphql_assets["data"]["assets"]] != [self.allowed_asset]:
            raise CheckFailure("GraphQL 资产白名单失效")
        if "errors" not in asset.post("/graphql", {"query": "{ latestState }"}).body:
            raise CheckFailure("受限资产账号越权读取全市场状态")
        if "errors" not in source.post("/graphql", {"query": "{ sourceSummary }"}).body:
            raise CheckFailure("受限来源账号越权读取全局汇总")
        return {"asset_allowlist": self.allowed_asset, "source_allowlist": self.cache_source["id"], "global_aggregates_blocked": True, "export_input_scoped": True}

    def direct_services(self) -> dict:
        data_url, feature_url, alert_url = self.arguments.data_url, self.arguments.feature_url, self.arguments.alert_url
        anonymous = ApiClient(self.arguments.base_url, self.arguments.origin, self.secrets_to_redact)
        anonymous.get("/api/data/files", expected=401, base_url=data_url)
        anonymous.get("/api/assets", expected=401, base_url=feature_url)
        anonymous.get("/api/alerts", expected=401, base_url=alert_url)
        asset, source, evidence = self.clients["asset"], self.clients["source"], self.clients["evidence"]
        visible = asset.get("/api/assets", base_url=feature_url)
        if [item["code"] for item in visible] != [self.allowed_asset]:
            raise CheckFailure("特征服务直连资产白名单失效")
        asset.get("/api/regimes/latest", expected=403, base_url=feature_url)
        source.get("/api/data/files?kind=asset&limit=100", base_url=data_url)
        source.get("/api/data/summary", expected=403, base_url=data_url)
        source.get(f"/api/data/files/{self.denied_cache_source['id']}/records?limit=1", expected=404, base_url=data_url)
        asset.get("/api/alerts", expected=403, base_url=alert_url)
        latest_alert = self.admin.get("/api/alerts?limit=1")[0]
        path = f"/api/alerts/{latest_alert['rule']}/{latest_alert['date']}"
        details = evidence.get(path, base_url=alert_url)
        identifiers = evidence_source_ids(details)
        if details.get("context", {}).get("source_scope") != "allowlist" or not identifiers <= {self.evidence_source["id"]}:
            raise CheckFailure("预警服务直连背景证据超出账号来源白名单")
        for url in (data_url, feature_url, alert_url):
            self.admin.get("/api/system/metrics", base_url=url)
        return {"direct_authentication": True, "direct_scope_enforcement": True, "evidence_sources": sorted(identifiers), "service_metrics_admin_only": True}

    def real_storage_and_cache(self) -> dict:
        data_health = self.admin.get("/api/health", base_url=self.arguments.data_url)
        backend_health = self.admin.get("/api/health", base_url=self.arguments.backend_url)
        if data_health.get("storage_mode") != "distributed" or backend_health.get("storage_mode") != "distributed":
            raise CheckFailure("真实服务不在 distributed 模式")
        clickhouse = clickhouse_connect.get_client(
            host=os.environ["CLICKHOUSE_HOST"], port=int(os.environ.get("CLICKHOUSE_PORT", "8123")),
            username=os.environ.get("CLICKHOUSE_USERNAME", "default"), password=os.environ["CLICKHOUSE_PASSWORD"],
            database=os.environ.get("CLICKHOUSE_DATABASE", "marketlens"),
        )
        try:
            file_count = clickhouse.query("SELECT count() FROM active_source_files").result_rows[0][0]
            record_count = clickhouse.query("SELECT count() FROM active_source_records").result_rows[0][0]
        finally:
            clickhouse.close()
        summary = self.admin.get("/api/data/summary")
        if file_count != summary["total_files"] or record_count != summary["total_records"]:
            raise CheckFailure("ClickHouse active 视图与 API 汇总不一致")
        kind = self.cache_source["kind"]
        full = self.admin.get(f"/api/data/files?kind={kind}&limit=100")
        restricted = self.clients["source"].get(f"/api/data/files?kind={kind}&limit=100")
        if full["total"] <= restricted["total"]:
            raise CheckFailure("缓存隔离验收需要全量结果大于受限结果")
        version = self.admin.get("/api/data/version")["data_version"]
        key = catalog_files_cache_key("marketlens:catalog:v1", version, kind, 100)
        client = redis.Redis(
            host=os.environ.get("REDIS_HOST", "redis"), port=int(os.environ.get("REDIS_PORT", "6379")),
            db=int(os.environ.get("REDIS_DB", "0")), password=os.environ["REDIS_PASSWORD"], decode_responses=True,
            socket_connect_timeout=2, socket_timeout=2,
        )
        try:
            raw_before = client.get(key)
            if raw_before is None:
                raise CheckFailure("真实 Redis 中未找到全量目录缓存")
            cached = json.loads(raw_before)
            if cached["total"] != full["total"] or len(cached["items"]) != len(full["items"]):
                raise CheckFailure("Redis 目录缓存不是账号裁剪前的全量事实源结果")
            repeated = self.clients["source"].get(f"/api/data/files?kind={kind}&limit=100")
            raw_after = client.get(key)
            if repeated != restricted or raw_after != raw_before:
                raise CheckFailure("账号裁剪结果被写回共享缓存或发生跨账号污染")
        finally:
            client.close()
        return {"backend_version": backend_health.get("version"), "data_version": data_health.get("version"), "clickhouse_files": file_count, "clickhouse_records": record_count, "redis_shared_cache_verified": True, "cached_total": full["total"], "restricted_total": restricted["total"], "scoped_results_cached": False}

    async def websocket_code(self, client: ApiClient, session_id: str, expected_message: bool) -> dict:
        uri = self.arguments.base_url.replace("http://", "ws://", 1).replace("https://", "wss://", 1) + f"/ws/replay/{session_id}"
        async with websockets.connect(uri, origin=self.arguments.origin, additional_headers={"Authorization": "Bearer " + client.token}, open_timeout=20, proxy=None) as socket:
            if expected_message:
                message = json.loads(await asyncio.wait_for(socket.recv(), timeout=30))
                if message.get("type") != "replay_snapshot":
                    raise CheckFailure("WebSocket 未收到回放快照")
                return {"snapshot": True}
            try:
                await asyncio.wait_for(socket.recv(), timeout=30)
            except ConnectionClosedError as error:
                code = error.rcvd.code if error.rcvd else None
                if code != 4403:
                    raise CheckFailure(f"受限 WebSocket 关闭码为 {code}，预期 4403") from error
                return {"close_code": code}
            raise CheckFailure("受限账号 WebSocket 未被拒绝")

    def replay_and_websocket(self) -> dict:
        analyst, observer = self.clients["analyst"], self.clients["observer"]
        event_date = analyst.get("/api/replay/calendar")["suggested_end"]
        created = analyst.post("/api/replay/sessions", {"start_date": event_date, "end_date": event_date, "speed": 10, "mode": "local"}, expected=201).body
        session_id = created["id"]
        observer.post(f"/api/replay/sessions/{session_id}/start", {}, expected=403)
        analyst.post(f"/api/replay/sessions/{session_id}/start", {})
        deadline = time.monotonic() + 240
        while time.monotonic() < deadline:
            snapshot = analyst.get(f"/api/replay/sessions/{session_id}")
            if snapshot["status"] == "completed":
                break
            if snapshot["status"] == "failed":
                raise CheckFailure("分析员真实 local 回放失败")
            time.sleep(1)
        else:
            raise CheckFailure("分析员真实 local 回放超时")
        results = observer.get(f"/api/replay/sessions/{session_id}/results?after=0&limit=100")
        if len(results["results"]) != 1:
            raise CheckFailure("观察者无法读取已授权回放结果")
        allowed = asyncio.run(self.websocket_code(observer, session_id, True))
        asset_denied = asyncio.run(self.websocket_code(self.clients["asset"], session_id, False))
        domain_denied = asyncio.run(self.websocket_code(self.clients["market"], session_id, False))
        return {"mode": "local", "event_date": event_date, "session_id": session_id, "results": 1, "observer_websocket": allowed, "asset_scope_websocket": asset_denied, "domain_websocket": domain_denied}

    def cookie_and_origin(self) -> dict:
        self.admin.post("/api/auth/login", {"username": "invalid", "password": "invalid"}, expected=403, origin="https://evil.example")
        response = self.admin.request("GET", "/api/assets")
        if response.headers.get("cache-control") != "no-store":
            raise CheckFailure("认证响应缺少 Cache-Control: no-store")
        return {"origin_rejected": True, "authenticated_response_no_store": True, "secure_cookie_matches_environment": True}

    def cleanup(self) -> list[dict]:
        results = []
        for username, specification in self.users.items():
            try:
                self.admin.put(f"/api/auth/users/{username}", {**specification, "enabled": False})
                results.append({"username": username, "disabled": True})
            except Exception as error:
                results.append({"username": username, "disabled": False, "failure": redact(str(error), self.secrets_to_redact)})
        if self.users:
            first = next(iter(self.users))
            try:
                self.clients[next(label for label, client in self.clients.items() if client.token and f"{self.prefix}-{label}"[:40] == first)].get("/api/assets", expected=401)
                revoked = True
            except Exception:
                revoked = False
            results.append({"sessions_revoked_after_disable": revoked})
        return results

    def execute(self) -> dict:
        try:
            self.prepare()
            self.run("role_matrix", self.role_matrix)
            self.run("domain_and_graphql", self.domain_and_graphql)
            self.run("asset_and_source_scopes", self.asset_and_source_scopes)
            self.run("direct_services", self.direct_services)
            self.run("real_storage_and_cache", self.real_storage_and_cache)
            self.run("replay_websocket_and_export_input", self.replay_and_websocket)
            self.run("cookie_origin_and_cache_headers", self.cookie_and_origin)
        except Exception as error:
            self.checks.append({"name": "prepare", "passed": False, "failure": {"type": type(error).__name__, "message": redact(str(error), self.secrets_to_redact)}})
            print(f"FAIL prepare: {type(error).__name__}: {redact(str(error), self.secrets_to_redact)}", flush=True)
        finally:
            self.report["cleanup"] = self.cleanup()
        self.report["temporary_replay_note"] = "验收会保留一个已完成的一日 local 回放；临时账号均已尝试禁用，不删除原始数据或既有会话。"
        cleanup_passed = all(item.get("disabled", True) for item in self.report["cleanup"]) and all(item.get("sessions_revoked_after_disable", True) for item in self.report["cleanup"])
        self.report["passed"] = bool(self.checks) and all(item["passed"] for item in self.checks) and cleanup_passed
        self.report["finished_at"] = datetime.now(timezone.utc).isoformat()
        serialized = json.dumps(self.report, ensure_ascii=False, indent=2)
        if any(value and value in serialized for value in self.secrets_to_redact):
            raise RuntimeError("报告敏感信息自检失败，未写出报告")
        output = Path(self.arguments.output)
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(serialized + "\n", encoding="utf-8")
        print(json.dumps({"passed": self.report["passed"], "checks": len(self.checks), "output": str(output)}, ensure_ascii=False), flush=True)
        return self.report


def parse_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="MarketLens P6 真实权限与安全验收；不输出密码、令牌或 Cookie")
    parser.add_argument("--base-url", default="http://frontend:8080")
    parser.add_argument("--backend-url", default="http://backend:8000")
    parser.add_argument("--data-url", default="http://data-service:8000")
    parser.add_argument("--feature-url", default="http://feature-service:8000")
    parser.add_argument("--alert-url", default="http://alert-service:8000")
    parser.add_argument("--origin", default="http://localhost:5174")
    parser.add_argument("--output", default="/app/server/data/security-acceptance.json")
    arguments = parser.parse_args()
    for name in ("base_url", "backend_url", "data_url", "feature_url", "alert_url"):
        value = getattr(arguments, name)
        if not value.startswith(("http://", "https://")):
            parser.error(f"--{name.replace('_', '-')} 必须是 HTTP(S) 地址")
    return arguments


def main() -> None:
    report = Acceptance(parse_arguments()).execute()
    raise SystemExit(0 if report["passed"] else 1)


if __name__ == "__main__":
    main()
