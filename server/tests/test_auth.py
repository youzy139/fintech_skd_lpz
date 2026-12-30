from __future__ import annotations

import asyncio
import json
import sqlite3
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from functools import lru_cache

import jwt
import pytest
from fastapi import FastAPI, HTTPException, Request, WebSocket
from fastapi.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from app.core.auth import AuthMiddleware, AuthStore, COOKIE, Principal, SharedAuthCache, auth_store, outgoing_auth_headers, store_for
from app.data_service import create_data_app
from app.main import create_app
from test_api import fake_service

ORIGIN = {"Origin": "http://localhost:5173"}
PASSWORD = "test-only-password-123"


@pytest.fixture
def secured(monkeypatch, tmp_path):
    monkeypatch.setenv("AUTH_ENABLED", "true")
    monkeypatch.setenv("AUTH_DATABASE_PATH", str(tmp_path / "auth.sqlite3"))
    monkeypatch.delenv("AUTH_INITIAL_ADMIN_USERNAME", raising=False)
    monkeypatch.delenv("AUTH_INITIAL_ADMIN_PASSWORD", raising=False)
    store = auth_store()
    code = (tmp_path / "auth-bootstrap.txt").read_text()
    with TestClient(create_app(fake_service(), initialize=False)) as client:
        yield client, store, code
    store_for.cache_clear()


def bootstrap(client, code):
    response = client.post("/api/auth/bootstrap", json={"username": "admin", "password": PASSWORD, "setup_code": code}, headers=ORIGIN)
    assert response.status_code == 200, response.text
    return response


def create_user(store, username="observer", role="observer", domains=("market", "catalog")):
    store.save_user("admin", username, PASSWORD, role, domains, True, create=True)
    return store.login(username, PASSWORD)


def bearer(token):
    return {"Authorization": "Bearer " + token}


def test_setup_login_cookie_logout_and_single_use_bootstrap(secured):
    client, store, code = secured
    assert client.get("/api/auth/status").json() == {"enabled": True, "setup_required": True}
    missing = client.get("/api/assets", headers={"X-Request-ID": "trace.auth"})
    assert missing.status_code == 401
    assert missing.json()["error"] == {"code": "unauthenticated", "message": "请先登录", "request_id": "trace.auth"}
    assert missing.headers["WWW-Authenticate"] == "Bearer"
    assert client.get("/api/health/ready").status_code == 200
    invalid = client.post("/api/auth/bootstrap", json={"username": "admin", "password": PASSWORD, "setup_code": "incorrect"}, headers=ORIGIN)
    assert invalid.status_code == 403
    response = bootstrap(client, code)
    cookie = response.headers["set-cookie"]
    assert "HttpOnly" in cookie and "SameSite=strict" in cookie and "Path=/" in cookie
    assert response.headers["cache-control"] == "no-store"
    assert not store.path.with_name("auth-bootstrap.txt").exists()
    token = client.cookies.get(COOKIE)
    assert client.get("/api/auth/me").json()["role"] == "admin"
    assert client.post("/api/auth/bootstrap", json={"username": "other", "password": PASSWORD, "setup_code": code}, headers=ORIGIN).status_code == 403
    assert client.post("/api/auth/logout", headers=ORIGIN).status_code == 200
    assert client.get("/api/assets", headers=bearer(token)).status_code == 401
    assert client.post("/api/auth/login", json={"username": "admin", "password": "bad"}, headers=ORIGIN).status_code == 401
    assert client.post("/api/auth/login", json={"username": "admin", "password": PASSWORD}, headers=ORIGIN).status_code == 200


def test_private_initial_admin_is_created_once_and_not_reset(monkeypatch, tmp_path):
    path = tmp_path / "auth.sqlite3"
    monkeypatch.setenv("AUTH_INITIAL_ADMIN_USERNAME", "delivery-admin")
    monkeypatch.setenv("AUTH_INITIAL_ADMIN_PASSWORD", PASSWORD)

    first = AuthStore(path)
    assert first.status() == {"enabled": True, "setup_required": False}
    assert not path.with_name("auth-bootstrap.txt").exists()
    token = first.login("delivery-admin", PASSWORD)
    assert first.verify(token).role == "admin"

    monkeypatch.setenv("AUTH_INITIAL_ADMIN_PASSWORD", "replacement-password-456")
    second = AuthStore(path)
    assert second.login("delivery-admin", PASSWORD)
    with pytest.raises(HTTPException) as error:
        second.login("delivery-admin", "replacement-password-456")
    assert error.value.status_code == 401


def test_private_initial_admin_is_idempotent_across_service_starts(monkeypatch, tmp_path):
    path = tmp_path / "auth.sqlite3"
    monkeypatch.setenv("AUTH_INITIAL_ADMIN_USERNAME", "delivery-admin")
    monkeypatch.setenv("AUTH_INITIAL_ADMIN_PASSWORD", PASSWORD)
    with ThreadPoolExecutor(max_workers=4) as pool:
        stores = list(pool.map(lambda _: AuthStore(path), range(4)))
    with stores[0].connect() as db:
        assert db.execute("SELECT count(*) FROM auth_users").fetchone()[0] == 1
    assert all(store.login("delivery-admin", PASSWORD) for store in stores)


def test_private_initial_admin_rejects_invalid_password(monkeypatch, tmp_path):
    monkeypatch.setenv("AUTH_INITIAL_ADMIN_USERNAME", "delivery-admin")
    monkeypatch.setenv("AUTH_INITIAL_ADMIN_PASSWORD", "short")
    with pytest.raises(HTTPException) as error:
        AuthStore(tmp_path / "auth.sqlite3")
    assert error.value.status_code == 422


def test_csrf_and_login_throttle(secured):
    client, store, code = secured
    bootstrap(client, code)
    assert client.post("/api/auth/logout").status_code == 403
    assert client.post("/api/auth/logout", headers={"Origin": "https://evil.example"}).status_code == 403
    assert client.post("/api/auth/login", json={"username": "admin", "password": PASSWORD}, headers={"Origin": "https://evil.example"}).status_code == 403
    for _ in range(8):
        assert client.post("/api/auth/login", json={"username": "admin", "password": "wrong"}, headers=ORIGIN).status_code == 401
    limited = client.post("/api/auth/login", json={"username": "admin", "password": PASSWORD}, headers=ORIGIN)
    assert limited.status_code == 429
    assert int(limited.headers["Retry-After"]) > 0


def test_roles_data_scopes_and_graphql_aliases(secured, monkeypatch):
    client, store, code = secured
    bootstrap(client, code)
    observer = bearer(create_user(store))
    assert client.get("/api/assets", headers=observer).status_code == 200
    assert client.get("/api/features/metadata", headers=observer).status_code == 200
    assert client.get("/api/features/latest", headers=observer).status_code == 200
    assert client.get("/api/regimes/evaluation/stability", headers=observer).status_code == 200
    assert client.post("/api/regimes/evaluation/alerts", json={"annotation_version": "annotation-test", "events": []}, headers=observer).status_code == 422
    assert client.get("/api/research/cases/latest", headers=observer).status_code == 200
    assert client.get("/api/data/records", headers=observer).status_code == 200
    assert client.post("/api/replay/sessions", json={"start_date": "2024-01-01", "end_date": "2024-01-02"}, headers=observer).status_code == 403
    assert client.get("/api/auth/users", headers=observer).status_code == 403
    assert client.get("/api/system/metrics", headers=observer).status_code == 403
    assert client.get("/api/system/dependencies", headers=observer).status_code == 403
    assert client.get("/api/system/feature-cache", headers=observer).status_code == 403
    assert client.get("/api/system/computation-performance", headers=observer).status_code == 403
    assert client.get("/api/system/feature-cache-performance", headers=observer).status_code == 403
    assert client.get("/api/system/feature-visible-profiles", headers=observer).status_code == 403
    assert client.get("/api/system/page-performance", headers=observer).status_code == 403
    assert client.get("/api/system/feature-cache").status_code == 200
    assert client.get("/api/system/computation-performance").status_code == 200
    assert client.get("/api/system/feature-cache-performance").status_code == 200
    assert client.get("/api/system/feature-visible-profiles").status_code == 200
    monkeypatch.setattr("app.api.system.load_page_performance_report", lambda _: (_ for _ in ()).throw(FileNotFoundError("尚未生成页面加载性能报告")))
    assert client.get("/api/system/page-performance").status_code == 404
    assert client.put("/api/alert-rules", json={}, headers=observer).status_code == 403
    market = bearer(create_user(store, "market-user", domains=("market",)))
    assert client.get("/api/data/records", headers=market).status_code == 403
    assert client.get("/api/data/governance", headers=market).status_code == 403
    assert client.get("/api/data/files/unknown/governance", headers=market).status_code == 403
    assert client.get("/api/home/summary", headers=market).status_code == 403
    assert client.get("/api/replay/calendar", headers=market).status_code == 403
    result = client.post("/graphql", json={"query": "query Q { allowed: assets ...Private } fragment Private on Query { hidden: sourceSummary }"}, headers=market)
    assert "errors" in result.json()
    assert result.json()["errors"][0]["message"] == "没有访问此数据范围的权限"
    catalog = bearer(create_user(store, "catalog-user", domains=("catalog",)))
    assert client.get("/api/assets", headers=catalog).status_code == 403
    assert client.get("/api/features/metadata", headers=catalog).status_code == 403
    assert client.get("/api/features/latest", headers=catalog).status_code == 403
    assert client.get("/api/data/records", headers=catalog).status_code == 200
    assert client.get("/api/data/facets", headers=catalog).status_code == 200
    assert client.get("/api/data/records?measure=通胀", headers=catalog).status_code == 422
    assert client.get("/api/data/records?country=XX", headers=catalog).json()["total"] == 0
    assert client.get("/api/data/governance", headers=catalog).status_code == 200
    assert client.get("/api/data/files/unknown/governance", headers=catalog).status_code == 404
    assert client.post("/graphql", json={"query": "{ sourceSummary }"}, headers=catalog).json()["data"]["sourceSummary"]["total_records"] == 2
    analyst = bearer(create_user(store, "analyst", "analyst"))
    assert client.post("/api/replay/sessions", json={"start_date": "2024-01-01", "end_date": "2024-01-02"}, headers=analyst).status_code == 201
    metrics = client.get("/api/system/metrics").json()
    asset_metrics = next(item for item in metrics["routes"] if item["route"] == "/api/assets")
    assert asset_metrics["auth_p95_ms"] is not None
    assert asset_metrics["governance_p95_ms"] is not None


def test_jwt_verification_revocation_and_admin_invariants(secured):
    client, store, code = secured
    bootstrap(client, code)
    token = create_user(store)
    claims = store.claims(token)
    variants = [{**claims, "exp": int(time.time()) - 1}, {**claims, "aud": "other"}, {**claims, "iss": "other"}, {key: value for key, value in claims.items() if key != "jti"}]
    for payload in variants:
        signed = jwt.encode(payload, store.key, algorithm="HS256")
        assert client.get("/api/assets", headers=bearer(signed)).status_code == 401
    assert client.get("/api/assets", headers=bearer(token + "tampered")).status_code == 401
    assert client.put("/api/auth/users/admin", json={"role": "observer", "domains": ["market"], "enabled": True}, headers=ORIGIN).status_code == 409
    updated = client.put("/api/auth/users/observer", json={"role": "analyst", "domains": ["market", "catalog"], "enabled": True}, headers=ORIGIN)
    assert updated.status_code == 200
    assert client.get("/api/assets", headers=bearer(token)).status_code == 401
    fresh = store.login("observer", PASSWORD)
    store.save_user("admin", "observer", None, "analyst", ["market", "catalog"], False)
    assert client.get("/api/assets", headers=bearer(fresh)).status_code == 401


def test_service_identity_and_direct_service_access(secured):
    client, store, code = secured
    bootstrap(client, code)
    assert client.get("/api/internal/alert-states").status_code == 403
    service = bearer(store.service_token("backend"))
    assert client.get("/api/internal/alert-states", headers=service).status_code == 403
    assert client.post("/api/auth/users", json={}, headers=service).status_code == 403
    assert "Authorization" in outgoing_auth_headers()
    with TestClient(create_data_app(fake_service())) as direct:
        assert direct.get("/api/data/records").status_code == 401
        assert direct.get("/api/data/records", headers=service).status_code == 200
        token = create_user(store, "only-market", domains=("market",))
        assert direct.get("/api/data/records", headers=bearer(token)).status_code == 403


def test_user_administration_persistence_and_no_secret_disclosure(secured):
    client, store, code = secured
    bootstrap(client, code)
    payload = {"username": "new-reader", "password": PASSWORD, "role": "observer", "domains": ["catalog"]}
    assert client.post("/api/auth/users", json=payload, headers=ORIGIN).status_code == 201
    assert client.post("/api/auth/users", json=payload, headers=ORIGIN).status_code == 409
    listed = client.get("/api/auth/users")
    assert "password" not in listed.text and PASSWORD not in listed.text
    token = store.login("new-reader", PASSWORD)
    reopened = AuthStore(store.path)
    assert reopened.verify(token).domains == frozenset({"catalog"})
    updated = client.put("/api/auth/users/new-reader", json={"role": "analyst", "domains": ["market", "catalog"], "enabled": True, "password": "different-test-password"}, headers=ORIGIN)
    assert updated.status_code == 200
    assert client.get("/api/data/records", headers=bearer(token)).status_code == 401
    assert store.login("new-reader", "different-test-password")
    with store.connect() as db:
        audit = json_text = str([dict(row) for row in db.execute("SELECT * FROM auth_audit")])
        stored_password = db.execute("SELECT password FROM auth_users WHERE username='admin'").fetchone()[0]
    assert PASSWORD not in audit and token not in json_text and code not in audit
    assert stored_password != PASSWORD


def test_verify_reads_user_and_session_in_one_query_without_changing_revocation(secured, monkeypatch):
    client, store, code = secured
    bootstrap(client, code)
    token = store.login("admin", PASSWORD)
    selects = []
    original_connect = store.connect

    class CountingConnection:
        def __init__(self, delegate):
            self.delegate = delegate

        def execute(self, statement, parameters=()):
            if statement.lstrip().upper().startswith("SELECT"):
                selects.append(statement)
            return self.delegate.execute(statement, parameters)

    @contextmanager
    def counted_connection():
        with original_connect() as database:
            yield CountingConnection(database)

    monkeypatch.setattr(store, "connect", counted_connection)
    assert store.verify(token).username == "admin"
    assert len(selects) == 1
    with store.connect() as database:
        database.execute("DELETE FROM auth_sessions")
    with pytest.raises(HTTPException) as revoked:
        store.verify(token)
    assert revoked.value.status_code == 401


def test_asset_and_source_scopes_filter_resources_and_block_aggregates(secured):
    client, store, code = secured
    bootstrap(client, code)
    scoped = bearer(create_user(store, "scoped-reader"))
    store.save_user("admin", "scoped-reader", None, "observer", ["market", "catalog"], True, ["TEST"], ["source"])
    scoped = bearer(store.login("scoped-reader", PASSWORD))

    assert [item["code"] for item in client.get("/api/assets", headers=scoped).json()] == ["TEST"]
    assert client.get("/api/assets/TEST/series", headers=scoped).status_code == 200
    assert client.get("/api/assets/OTHER/series", headers=scoped).status_code == 404
    assert client.get("/api/regimes/latest", headers=scoped).status_code == 403
    assert client.get("/api/regimes/evaluation/stability", headers=scoped).status_code == 403
    assert client.post("/api/regimes/evaluation/alerts", json={"annotation_version": "annotation-test", "events": []}, headers=scoped).status_code == 403
    assert client.get("/api/research/cases/latest", headers=scoped).status_code == 403
    assert client.get("/api/research/cases/HIGH_VOLATILITY/2024-01-02", headers=scoped).status_code == 403
    assert client.get("/api/features/latest", headers=scoped).status_code == 403
    assert [item["id"] for item in client.get("/api/data/files", headers=scoped).json()["items"]] == ["source"]
    assert client.get("/api/data/files/source/records", headers=scoped).status_code == 200
    assert client.get("/api/data/files/other/records", headers=scoped).status_code == 404
    assert client.get("/api/data/summary", headers=scoped).status_code == 403
    assert client.get("/api/data/version", headers=scoped).status_code == 403
    assert client.get("/api/data/records", headers=scoped).status_code == 403
    assert client.get("/api/data/tags", headers=scoped).status_code == 403
    assert client.get("/api/data/facets", headers=scoped).status_code == 403
    assert client.get("/api/replay/calendar", headers=scoped).status_code == 403
    assert client.get("/api/home/summary", headers=scoped).status_code == 403
    assert client.post("/graphql", json={"query": "{ assets }"}, headers=scoped).json()["data"]["assets"][0]["code"] == "TEST"
    assert "errors" in client.post("/graphql", json={"query": "{ latestState }"}, headers=scoped).json()
    updated = client.put("/api/auth/users/scoped-reader", json={"role": "observer", "domains": ["market", "catalog"], "enabled": True}, headers=ORIGIN)
    assert updated.status_code == 200
    saved = next(user for user in store.users() if user["username"] == "scoped-reader")
    assert saved["assets"] == ["TEST"]
    assert saved["sources"] == ["source"]


def test_alert_evidence_receives_only_the_callers_source_allowlist(secured):
    client, store, code = secured
    bootstrap(client, code)
    store.save_user("admin", "evidence-reader", PASSWORD, "observer", ["market", "catalog"], True, ["*"], ["source"], create=True)
    token = store.login("evidence-reader", PASSWORD)
    calls = []

    def evidence(rule, event_date, allowed_sources=None):
        calls.append((rule, event_date, allowed_sources))
        return {"rule": rule, "event_time": event_date, "context": {"source_scope": "allowlist"}}

    client.app.state.service.alert_evidence = evidence
    response = client.get("/api/alerts/HIGH_VOLATILITY/2024-01-02", headers=bearer(token))
    assert response.status_code == 200
    assert response.json()["context"]["source_scope"] == "allowlist"
    assert calls == [("HIGH_VOLATILITY", "2024-01-02", frozenset({"source"}))]

    def research(allowed_sources=None):
        calls.append(("research", allowed_sources))
        return {"case_version": "research-case-v1", "evidence": {"context": {"source_scope": "allowlist"}}}

    client.app.state.service.research_case = research
    case = client.get("/api/research/cases/latest", headers=bearer(token))
    assert case.status_code == 200
    assert case.json()["evidence"]["context"]["source_scope"] == "allowlist"
    assert calls[-1] == ("research", frozenset({"source"}))

    client.app.state.service.research_case_for_event = evidence
    selected = client.get("/api/research/cases/HIGH_VOLATILITY/2024-01-02", headers=bearer(token))
    assert selected.status_code == 200
    assert calls[-1] == ("HIGH_VOLATILITY", "2024-01-02", frozenset({"source"}))


def test_scope_filtered_catalog_cache_does_not_leak_across_accounts(secured):
    client, store, code = secured
    bootstrap(client, code)
    full_scope = bearer(create_user(store, "full-reader"))
    limited = create_user(store, "limited-reader")
    store.save_user("admin", "limited-reader", None, "observer", ["market", "catalog"], True, ["OTHER-ASSET"], ["other-source"])
    limited = bearer(store.login("limited-reader", PASSWORD))
    service = client.app.state.service
    loader = service.source_files
    cache_loads = []

    @lru_cache(maxsize=8)
    def cached_source_files(kind, query, offset, limit):
        cache_loads.append((kind, query, offset, limit))
        return loader(kind, query, offset, limit)

    service.source_files = cached_source_files

    assert client.get("/api/data/files?limit=100", headers=full_scope).json()["total"] == 1
    restricted_files = client.get("/api/data/files", headers=limited).json()
    assert restricted_files["total"] == 0
    assert restricted_files["items"] == []
    assert client.get("/api/data/files/source/records", headers=limited).status_code == 404
    assert client.get("/api/assets", headers=limited).json() == []
    assert len(cache_loads) == 1


def test_existing_auth_database_migrates_users_to_full_scope(tmp_path):
    path = tmp_path / "legacy-auth.sqlite3"
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE auth_users (username TEXT PRIMARY KEY, password TEXT NOT NULL, role TEXT NOT NULL, domains TEXT NOT NULL, enabled INTEGER NOT NULL, version INTEGER NOT NULL)")
        db.execute("INSERT INTO auth_users VALUES(?,?,?,?,?,?)", ("legacy", "salt:digest", "observer", json.dumps(["catalog"]), 1, 1))

    migrated = AuthStore(path)
    user = migrated.users()[0]
    assert user["username"] == "legacy"
    assert user["assets"] == ["*"]
    assert user["sources"] == ["*"]


def test_websocket_auth_origin_logout_and_permission_revocation(secured):
    client, store, code = secured
    bootstrap(client, code)
    token = create_user(store)
    client.cookies.clear()
    with client.websocket_connect("/ws/replay/missing") as ws:
        with pytest.raises(WebSocketDisconnect) as closed:
            ws.receive_json()
        assert closed.value.code == 4401
    with client.websocket_connect("/ws/replay/missing", headers={"Cookie": COOKIE + "=" + token, "Origin": "https://evil.example"}) as ws:
        with pytest.raises(WebSocketDisconnect) as closed:
            ws.receive_json()
        assert closed.value.code == 4403


    headers = bearer(token)
    created = client.post("/api/replay/sessions", json={"start_date": "2024-01-01", "end_date": "2024-01-02"}, headers=bearer(create_user(store, "operator", "analyst"))).json()
    with client.websocket_connect("/ws/replay/" + created["id"], headers=headers) as ws:
        assert ws.receive_json()["type"] == "replay_snapshot"
        store.logout(token)
        with pytest.raises(WebSocketDisconnect) as closed:
            ws.receive_json()
        assert closed.value.code == 4401
    limited = create_user(store, "no-catalog", domains=("market",))
    with client.websocket_connect("/ws/replay/missing", headers=bearer(limited)) as ws:
        with pytest.raises(WebSocketDisconnect) as closed:
            ws.receive_json()
        assert closed.value.code == 4403
    store.save_user("admin", "limited-assets", PASSWORD, "observer", ["market", "catalog"], True, ["TEST"], ["*"], create=True)
    limited_assets = store.login("limited-assets", PASSWORD)
    with client.websocket_connect("/ws/replay/missing", headers=bearer(limited_assets)) as ws:
        with pytest.raises(WebSocketDisconnect) as closed:
            ws.receive_json()
        assert closed.value.code == 4403


def test_revocation_close_code_precedes_proxy_cleanup(secured):
    client, store, code = secured
    bootstrap(client, code)
    token = create_user(store)

    @client.app.websocket("/ws/cleanup")
    async def cleanup(websocket: WebSocket):
        await websocket.accept()
        try:
            await websocket.send_json({"connected": True})
            await asyncio.Event().wait()
        finally:
            await websocket.close(code=1000)

    with client.websocket_connect("/ws/cleanup", headers=bearer(token)) as ws:
        assert ws.receive_json()["connected"]
        store.logout(token)
        with pytest.raises(WebSocketDisconnect) as closed:
            ws.receive_json()
        assert closed.value.code == 4401

def test_verify_cache_hits_without_session_select_and_detects_other_worker_changes(monkeypatch, tmp_path):
    monkeypatch.setenv("AUTH_VERIFY_CACHE_TTL_SECONDS", "5")
    store = AuthStore(tmp_path / "auth.sqlite3")
    store.save_user("admin", "admin", PASSWORD, "admin", ["market", "catalog"], True, create=True)
    store.save_user("admin", "viewer-a", PASSWORD, "observer", ["market", "catalog"], True, create=True)
    store.save_user("admin", "viewer-b", PASSWORD, "observer", ["market", "catalog"], True, create=True)
    token_a = store.login("viewer-a", PASSWORD)
    token_b = store.login("viewer-b", PASSWORD)
    first = store.verify(token_a)
    selects = []
    original_connect = store.connect

    class CountingConnection:
        def __init__(self, delegate):
            self.delegate = delegate

        def execute(self, statement, parameters=()):
            if statement.lstrip().upper().startswith("SELECT"):
                selects.append(statement)
            return self.delegate.execute(statement, parameters)

    @contextmanager
    def counted_connection():
        with original_connect() as database:
            yield CountingConnection(database)

    monkeypatch.setattr(store, "connect", counted_connection)
    cached = store.verify(token_a)
    assert cached is first
    assert selects == []

    other = AuthStore(tmp_path / "auth.sqlite3")
    other.save_user("admin", "viewer-a", None, "observer", ["market", "catalog"], False)
    assert store.cached_principal(token_a) is None
    with pytest.raises(HTTPException) as revoked:
        store.verify(token_a)
    assert revoked.value.status_code == 401

    assert store.verify(token_b).username == "viewer-b"
    with store.connect() as database:
        database.execute("DELETE FROM auth_sessions WHERE username='viewer-b'")
    with pytest.raises(HTTPException) as revoked:
        store.verify(token_b)
    assert revoked.value.status_code == 401
    store.close()
    other.close()


def test_verify_cache_expires_and_rejects_invalid_ttl(monkeypatch, tmp_path):
    monkeypatch.setenv("AUTH_VERIFY_CACHE_TTL_SECONDS", "0.1")
    store = AuthStore(tmp_path / "auth.sqlite3")
    store.save_user("admin", "admin", PASSWORD, "admin", ["market", "catalog"], True, create=True)
    token = store.login("admin", PASSWORD)
    store.verify(token)
    assert store.cached_principal(token) is not None
    time.sleep(0.15)
    assert store.cached_principal(token) is None
    store.close()

    monkeypatch.setenv("AUTH_VERIFY_CACHE_TTL_SECONDS", "301")
    with pytest.raises(ValueError):
        AuthStore(tmp_path / "other-auth.sqlite3")


def test_http_auth_cache_is_invalidated_by_another_store(monkeypatch, tmp_path):
    monkeypatch.setenv("AUTH_ENABLED", "true")
    monkeypatch.setenv("AUTH_DATABASE_PATH", str(tmp_path / "auth.sqlite3"))
    monkeypatch.setenv("AUTH_VERIFY_CACHE_TTL_SECONDS", "5")
    monkeypatch.delenv("AUTH_INITIAL_ADMIN_USERNAME", raising=False)
    monkeypatch.delenv("AUTH_INITIAL_ADMIN_PASSWORD", raising=False)
    store_for.cache_clear()
    try:
        with TestClient(create_app(fake_service(), initialize=False)) as client:
            store = auth_store()
            code = (tmp_path / "auth-bootstrap.txt").read_text()
            bootstrap(client, code)
            token = create_user(store)
            assert client.get("/api/assets", headers=bearer(token)).status_code == 200
            other = AuthStore(tmp_path / "auth.sqlite3")
            other.save_user("admin", "observer", None, "observer", ["market", "catalog"], False)
            assert client.get("/api/assets", headers=bearer(token)).status_code == 401
            other.close()
    finally:
        store_for.cache_clear()

class FakeAsyncRedis:
    def __init__(self):
        self.data = {}

    async def mget(self, *keys):
        return [self.data.get(key) for key in keys]

    async def set(self, key, value, ex=None):
        self.data[key] = value.encode("utf-8") if isinstance(value, str) else value

    def bump(self):
        current = int(self.data.get(SharedAuthCache.EPOCH_KEY, b"0"))
        self.data[SharedAuthCache.EPOCH_KEY] = str(current + 1).encode("ascii")


def test_shared_auth_cache_validates_epoch_and_expiry(monkeypatch, tmp_path):
    store = AuthStore(tmp_path / "auth.sqlite3")
    store.save_user("admin", "admin", PASSWORD, "admin", ["market", "catalog"], True, create=True)
    token = store.login("admin", PASSWORD)
    principal = store.verify(token)
    client = FakeAsyncRedis()
    cache = SharedAuthCache(client, ttl_seconds=5)
    asyncio.run(cache.store(token, principal, "0"))
    assert asyncio.run(cache.lookup(token))[0] == principal
    client.bump()
    assert asyncio.run(cache.lookup(token)) == (None, "1")
    asyncio.run(cache.store(token, principal, "1"))
    assert asyncio.run(cache.lookup(token))[0] == principal

    expired = Principal("admin", "admin", frozenset({"market"}), int(time.time()) - 1)
    other_token = token + "-expired"
    asyncio.run(cache.store(other_token, expired, "1"))
    assert asyncio.run(cache.lookup(other_token))[0] is None

    service = Principal("backend", "service", frozenset({"market"}), int(time.time()) + 60, True)
    service_token = token + "-service"
    asyncio.run(cache.store(service_token, service, "1"))
    assert SharedAuthCache.key(service_token) not in client.data
    with pytest.raises(ValueError):
        SharedAuthCache(client, 0.5)
    with pytest.raises(ValueError):
        SharedAuthCache(client, 301)
    store.close()


def test_http_auth_shared_cache_skips_database_across_workers(monkeypatch, tmp_path):
    monkeypatch.setenv("AUTH_ENABLED", "true")
    monkeypatch.setenv("AUTH_DATABASE_PATH", str(tmp_path / "auth.sqlite3"))
    monkeypatch.setenv("AUTH_VERIFY_CACHE_TTL_SECONDS", "5")
    monkeypatch.delenv("AUTH_INITIAL_ADMIN_USERNAME", raising=False)
    monkeypatch.delenv("AUTH_INITIAL_ADMIN_PASSWORD", raising=False)
    store_for.cache_clear()
    store = auth_store()
    store.save_user("admin", "admin", PASSWORD, "admin", ["market", "catalog"], True, create=True)
    token = create_user(store)
    client = FakeAsyncRedis()
    shared = SharedAuthCache(client, ttl_seconds=5)
    app = FastAPI()
    app.add_middleware(AuthMiddleware, origins=["http://localhost:5173"], shared_cache=shared)

    @app.get("/api/assets")
    def assets(request: Request):
        return {"user": request.state.principal.username}

    with TestClient(app) as http:
        assert http.get("/api/assets", headers=bearer(token)).json() == {"user": "observer"}
        store._clear_verify_cache()
        selects = []
        original_connect = store.connect

        class CountingConnection:
            def __init__(self, delegate):
                self.delegate = delegate

            def execute(self, statement, parameters=()):
                if statement.lstrip().upper().startswith("SELECT"):
                    selects.append(statement)
                return self.delegate.execute(statement, parameters)

        @contextmanager
        def counted_connection():
            with original_connect() as database:
                yield CountingConnection(database)

        monkeypatch.setattr(store, "connect", counted_connection)
        assert http.get("/api/assets", headers=bearer(token)).status_code == 200
        assert selects == []
        assert store.cached_principal(token) is not None
        client.bump()
        store._clear_verify_cache()
        assert http.get("/api/assets", headers=bearer(token)).status_code == 200
        assert len(selects) == 1
        assert http.get("/api/assets", headers=bearer(token)).status_code == 200
        assert len(selects) == 1
    store_for.cache_clear()
