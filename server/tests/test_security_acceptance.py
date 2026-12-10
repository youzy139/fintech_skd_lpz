from __future__ import annotations

import io
import json
import urllib.error

import pytest

from server.app.services.cache import CachedCatalogStore
from server.benchmarks.security_acceptance import Acceptance, ApiClient, ApiResponse, CheckFailure, catalog_files_cache_key, evidence_source_ids, redact


def test_catalog_files_cache_key_matches_production_key_exactly():
    store = CachedCatalogStore.__new__(CachedCatalogStore)
    store.namespace = "marketlens:catalog:v1"
    expected = store._cache_key("files", ["asset", None, 100], "version-123")
    assert catalog_files_cache_key("marketlens:catalog:v1", "version-123", "asset", 100) == expected


def test_evidence_source_ids_support_record_identity_without_exposing_payload():
    evidence = {
        "context": {
            "sources": [
                {"items": [{"source_id": "calendar-a", "title": "not returned"}, {"record_id": "calendar-b:12"}]},
                {"items": []},
            ]
        }
    }
    assert evidence_source_ids(evidence) == {"calendar-a", "calendar-b"}
    assert evidence_source_ids({}) == set()


def test_redact_removes_every_secret_and_uses_longest_match_first():
    values = {"token-short", "token-longer-value", "password"}
    assert redact("token-longer-value token-short password", values) == "<redacted> <redacted> <redacted>"
    assert redact("", values) == ""


def test_http_status_failure_does_not_include_sensitive_response_body(monkeypatch):
    secret = "response-token-that-must-not-leak"

    def rejected(request, timeout):
        raise urllib.error.HTTPError(request.full_url, 403, "Forbidden", None, io.BytesIO(json.dumps({"token": secret}).encode()))

    monkeypatch.setattr("urllib.request.urlopen", rejected)
    client = ApiClient("http://service", "http://localhost:5174", {secret})
    with pytest.raises(CheckFailure) as error:
        client.get("/api/private")
    assert "expected HTTP 200, received 403" in str(error.value)
    assert secret not in str(error.value)


def test_login_requires_cookie_security_attributes_and_records_token_for_redaction(monkeypatch):
    class Response:
        status = 200
        headers = {"Set-Cookie": "marketlens_session=session-secret; Path=/; HttpOnly; SameSite=strict"}

        def __enter__(self):
            return self

        def __exit__(self, *arguments):
            return None

        def read(self):
            return b'{"role":"admin"}'

    monkeypatch.setattr("urllib.request.urlopen", lambda request, timeout: Response())
    client = ApiClient("http://service", "http://localhost:5174", set())
    client.login("admin", "test-password")
    assert client.token == "session-secret"
    assert "session-secret" in client.secrets_to_redact


def test_cookie_origin_check_reads_response_headers_instead_of_json_list():
    class Admin:
        def __init__(self):
            self.origin = ""

        def post(self, path, payload, *, expected, origin):
            assert path == "/api/auth/login"
            assert expected == 403
            self.origin = origin

        def request(self, method, path):
            assert (method, path) == ("GET", "/api/assets")
            return ApiResponse(200, [], {"cache-control": "no-store"})

    acceptance = Acceptance.__new__(Acceptance)
    acceptance.admin = Admin()
    assert acceptance.cookie_and_origin() == {
        "origin_rejected": True,
        "authenticated_response_no_store": True,
        "secure_cookie_matches_environment": True,
    }
    assert acceptance.admin.origin == "https://evil.example"


def test_login_obeys_retry_after_with_bounded_retries(monkeypatch):
    class Response:
        status = 200
        headers = {"Set-Cookie": "marketlens_session=session-secret; Path=/; HttpOnly; SameSite=strict"}

        def __enter__(self):
            return self

        def __exit__(self, *arguments):
            return None

        def read(self):
            return b'{"role":"admin"}'

    calls = []

    def rate_limited_once(request, timeout):
        calls.append(request.full_url)
        if len(calls) == 1:
            raise urllib.error.HTTPError(request.full_url, 429, "Too Many Requests", {"Retry-After": "7"}, io.BytesIO(b"{}"))
        return Response()

    waits = []
    monkeypatch.setattr("urllib.request.urlopen", rate_limited_once)
    monkeypatch.setattr("server.benchmarks.security_acceptance.time.sleep", waits.append)
    client = ApiClient("http://service", "http://localhost:5174", set())
    client.login("admin", "test-password")
    assert waits == [7]
    assert len(calls) == 2
    assert client.token == "session-secret"
