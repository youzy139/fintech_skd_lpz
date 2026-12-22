from __future__ import annotations

import asyncio
import http.client
import select
import socket
import threading
import weakref
from time import monotonic
from urllib.parse import urlsplit


class HeaderMap:
    """Small case-insensitive mapping for pooled HTTP responses."""

    def __init__(self, pairs):
        self._items = list(pairs)
        self._values = {key.lower(): value for key, value in self._items}

    def get(self, key: str, default=None):
        return self._values.get(key.lower(), default)

    def __getitem__(self, key: str):
        return self.get(key)

    def __contains__(self, key: str):
        return key.lower() in self._values

    def __iter__(self):
        return (key for key, _ in self._items)


class PooledHttpClient:
    """Thread-local persistent HTTP/1.1 connections with bounded timeouts."""

    def __init__(self, max_idle_seconds: float = 2.0):
        self._local = threading.local()
        self.max_idle_seconds = max_idle_seconds

    @staticmethod
    def _usable(connection) -> bool:
        sock = getattr(connection, "sock", None)
        if sock is None:
            return False
        try:
            readable, _, _ = select.select([sock], [], [], 0)
            if readable:
                return False
        except (OSError, ValueError):
            return False
        return True

    def _connection(self, parsed, timeout):
        key = (parsed.scheme, parsed.hostname, parsed.port or (443 if parsed.scheme == "https" else 80))
        connections = getattr(self._local, "connections", None)
        if connections is None:
            connections = self._local.connections = {}
        last_used = getattr(self._local, "last_used", None)
        if last_used is None:
            last_used = self._local.last_used = {}
        connection = connections.get(key)
        if connection is not None:
            stale = monotonic() - last_used.get(key, 0.0) > self.max_idle_seconds
            if stale or not self._usable(connection):
                connection.close()
                connections.pop(key, None)
                connection = None
        if connection is None:
            if parsed.scheme == "https":
                connection = http.client.HTTPSConnection(key[1], key[2], timeout=timeout)
            else:
                connection = http.client.HTTPConnection(key[1], key[2], timeout=timeout)
            connections[key] = connection
        return key, connections, connection

    def request(self, method: str, url: str, headers: dict[str, str] | None = None,
                body: bytes | None = None, timeout: float = 10.0):
        parsed = urlsplit(url)
        if parsed.scheme not in {"http", "https"} or not parsed.hostname:
            raise ValueError("HTTP URL required")
        path = parsed.path or "/"
        if parsed.query:
            path += "?" + parsed.query
        key, connections, connection = self._connection(parsed, timeout)
        for attempt in range(2):
            try:
                connection.request(method, path, body=body, headers=headers or {})
                response = connection.getresponse()
                payload = response.read()
                result = response.status, HeaderMap(response.getheaders()), payload
                if response.will_close:
                    connection.close()
                    connections.pop(key, None)
                else:
                    last_used = getattr(self._local, "last_used", None)
                    if last_used is not None:
                        last_used[key] = monotonic()
                return result
            except (OSError, http.client.HTTPException):
                connection.close()
                connections.pop(key, None)
                last_used = getattr(self._local, "last_used", None)
                if last_used is not None:
                    last_used.pop(key, None)
                if attempt == 0 and method in {"GET", "HEAD"}:
                    last_used = getattr(self._local, "last_used", None)
                    if last_used is not None:
                        last_used.pop(key, None)
                    _, connections, connection = self._connection(parsed, timeout)
                    continue
                raise
        raise OSError("pooled HTTP request failed")


class AsyncPooledHttpClient:
    """Event-loop local async HTTP/1.1 connection pool; no thread-pool hop per proxy call."""

    def __init__(self, max_connections: int = 256, max_keepalive_connections: int = 128,
                 keepalive_expiry: float = 30.0):
        self._clients: "weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, object]" = weakref.WeakKeyDictionary()
        self._lock = threading.Lock()
        self._limits = (max_connections, max_keepalive_connections, keepalive_expiry)

    def _client(self):
        import httpx

        loop = asyncio.get_running_loop()
        with self._lock:
            client = self._clients.get(loop)
            if client is None:
                max_connections, max_keepalive, expiry = self._limits
                client = httpx.AsyncClient(
                    limits=httpx.Limits(
                        max_connections=max_connections,
                        max_keepalive_connections=max_keepalive,
                        keepalive_expiry=expiry,
                    ),
                    timeout=None,
                    trust_env=False,
                    follow_redirects=False,
                    http2=False,
                )
                self._clients[loop] = client
            return client

    async def request(self, method: str, url: str, headers: dict[str, str] | None = None,
                      body: bytes | None = None, timeout: float = 10.0):
        import httpx

        client = self._client()
        try:
            response = await client.request(
                method, url, headers=headers or {}, content=body, timeout=timeout)
        except httpx.TimeoutException as error:
            raise TimeoutError("async HTTP request timed out") from error
        except (httpx.HTTPError, OSError) as error:
            raise OSError("async HTTP request failed") from error
        return response.status_code, HeaderMap(response.headers.items()), response.content

    async def aclose(self) -> None:
        loop = asyncio.get_running_loop()
        with self._lock:
            client = self._clients.pop(loop, None)
        if client is not None:
            await client.aclose()
