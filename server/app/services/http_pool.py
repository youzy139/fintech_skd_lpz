from __future__ import annotations

import http.client
import threading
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

    def __init__(self):
        self._local = threading.local()

    def _connection(self, parsed, timeout):
        key = (parsed.scheme, parsed.hostname, parsed.port or (443 if parsed.scheme == "https" else 80))
        connections = getattr(self._local, "connections", None)
        if connections is None:
            connections = self._local.connections = {}
        connection = connections.get(key)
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
                return result
            except (OSError, http.client.HTTPException):
                connection.close()
                connections.pop(key, None)
                if attempt == 0 and method in {"GET", "HEAD"}:
                    _, connections, connection = self._connection(parsed, timeout)
                    continue
                raise
        raise OSError("pooled HTTP request failed")
