from __future__ import annotations

import copy
import threading
from collections import OrderedDict
from threading import Lock
from time import monotonic
from typing import Any, Callable


class VersionedCatalogReader:
    """Short-lived versioned cache in front of the remote data-service reader."""

    def __init__(self, delegate, ttl_seconds: float = 1.0, max_entries: int = 512):
        if ttl_seconds <= 0 or max_entries < 1:
            raise ValueError("catalog cache TTL and capacity must be positive")
        self.delegate = delegate
        self.ttl_seconds = float(ttl_seconds)
        self.max_entries = max_entries
        self._lock = Lock()
        self._version_lock = Lock()
        self._version: tuple[float, str] | None = None
        self._entries: OrderedDict[tuple[Any, ...], Any] = OrderedDict()
        self._inflight: dict[tuple[Any, ...], threading.Event] = {}

    def _current_version(self) -> str:
        now = monotonic()
        with self._lock:
            if self._version is not None and now - self._version[0] < self.ttl_seconds:
                return self._version[1]
        with self._version_lock:
            now = monotonic()
            with self._lock:
                if self._version is not None and now - self._version[0] < self.ttl_seconds:
                    return self._version[1]
            version = self.delegate.data_version()
            with self._lock:
                previous = self._version[1] if self._version is not None else None
                self._version = (monotonic(), version)
                if previous is not None and previous != version:
                    self._entries.clear()
            return version

    def _read(self, method: str, arguments: tuple[Any, ...], loader: Callable[[], Any]) -> Any:
        version = self._current_version()
        key = (version, method, arguments)
        while True:
            with self._lock:
                if key in self._entries:
                    value = self._entries.pop(key)
                    self._entries[key] = value
                    return copy.deepcopy(value)
                event = self._inflight.get(key)
                if event is None:
                    event = self._inflight[key] = threading.Event()
                    owner = True
                else:
                    owner = False
            if not owner:
                if not event.wait(timeout=30):
                    raise TimeoutError("catalog read cache load timed out")
                with self._lock:
                    if key in self._entries:
                        value = self._entries.pop(key)
                        self._entries[key] = value
                        return copy.deepcopy(value)
                    if key in self._inflight:
                        continue
                continue
            try:
                value = loader()
                with self._lock:
                    self._entries[key] = copy.deepcopy(value)
                    while len(self._entries) > self.max_entries:
                        self._entries.popitem(last=False)
                return value
            finally:
                with self._lock:
                    self._inflight.pop(key, None)
                event.set()

    def data_version(self) -> str:
        return self._current_version()

    def summary(self) -> dict[str, Any]:
        return self._read("summary", (), self.delegate.summary)

    def overview(self, kind: str | None) -> dict[str, Any]:
        return self._read("overview", (kind,), lambda: self.delegate.overview(kind))

    def governance(self, kind: str | None) -> dict[str, Any]:
        return self._read("governance", (kind,), lambda: self.delegate.governance(kind))

    def file_governance(self, source_id: str) -> dict[str, Any] | None:
        return self._read("file_governance", (source_id,), lambda: self.delegate.file_governance(source_id))

    def list_facets(self, kind: str | None) -> dict[str, Any]:
        return self._read("facets", (kind,), lambda: self.delegate.list_facets(kind))

    def list_tags(self, kind: str | None) -> list[dict[str, Any]]:
        return self._read("tags", (kind,), lambda: self.delegate.list_tags(kind))

    def list_files(self, kind: str | None, query: str | None, offset: int, limit: int) -> dict[str, Any]:
        return self._read("files", (kind, query, offset, limit),
                          lambda: self.delegate.list_files(kind, query, offset, limit))

    def list_records(self, source_id: str | None, query: str | None, date: str | None,
                     offset: int, limit: int, kind: str | None = None, tag: str | None = None,
                     tags: list[str] | None = None, match: str = "any",
                     facets: dict[str, str] | None = None) -> dict[str, Any]:
        arguments = (source_id, query, date, offset, limit, kind, tag, tuple(tags or []), match,
                     tuple(sorted((facets or {}).items())))
        return self._read("records", arguments, lambda: self.delegate.list_records(
            source_id, query, date, offset, limit, kind, tag, tags, match, facets))

    def close(self) -> None:
        close = getattr(self.delegate, "close", None)
        if close is not None:
            close()
