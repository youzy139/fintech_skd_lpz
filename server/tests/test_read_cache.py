from __future__ import annotations

from time import monotonic

from server.app.services.read_cache import VersionedCatalogReader


class FakeCatalog:
    def __init__(self):
        self.version = "v1"
        self.summary_calls = 0
        self.record_calls = 0

    def data_version(self):
        return self.version

    def summary(self):
        self.summary_calls += 1
        return {"total_files": self.summary_calls, "items": [{"id": 1}]}

    def list_records(self, source_id, query, date, offset, limit, kind=None, tag=None, tags=None, match="any", facets=None):
        self.record_calls += 1
        return {"version": self.version, "offset": offset, "limit": limit, "tags": list(tags or []),
                "facets": dict(facets or {})}


def test_versioned_reader_caches_and_invalidates_when_version_expires():
    delegate = FakeCatalog()
    reader = VersionedCatalogReader(delegate, ttl_seconds=60, max_entries=8)
    first = reader.summary()
    assert reader.summary() == first
    assert delegate.summary_calls == 1
    records = reader.list_records(None, None, None, 0, 20, kind="calendar", tags=["a"], facets={"b": "c"})
    assert reader.list_records(None, None, None, 0, 20, kind="calendar", tags=["a"], facets={"b": "c"}) == records
    assert delegate.record_calls == 1
    assert reader.list_records(None, None, None, 20, 20, kind="calendar")["offset"] == 20
    assert delegate.record_calls == 2

    delegate.version = "v2"
    reader._version = (monotonic() - 100, "v1")
    changed = reader.summary()
    assert changed["total_files"] == 2
    assert delegate.summary_calls == 2
    assert reader.data_version() == "v2"
    assert reader.list_records(None, None, None, 0, 20, kind="calendar")["version"] == "v2"
