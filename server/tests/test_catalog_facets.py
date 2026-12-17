from __future__ import annotations

import csv

import pytest

from app.services.cache import CachedCatalogStore, LocalJsonCache
from app.services.catalog import CatalogStore
from app.services.catalog_facets import group_facets
from market_core.domain.sources import SourceFile


@pytest.fixture
def search(tmp_path):
    path = tmp_path / "科技.csv"
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["created_at_twitter", "text", "HomeCountry", "institution"])
        writer.writerows([
            ["2024-01-01", "人工智能", "CN", "A & B"],
            ["2024-01-02", "半导体", "CN", "B"],
            ["2024-01-03", "人工智能 半导体", "US", "A & B"],
            ["2024-01-04", "通胀", "CN", "A & B"],
        ])
    store = CatalogStore(tmp_path / "catalog.db")
    item = SourceFile.create(tmp_path, path, "social")
    store.import_file(item)
    try:
        yield store, item.id
    finally:
        store.close()


def test_distinct_fields_and_rare_topics_are_not_competing_for_the_same_limit():
    rows = [(f"国家编码:{i}", 3) for i in range(125)]
    result = group_facets(rows + [("收盘价", 2), ("相关方:X:Y", 2), ("通胀", 1), ("Sheet 数据", 1)])
    assert result["topics"] == [{"tag": "通胀", "records": 1}]
    values = {x["key"]: x["values"] for x in result["fields"]}
    assert len(values["country"]) == 125
    assert values["party"][0]["value"] == "X:Y"
    assert values["sheet"][0]["value"] == "数据"
    assert values["measure"][0]["value"] == "收盘价"


def test_field_intersection_paging_and_any_all(search):
    store, source = search
    assert store.list_facets("social")["fields"][0]["values"][0] == {"value": "CN", "records": 3}
    assert store.list_facets("news") == {"fields": [], "topics": []}
    filters = dict(tags=["人工智能", "半导体"], facets={"country": "CN"})
    for offset, text in enumerate(["半导体", "人工智能"]):
        page = store.list_records(None, None, None, offset, 1, **filters)
        assert page["total"] == 2
        assert page["items"][0]["title"] == text
    assert store.list_records(source, None, None, 0, 20, match="all", **filters)["total"] == 0
    assert store.list_records(source, "人工", "2024-01-01", 0, 20, **filters)["total"] == 1
    for match in ["any", "all"]:
        page = store.list_records(source, None, None, 0, 20, tags=filters["tags"], match=match,
                                  facets={"institution": "A & B", "country": "US"})
        assert page["total"] == len(page["items"]) == 1
    assert store.list_records(source, None, None, 0, 20, facets={"country": "%"})["total"] == 0


def test_cached_pages_are_partitioned_by_field_and_value(search):
    store, _ = search
    service = CachedCatalogStore(store, None, LocalJsonCache())
    assert service.list_facets(None) == store.list_facets(None)
    for country, total in [("CN", 3), ("US", 1), ("CN", 3)]:
        assert service.list_records(None, None, None, 0, 20, facets={"country": country})["total"] == total
