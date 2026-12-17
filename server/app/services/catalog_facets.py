"""Project the existing record-tag index into topics and exact field values."""
from __future__ import annotations

from typing import Any, Iterable

FIELDS = {
    "country": ("国家编码", "国家编码:"),
    "institution": ("机构", "机构:"),
    "party": ("相关方", "相关方:"),
    "sheet": ("工作表", "Sheet "),
    "measure": ("行情字段", ""),
}
MEASURES = ("收盘价", "收益率")


def group_facets(rows: Iterable[tuple[str, int]]) -> dict[str, Any]:
    fields = {key: [] for key in FIELDS}
    topics = []
    for tag, count in rows:
        for key, (_, prefix) in FIELDS.items():
            if (prefix and tag.startswith(prefix)) or (key == "measure" and tag in MEASURES):
                fields[key].append({"value": tag[len(prefix):], "records": int(count)})
                break
        else:
            topics.append({"tag": tag, "records": int(count)})
    return {"topics": topics, "fields": [
        {"key": key, "label": FIELDS[key][0], "values": values}
        for key, values in fields.items() if values
    ]}


def query_groups(tags: list[str], match: str, facets: dict[str, str] | None) -> tuple[list[str], str, list[str]]:
    """Intersect required field tags with a separate union only for mixed OR searches."""
    if not facets:
        return tags, match, []
    required = [FIELDS[key][1] + value for key, value in facets.items()]
    if match == "any" and len(tags) > 1:
        return required, "all", tags
    return list(dict.fromkeys(required + tags)), "all", []
