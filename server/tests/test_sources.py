from __future__ import annotations

import csv
import sys
from pathlib import Path

from openpyxl import Workbook

from app.services.prepare_container_data import main as prepare_container_data, prepare_research_sources
from market_core.domain.sources import SourceFile
from market_core.ingestion.sources import discover_sources, iter_records, source_sheets


def source(tmp_path: Path, name: str, kind: str) -> SourceFile:
    path = tmp_path / name
    path.parent.mkdir(parents=True, exist_ok=True)
    if not path.exists():
        path.touch()
    return SourceFile.create(tmp_path, path, kind)


def test_news_multiline_html_is_one_logical_record(tmp_path: Path):
    item = source(tmp_path, "news.csv", "news")
    with item.absolute_path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["1", "标题", '<p>第一行\n第二行</p>', "来源", "0", "", "[]", "1", "2", "2024-01-02", "1"])
    records = list(iter_records(item))
    assert len(records) == 1
    assert records[0].event_date == "2024-01-02"
    assert "\n" in records[0].payload["column_3"]
    assert records[0].payload["column_8"] == "1"
    assert records[0].payload["column_9"] == "2"
    assert records[0].payload["column_10"] == "2024-01-02"
    assert set(records[0].payload) == {f"column_{index}" for index in range(1, 12)}
    assert "published_at" not in records[0].payload
    assert "timezone" not in records[0].payload


def test_social_event_date_is_normalized_without_changing_raw_value(tmp_path: Path):
    item = source(tmp_path, "social.csv", "social")
    with item.absolute_path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=["created_at_twitter", "text"])
        writer.writeheader()
        writer.writerow({"created_at_twitter": "2026/7/9 2", "text": "帖子"})
        writer.writerow({"created_at_twitter": "2026/13/9 2", "text": "无效日期"})
    records = list(iter_records(item))
    assert records[0].event_date == "2026-07-09"
    assert records[0].payload["created_at_twitter"] == "2026/7/9 2"
    assert records[1].event_date is None


def test_indicator_reads_every_sheet(tmp_path: Path):
    item = source(tmp_path, "indicators.xlsx", "indicator")
    workbook = Workbook()
    workbook.active.title = "X01"
    workbook["X01"].append(["日期", "序列1"])
    workbook["X01"].append(["2024-01-01", 2])
    workbook.create_sheet("X02").append(["日期", "序列1"])
    workbook["X02"].append(["2024-01-02", 3])
    workbook.save(item.absolute_path)
    records = list(iter_records(item))
    assert [record.payload["_sheet"] for record in records] == ["X01", "X02"]
    assert source_sheets(item) == ["X01", "X02"]


def test_research_metadata_is_parsed(tmp_path: Path):
    item = source(tmp_path, "2024-05-02-机构A-市场摘要.md", "research")
    item.absolute_path.write_text("### 主要观点\n正文", encoding="utf-8")
    record = list(iter_records(item))[0]
    assert record.event_date == "2024-05-02"
    assert record.title == "市场摘要"
    assert record.payload["institution"] == "机构A"


def test_container_research_preparation_preserves_content_and_metadata(tmp_path: Path):
    source_root = tmp_path / "source"
    output_root = tmp_path / "output"
    original_name = "2024-05-02-机构A-" + "很长的研究标题" * 8 + ".md"
    source_root.mkdir()
    original = source_root / original_name
    original.write_text("### 主要观点\n正文", encoding="utf-8")
    assert prepare_research_sources(source_root, output_root)["sources"] == 1
    prepared = list(output_root.glob("*.md"))
    assert len(prepared) == 1
    assert len(prepared[0].name.encode("utf-8")) < 100
    assert prepared[0].read_text(encoding="utf-8") == original.read_text(encoding="utf-8")
    item = SourceFile.create(output_root, prepared[0], "research")
    record = list(iter_records(item))[0]
    assert record.event_date == "2024-05-02"
    assert record.title == original_name.removesuffix(".md").split("-", 3)[3].split("-", 1)[1]
    assert record.payload["institution"] == "机构A"
    assert record.payload["source_original_name"] == original_name
    assert prepare_research_sources(source_root, output_root)["unchanged"] == 1


def test_optional_container_research_preparation_skips_missing_source(tmp_path: Path, monkeypatch, capsys):
    monkeypatch.setattr(sys, "argv", [
        "prepare_container_data", "--source", str(tmp_path / "missing"),
        "--output", str(tmp_path / "output"), "--optional",
    ])
    assert prepare_container_data() == 0
    assert "跳过研究摘要短文件名副本" in capsys.readouterr().out
