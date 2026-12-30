from __future__ import annotations

import argparse
import sys
from pathlib import Path

from app.core.config import SERVER_ROOT, load_config
from app.services.research_sources import SIDECAR_SUFFIX, prepare_research_sources, sync_prepared_research_sources

__all__ = ["SIDECAR_SUFFIX", "prepare_research_sources", "sync_prepared_research_sources", "main"]


def main() -> int:
    parser = argparse.ArgumentParser(description="在容器卷中准备短文件名研究摘要副本，不修改原始文件")
    parser.add_argument("--source", type=Path, help="宿主机未预处理时的原始摘要目录")
    parser.add_argument("--prepared-source", type=Path, help="宿主机预处理后的短文件名目录")
    parser.add_argument("--output", type=Path, default=SERVER_ROOT / "data" / "container-sources" / "research")
    parser.add_argument("--optional", action="store_true", help="缺少研究摘要时记录后跳过，不阻止主数据导入")
    args = parser.parse_args()
    source_root = args.source or load_config().data_root / "全球资金信息摘要" / "上科大版本摘要"
    try:
        if args.prepared_source is not None and (args.prepared_source / "manifest.json").is_file():
            result = sync_prepared_research_sources(args.prepared_source, args.output)
            print(f"宿主机研究摘要副本同步完成：{result}；目录：{args.output.resolve()}", flush=True)
        else:
            result = prepare_research_sources(source_root, args.output)
            print(f"容器研究摘要副本完成：{result}；目录：{args.output.resolve()}", flush=True)
        return 0
    except ValueError as error:
        if args.optional:
            print(f"跳过研究摘要短文件名副本：{error}", flush=True)
            return 0
        print(f"研究摘要准备失败：{error}", file=sys.stderr, flush=True)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
