#!/usr/bin/env python3
"""在宿主机生成研究摘要的短文件名副本，供 Docker Desktop 挂载到 Linux 容器。"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "server"))

from app.services.research_sources import prepare_research_sources  # noqa: E402


def main() -> int:
    parser = argparse.ArgumentParser(description="在宿主机准备短文件名研究摘要副本；原始文件只读")
    parser.add_argument("--source", type=Path, default=ROOT / "competition-data" / "全球资金信息摘要" / "上科大版本摘要")
    parser.add_argument("--output", type=Path, default=ROOT / "server" / "data" / "container-sources" / "research")
    args = parser.parse_args()
    try:
        result = prepare_research_sources(args.source, args.output)
    except ValueError as error:
        print(f"宿主机研究摘要准备失败：{error}", file=sys.stderr, flush=True)
        return 1
    print(f"宿主机研究摘要短文件名副本完成：{json.dumps(result, ensure_ascii=False)}；目录：{args.output.resolve()}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
