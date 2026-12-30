from __future__ import annotations

import hashlib
import json
import shutil
from pathlib import Path

SIDECAR_SUFFIX = ".source-name.json"


def _write_json(path: Path, value: object) -> None:
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(value, ensure_ascii=False, sort_keys=True) + "\n", encoding="utf-8")
    temporary.replace(path)


def _previous_generated_files(output_root: Path) -> set[str]:
    manifest_path = output_root / "manifest.json"
    if not manifest_path.is_file():
        return set()
    value = json.loads(manifest_path.read_text(encoding="utf-8"))
    if not isinstance(value, dict) or not isinstance(value.get("generated_files"), list):
        raise ValueError(f"研究摘要清单格式无效：{manifest_path}")
    if not all(isinstance(name, str) and Path(name).name == name for name in value["generated_files"]):
        raise ValueError(f"研究摘要清单包含非法文件名：{manifest_path}")
    return set(value["generated_files"])


def prepare_research_sources(source_root: Path, output_root: Path) -> dict[str, int]:
    source_root = source_root.resolve()
    output_root = output_root.resolve()
    if source_root == output_root:
        raise ValueError("派生目录不能与原始摘要目录相同")
    sources = sorted(source_root.glob("*.md"))
    if not sources:
        raise ValueError(f"未发现研究摘要：{source_root}；Windows/Docker Desktop 请先在宿主机运行 scripts/prepare_research.py")
    output_root.mkdir(parents=True, exist_ok=True)
    previous = _previous_generated_files(output_root)
    generated = set()
    copied = 0
    unchanged = 0
    for source in sources:
        digest = hashlib.sha256(source.name.encode("utf-8")).hexdigest()[:16]
        target_name = f"{source.stem[:10]}-{digest}"
        markdown_name = target_name + ".md"
        sidecar_name = target_name + SIDECAR_SUFFIX
        target = output_root / markdown_name
        if target.is_file() and target.read_bytes() == source.read_bytes():
            unchanged += 1
        else:
            temporary = target.with_suffix(".tmp")
            shutil.copy2(source, temporary)
            temporary.replace(target)
            copied += 1
        _write_json(output_root / sidecar_name, {"original_name": source.name})
        generated.update((markdown_name, sidecar_name))
    for name in sorted(previous - generated):
        path = output_root / name
        if path.is_file():
            path.unlink()
    _write_json(output_root / "manifest.json", {"generated_files": sorted(generated), "source_count": len(sources)})
    return {"sources": len(sources), "copied": copied, "unchanged": unchanged, "removed": len(previous - generated)}


def sync_prepared_research_sources(source_root: Path, output_root: Path) -> dict[str, int]:
    """Copy host-prepared short names into the container-visible volume without renaming again."""
    source_root = source_root.resolve()
    output_root = output_root.resolve()
    if source_root == output_root:
        raise ValueError("派生目录不能与宿主机预处理目录相同")
    manifest_path = source_root / "manifest.json"
    if not manifest_path.is_file():
        raise ValueError(f"未发现宿主机准备的研究摘要清单：{manifest_path}")
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    if not isinstance(manifest, dict) or not isinstance(manifest.get("generated_files"), list):
        raise ValueError(f"宿主机研究摘要清单格式无效：{manifest_path}")
    names = manifest["generated_files"]
    source_count = manifest.get("source_count")
    if not isinstance(source_count, int) or source_count <= 0:
        raise ValueError(f"宿主机研究摘要数量无效：{manifest_path}")
    if not names or len(set(names)) != len(names):
        raise ValueError(f"宿主机研究摘要清单为空或含重复项：{manifest_path}")
    for name in names:
        if not isinstance(name, str) or Path(name).name != name or name in {".", ".."}:
            raise ValueError(f"宿主机研究摘要清单包含非法文件名：{manifest_path}")
        if not (source_root / name).is_file():
            raise ValueError(f"宿主机研究摘要文件缺失：{source_root / name}")
    output_root.mkdir(parents=True, exist_ok=True)
    previous = _previous_generated_files(output_root)
    generated = set(names)
    copied = 0
    unchanged = 0
    for name in names:
        source = source_root / name
        target = output_root / name
        if target.is_file() and target.read_bytes() == source.read_bytes():
            unchanged += 1
        else:
            temporary = target.with_suffix(target.suffix + ".tmp")
            shutil.copy2(source, temporary)
            temporary.replace(target)
            copied += 1
    for name in sorted(previous - generated):
        path = output_root / name
        if path.is_file():
            path.unlink()
    _write_json(output_root / "manifest.json", {"generated_files": sorted(generated), "source_count": source_count})
    return {"sources": source_count, "copied": copied, "unchanged": unchanged, "removed": len(previous - generated)}
