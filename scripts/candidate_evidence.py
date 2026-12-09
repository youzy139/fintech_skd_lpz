from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Sequence

ROOT = Path(__file__).resolve().parents[1]
RUNS_FILE = "runs.jsonl"
INDEX_FILE = "index.json"
INDEX_DIGEST_FILE = "index.sha256"
LABEL_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,79}$")


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def iso_time(value: datetime) -> str:
    return value.isoformat().replace("+00:00", "Z")


def file_digest(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def json_bytes(value: Any) -> bytes:
    return (json.dumps(value, ensure_ascii=False, indent=2, allow_nan=False) + "\n").encode("utf-8")


def source_revision(root: Path) -> str:
    if os.getenv("MARKETLENS_GIT_REVISION"):
        return os.environ["MARKETLENS_GIT_REVISION"]
    result = subprocess.run(["git", "rev-parse", "HEAD"], cwd=root, capture_output=True, text=True, check=False)
    return result.stdout.strip() if result.returncode == 0 else "unknown"


def tracked_tree_clean(root: Path) -> bool:
    result = subprocess.run(
        ["git", "status", "--porcelain", "--untracked-files=no"],
        cwd=root, capture_output=True, text=True, check=False,
    )
    return result.returncode == 0 and not result.stdout.strip()


def evidence_directory(root: Path, value: str | Path) -> Path:
    root = root.resolve()
    allowed = (root / "server" / "data").resolve()
    directory = (root / value).resolve() if not Path(value).is_absolute() else Path(value).resolve()
    try:
        directory.relative_to(allowed)
    except ValueError as error:
        raise ValueError("证据目录必须位于项目 server/data 内") from error
    directory.mkdir(parents=True, exist_ok=True)
    return directory


def relative_path(root: Path, path: Path) -> str:
    try:
        return path.resolve().relative_to(root.resolve()).as_posix()
    except ValueError:
        return path.resolve().as_posix()


def run_command(
    root: Path,
    evidence: Path,
    label: str,
    command: Sequence[str],
    revision: str | None = None,
) -> dict[str, Any]:
    if not LABEL_PATTERN.fullmatch(label):
        raise ValueError("检查标签只能包含字母、数字、点、下划线和连字符")
    if not command:
        raise ValueError("必须提供要执行的命令")
    started = utc_now()
    log_path = evidence / f"{label}-{started.strftime('%Y%m%dT%H%M%S.%fZ')}.log"
    env = dict(os.environ, PYTHONUTF8="1")
    with log_path.open("w", encoding="utf-8", newline="\n") as log:
        log.write(f"label: {label}\nstarted_at: {iso_time(started)}\ncommand: {json.dumps(list(command), ensure_ascii=False)}\n\n")
        log.flush()
        process = subprocess.Popen(
            list(command), cwd=root, env=env, stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT, text=True, encoding="utf-8", errors="replace", bufsize=1,
        )
        assert process.stdout is not None
        try:
            for line in process.stdout:
                sys.stdout.write(line)
                sys.stdout.flush()
                log.write(line)
                log.flush()
            exit_code = process.wait()
        except BaseException:
            process.terminate()
            process.wait(timeout=10)
            raise
        ended = utc_now()
        log.write(f"\nended_at: {iso_time(ended)}\nexit_code: {exit_code}\n")
    record = {
        "schema_version": 1,
        "label": label,
        "command": list(command),
        "started_at": iso_time(started),
        "ended_at": iso_time(ended),
        "duration_ms": round((ended - started).total_seconds() * 1000, 3),
        "exit_code": exit_code,
        "conclusion": "success" if exit_code == 0 else "failure",
        "log": relative_path(root, log_path),
        "log_sha256": file_digest(log_path),
        "script": relative_path(root, Path(__file__)),
        "script_sha256": file_digest(Path(__file__)),
        "source_revision": revision or source_revision(root),
    }
    with (evidence / RUNS_FILE).open("a", encoding="utf-8", newline="\n") as runs:
        runs.write(json.dumps(record, ensure_ascii=False, allow_nan=False) + "\n")
    return record


def read_runs(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    records = []
    for line_number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        if not line.strip():
            continue
        record = json.loads(line)
        if not isinstance(record, dict) or not isinstance(record.get("label"), str):
            raise ValueError(f"运行记录第 {line_number} 行格式无效")
        records.append(record)
    return records


def build_index(root: Path, evidence: Path, revision: str | None = None, tracked_clean: bool | None = None) -> dict[str, Any]:
    metadata_path = evidence / "baseline.json"
    if not metadata_path.is_file():
        raise FileNotFoundError("缺少 evidence/baseline.json 基线元数据")
    metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
    expected = metadata.get("expected_checks")
    if not isinstance(expected, list) or not expected or any(not isinstance(item, str) or not item for item in expected):
        raise ValueError("baseline.json 必须包含非空 expected_checks 列表")
    if len(set(expected)) != len(expected):
        raise ValueError("expected_checks 不能重复")
    runs = read_runs(evidence / RUNS_FILE)
    latest = {record["label"]: record for record in runs}
    clean = tracked_tree_clean(root) if tracked_clean is None else tracked_clean
    files = []
    for path in sorted(evidence.rglob("*")):
        if path.is_symlink():
            raise ValueError(f"证据目录不能包含符号链接: {path}")
        if not path.is_file() or path.name in {INDEX_FILE, INDEX_DIGEST_FILE}:
            continue
        files.append({
            "path": path.relative_to(evidence).as_posix(),
            "size_bytes": path.stat().st_size,
            "sha256": file_digest(path),
        })
    missing = [label for label in expected if label not in latest]
    failed = [label for label in expected if label in latest and latest[label].get("exit_code") != 0]
    report = {
        "schema_version": 1,
        "report_type": "candidate_evidence_index",
        "generated_at": iso_time(utc_now()),
        "source_revision": revision or source_revision(root),
        "tracked_tree_clean": clean,
        "script": relative_path(root, Path(__file__)),
        "script_sha256": file_digest(Path(__file__)),
        "metadata": metadata.get("candidate", {}),
        "metadata_sha256": file_digest(metadata_path),
        "expected_checks": expected,
        "missing_checks": missing,
        "failed_checks": failed,
        "latest_runs": {label: latest[label] for label in expected if label in latest},
        "complete": clean and not missing and not failed,
        "files": files,
        "limitations": [
            "索引证明证据文件内容、命令和源码提交可核对，不证明对应性能或金融指标达标。",
            "同一标签的历次运行均保留在 runs.jsonl，complete 只按每个预期标签的最后一条记录判断。",
            "不得把密码、初始化凭据、令牌或私有配置写入命令、基线元数据或日志。",
        ],
    }
    output = evidence / INDEX_FILE
    payload = json_bytes(report)
    output.write_bytes(payload)
    (evidence / INDEX_DIGEST_FILE).write_text(hashlib.sha256(payload).hexdigest() + "  index.json\n", encoding="utf-8")
    return report


def main() -> int:
    parser = argparse.ArgumentParser(description="记录候选验收命令、日志和不可变 SHA-256 证据索引")
    subparsers = parser.add_subparsers(dest="action", required=True)
    run_parser = subparsers.add_parser("run")
    run_parser.add_argument("--evidence", default="server/data/candidate-v0.9.0/evidence")
    run_parser.add_argument("--label", required=True)
    run_parser.add_argument("command", nargs=argparse.REMAINDER)
    index_parser = subparsers.add_parser("index")
    index_parser.add_argument("--evidence", default="server/data/candidate-v0.9.0/evidence")
    args = parser.parse_args()
    evidence = evidence_directory(ROOT, args.evidence)
    if args.action == "run":
        command = list(args.command)
        if command and command[0] == "--":
            command = command[1:]
        record = run_command(ROOT, evidence, args.label, command)
        print(json.dumps({key: record[key] for key in ("label", "conclusion", "exit_code", "log", "log_sha256")}, ensure_ascii=False, indent=2))
        return int(record["exit_code"])
    report = build_index(ROOT, evidence)
    print(json.dumps({key: report[key] for key in ("source_revision", "tracked_tree_clean", "missing_checks", "failed_checks", "complete")}, ensure_ascii=False, indent=2))
    return 0 if report["complete"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
