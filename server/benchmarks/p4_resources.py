"""Sample only the running containers of one isolated Compose benchmark, including one-offs."""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import re
import subprocess
import time


DATA = Path(__file__).resolve().parents[1] / "data"
PROJECT = re.compile(r"ml-rt4-[a-z0-9-]+")


def utc(value):
    stamp = datetime.fromisoformat(value)
    if stamp.tzinfo is None or stamp.utcoffset().total_seconds():
        raise ValueError("expected ISO timestamp with Z or +00:00")
    return stamp


def mib(value):
    match = re.fullmatch(r"([0-9]+(?:\.[0-9]+)?)\s*([kKMGTPE]?)(i?)B", value.partition("/")[0].strip())
    if not match:
        raise ValueError("invalid Docker memory unit")
    amount, unit, binary = match.groups()
    power = "BKMGTPE".index(unit.upper() or "B")
    size = float(amount) * (1024 if binary else 1000) ** power
    if not math.isfinite(size):
        raise ValueError("invalid Docker memory value")
    return size / 2**20


def sample(project):
    if not PROJECT.fullmatch(project):
        raise ValueError("expected an isolated ml-rt4 project")
    row = dict(project=project, started=datetime.now(timezone.utc).isoformat(), containers=[], errors=[])

    def docker(*args):
        result = subprocess.run(["docker", *args], capture_output=True, text=True, encoding="utf-8",
                                errors="replace", timeout=12, check=False)
        if result.returncode:
            row["errors"].append(dict(command=args[0], code=result.returncode,
                                      stderr=result.stderr, stdout=result.stdout))
        return result.stdout.splitlines()

    try:
        ids = docker("ps", "--filter", "label=com.docker.compose.project=" + project, "--format", "{{.ID}}")
        if not ids:
            row["errors"].append("no running containers")
        elif not all(re.fullmatch(r"[a-f0-9]{12,64}", item) for item in ids):
            row["errors"].append(dict(invalid_ids=ids))
        else:
            missing = set(ids)
            for line in docker("stats", "--no-stream", "--format", "{{json .}}", *ids):
                try:
                    entry = json.loads(line)
                    cpu = entry["CPUPerc"]
                    if entry["ID"] not in missing or not re.fullmatch(r"\d+(?:\.\d+)?%", cpu):
                        raise ValueError("unexpected container or invalid CPU")
                    row["containers"].append(dict(id=entry["ID"], name=entry["Name"],
                                                  cpu_percent=float(cpu[:-1]), memory_mib=mib(entry["MemUsage"])))
                    missing.remove(entry["ID"])
                except (KeyError, ValueError, TypeError) as exc:
                    row["errors"].append(dict(error=str(exc), raw=line))
            if missing:
                row["errors"].append(dict(missing=sorted(missing)))
    except (OSError, subprocess.TimeoutExpired) as exc:
        row["errors"].append(dict(error=str(exc), stdout=str(getattr(exc, "stdout", "")),
                                  stderr=str(getattr(exc, "stderr", ""))))
    row["utc"] = datetime.now(timezone.utc).isoformat()
    return row


def capture(project, output, seconds):
    if not PROJECT.fullmatch(project) or not 1 <= seconds <= 86400:
        raise ValueError("expected an isolated project and 1..86400 seconds")
    path = output.resolve()
    if (not path.is_relative_to(DATA.resolve()) or path.suffix != ".jsonl"
            or DATA.resolve().parent != DATA.parent or output.is_symlink()):
        raise ValueError("expected a new .jsonl under server/data")
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("x", encoding="utf-8", buffering=1) as log:
        deadline = time.monotonic() + seconds
        observed = 0
        while time.monotonic() < deadline:
            start = time.monotonic()
            row = sample(project)
            observed += bool(row["containers"])
            print(json.dumps(row, allow_nan=False), file=log)
            time.sleep(max(0, min(start + 3, deadline) - time.monotonic()))
        if not observed:
            raise RuntimeError("no usable samples, see log")


def summarize(path, start, end):
    if end < start:
        raise ValueError("invalid interval")
    report = dict(start=start.isoformat(), end=end.isoformat(), samples=0, failed_samples=0, containers={})
    with path.open(encoding="utf-8") as log:
        for line in log:
            row = json.loads(line)
            if not start <= utc(row["utc"]) <= end:
                continue
            if report.setdefault("project", row["project"]) != row["project"]:
                raise ValueError("mixed projects")
            report["samples"] += 1
            report["failed_samples"] += bool(row["errors"])
            for item in row["containers"]:
                target = report["containers"].setdefault(item["id"], dict(name=item["name"], samples=0))
                target["samples"] += 1
                for metric in ("cpu_percent", "memory_mib"):
                    target["max_" + metric] = max(target.get("max_" + metric, 0), item[metric])
                    mean = "mean_" + metric
                    target[mean] = target.get(mean, 0) + (item[metric] - target.get(mean, 0)) / target["samples"]
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project")
    parser.add_argument("--output", type=Path)
    parser.add_argument("--seconds", type=int, default=300)
    parser.add_argument("--summary", type=Path)
    parser.add_argument("--start", type=utc)
    parser.add_argument("--end", type=utc)
    args = parser.parse_args()
    if args.summary:
        if args.project or args.output or not args.start or not args.end:
            parser.error("use --summary FILE --start UTC --end UTC")
        report = summarize(args.summary, args.start, args.end)
        print(json.dumps(report, indent=2, allow_nan=False))
        if not report["containers"]:
            raise SystemExit(1)
    elif args.project and args.output and not args.start and not args.end:
        capture(args.project, args.output, args.seconds)
    else:
        parser.error("use --project ml-rt4-... --output NEW_FILE.jsonl --seconds 300")


if __name__ == "__main__":
    main()
