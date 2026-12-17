"""Summarize isolated runs by experiment without discarding incomplete attempts."""
from __future__ import annotations

import argparse
from collections import defaultdict
import json
from pathlib import Path
import re

from .realtime_features import distribution


def summarize(root: Path, *, compare=False):
    groups = defaultdict(list)
    runs, failures, restores = [], [], []
    comparison = set()
    if compare:
        for log in root.glob("compare-*.log"):
            raw = log.read_bytes()
            text = raw.decode("utf-16") if raw.startswith(b"\xff\xfe") else raw.decode("utf-8-sig")
            comparison.add(re.search(r"/results/commit-([a-f0-9]{32})", text)[1])
        if len(comparison) != 8:
            raise ValueError("expected eight independent comparison jobs")
    for path in sorted((root / "runs").glob("commit-*/report.json")):
        report = json.loads(path.read_text(encoding="utf-8"))
        if compare and report["run_id"] not in comparison:
            continue
        if not report["complete"]:
            failures.append({"id": report["run_id"], "error": report.get("error")})
            continue
        samples = report["samples"]
        stages = report.get("phases", [report])
        if (not samples or [row["seq"] for row in samples] != list(range(1, len(samples) + 1))
                or any(not stage["savepoint"] or stage["checkpoints"]["failed"]
                       or stage["input_committed"] != stage["input_target"]
                       or stage["verified"] + 1 != stage["input_target"]
                       or stage["matched"] != len(stage["samples"]) for stage in stages)):
            raise ValueError(f"inconsistent completed run: {path}")
        group = report.get("mode", "initial") + "-" + str(report["limit"])
        info = dict(id=report["run_id"], day=report["day"], group=group, n=len(samples),
                    p95=report["timings"]["durable_ms"]["p95"], rss=report["peak_rss_kib"],
                    preview_p95=report["timings"]["preview_ms"]["p95"], started=report["started"],
                    input_positions=[stage["input_committed"] for stage in stages],
                    result_digest=stages[-1]["result_digest"])
        if report["restore"]:
            restores.append(info)
        else:
            runs.append(info)
            groups[group].extend(samples)
    metrics = {}
    for label, data in groups.items():
        metrics[label] = dict(n=len(data), below_100=sum(r["durable_ms"] < 100 for r in data),
                              before_out=sum(r["durable_ms"] < r["out_ms"] for r in data),
                              stages={key: distribution([row[key] for row in data]) for key in (
                                  "preview_ms", "source_ms", "queue_ms", "checked_ms",
                                  "writer_wait_ms", "storage_ms", "durable_ms", "out_ms")})
    return dict(summary=metrics, failures=failures, restores=restores, runs=sorted(runs, key=lambda x: x["started"]))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--compare", action="store_true")
    args = parser.parse_args()
    report = summarize(args.root, compare=args.compare)
    with args.output.open("x", encoding="utf-8") as output:
        json.dump(report, output, indent=2, allow_nan=False)
    for name, group in sorted(report["summary"].items()):
        print(name, group["n"], group["below_100"], group["before_out"], group["stages"]["durable_ms"])
