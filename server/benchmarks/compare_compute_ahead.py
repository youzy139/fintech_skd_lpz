"""Check paired resident runs before summarizing compute/commit overlap."""
from __future__ import annotations

from collections import Counter
from datetime import date, timedelta
from hashlib import sha256
import json
from pathlib import Path

import numpy as np


def distribution(values):
    return dict(zip(("p50", "p95", "p99"), np.round(np.percentile(values, [50, 95, 99]), 2).tolist()))


def summarize(root: Path, ahead: bool, restore: bool):
    report = json.loads((root / "report.json").read_text(encoding="utf-8"))
    if not (report["complete"] and report["chain_windows"] and report["visibility"] == "coordinated"
            and report["compute_ahead"] is ahead and report["restore"] is restore):
        raise ValueError("incompatible run")
    jobs = report["jobs"]
    runs = {lane["run"]: lane for lane in report["lanes"]}
    if len(runs) != 2 or [job["phase"] for job in jobs] != (["prefix", "suffix"] if restore else ["continuous"]):
        raise ValueError("missing lane or phase")
    for job in jobs:
        if not job["savepoint"] or set(job["offsets"]) != set(runs) or any(
                target <= 0 or offset != target for target, offset in job["offsets"].values()):
            raise ValueError("incomplete stop")
    events = [json.loads(line) for line in (root / "events.jsonl").read_text(encoding="utf-8").splitlines()]
    digests = {}
    suffix = []
    for run, lane in runs.items():
        rows = [e for e in events if e["run"] == run]
        start = date.fromisoformat(lane["first"])
        expected = [str(start + timedelta(days=i)) for i in range(16)]
        if (lane["days"] != 16 or lane["late"] != 1 or [e["day"] for e in rows] != expected
                or jobs[-1]["offsets"][run][0] != lane["input_target"]):
            raise ValueError("incomplete or unordered days")
        suffix.extend(rows[5:])
        for event in rows:
            check = event["check"]
            if check["source"] != "flink" or check["status"] != "matched":
                raise ValueError("unverified computation")
            if event["input_to_accepted_ms"] < max(event["input_to_committed_ms"], event["input_to_calculated_ms"]):
                raise ValueError("acceptance before confirmation")
            if "result" in event and sha256(json.dumps(event["result"], sort_keys=True, allow_nan=False).encode()).hexdigest() != event["digest"]:
                raise ValueError("invalid result digest")
            if (event["candidate"] == "off") == ahead:
                raise ValueError("inconsistent candidate mode")
            digests[event["day"]] = event["digest"]
    if len(digests) != 32 or len(events) != 32:
        raise ValueError("unexpected event set")
    metrics = {key: distribution([e[key] for e in events]) for key in
               ("input_to_committed_ms", "input_to_calculated_ms", "input_to_accepted_ms", "read_to_accepted_ms")}
    metrics.update(candidate=Counter(e["candidate"] for e in events),
                   calculated_before_read=sum(e["input_to_calculated_ms"] < e["input_to_committed_ms"] for e in events),
                   first_to_stop_ms=jobs[-1]["first_to_stop_ms"], wait_ms=[j["wait_ms"] for j in jobs],
                   ready_ms=[j["ready_ms"] for j in jobs], tail_batch_ms=jobs[-1]["tail_batch_ms"])
    if restore:
        metrics["suffix_accepted_ms"] = distribution([e["input_to_accepted_ms"] for e in suffix])
    return digests, metrics


def compare(baseline, ahead, restored):
    reference, control = summarize(baseline, False, False)
    current, candidate = summarize(ahead, True, False)
    recovered, recovery = summarize(restored, True, True)
    days = sorted(day for day in reference if current.get(day) != reference[day] or recovered.get(day) != reference[day])
    return dict(complete=not days, matched_days=len(reference) - len(days), mismatched_days=days,
                baseline=control, ahead=candidate, restored=recovery)


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("baseline", "ahead", "restored"):
        parser.add_argument(name, type=Path)
    report = compare(**vars(parser.parse_args()))
    print(json.dumps(report, indent=2))
    raise SystemExit(int(not report["complete"]))
