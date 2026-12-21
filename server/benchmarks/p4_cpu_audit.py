"""Offline 5-second audit diagnostics, supplementary to the complete P4 checks.

Count a page at its original checked_at, including all of its stage costs in
that bin. This is cost per completed page, not CPU utilization in that bin.
"""
from __future__ import annotations

from array import array
from bisect import bisect_right
from collections import Counter, defaultdict
import json
from math import isfinite
from pathlib import Path

import numpy as np

from .p4_audit_trace import verify_trace
from .p4_capacity import _first, _receipts
from .p4_samples import _sample_lines, _unique
from .p4_stream_ladder import _records


_STAGES = {
    "reader": {"wait_visible", "http", "page_check", "sqlite_read", "client_decode",
               "prepare", "receipt_wait", "receipt_write"},
    "worker": {"recompute", "digest", "receipt_send"},
}


def _number(x):
    return type(x) in (int, float) and isfinite(x) and x >= 0


def _sidecar(path, lane, role):
    phase, = lane["phases"]
    reader = phase["cpu_reader"]
    worker = phase["audit_worker"]
    run = lane["run"]
    file = path.parent / f"{run}.{phase['epoch']}.audit-{role}.jsonl"
    if file.is_symlink() or not file.is_file() or file.stat().st_nlink != 1:
        raise ValueError("invalid audit timing file")
    pid = worker["pid"] if role == "worker" else reader["pid"]
    tid = pid if role == "worker" else reader["tid"]
    previous = (reader["start"], 0, 0)
    with file.open("rb") as stream:
        for raw in _sample_lines(stream):
            item = json.loads(raw, object_pairs_hook=_unique)
            clocks = item["at"], item["cpu_s"], item["thread_s"]
            if (item["run"] != run or item["epoch"] != phase["epoch"]
                    or item["pid"] != pid or item["tid"] != tid
                    or any(type(item[key]) is not int for key in ("epoch", "pid", "tid", "count", "rows"))
                    or any(not _number(t) or t < last for t, last in zip(clocks, previous))
                    or item["at"] > reader["end"]
                    or role == "worker" and item["cpu_s"] > worker["cpu_s"]):
                raise ValueError("audit process or clock mismatch")
            for key in ("cpu_ms", "wall_ms"):
                if (item[key].keys() != _STAGES[role]
                        or not all(map(_number, item[key].values()))):
                    raise ValueError("invalid audit page stages")
            previous = clocks
            yield item


def _count_pages(path, lane, ends, bins, stages):
    phase, = lane["phases"]
    if (not verify_trace(path.parent, lane, phase) or phase["incremental"]["replayed"]
            or phase["cpu_reader"]["pid"] != lane["lane_worker"]["pid"]
            or phase["audit_worker"]["rows"] != lane["verified"]
            or phase["audit_worker"]["pid"] == lane["lane_worker"]["pid"]):
        raise ValueError("missing or inconsistent audit proof")
    checked = 0
    times = _sidecar(path, lane, "reader"), _sidecar(path, lane, "worker")
    for receipt, reader, worker in zip(_receipts(path, lane), *times, strict=True):
        now = receipt["checked_at"]
        count = receipt["rows"] - checked
        if (reader["at"] < now or any(row["rows"] != receipt["rows"] or row["count"] != count
                                      for row in (worker, reader))):
            raise ValueError("timing and audit receipt disagree")
        checked += count
        event = bins[bisect_right(ends, now)]
        event["checked"] += count
        event["worker_stage_cpu_ms"] += sum(worker["cpu_ms"].values())
        for row in (worker, reader):
            for stage, elapsed in row["wall_ms"].items():
                stages[stage]["wall_ms"].append(elapsed)
                stages[stage]["cpu_ms"].append(row["cpu_ms"][stage])


def _windows(bins, ages):
    checked = visible = 0
    rows = []
    for i, (event, age) in enumerate(zip(bins[:-1], ages, strict=True), 1):
        checked += event["checked"]
        visible += event["visible"]
        if not 0 <= checked <= visible or (visible == checked) != (age is None):
            raise ValueError("inconsistent audit backlog")
        count = event["checked"]
        rows.append(dict(end_s=i * 5, visible=visible, checked=checked, checked_delta=count,
                         checked_per_s=count / 5, pending_audit=visible - checked,
                         audit_growth=event["visible"] - count, oldest_pending_ms=age,
                         worker_stage_cpu_ms_per_1k=event["worker_stage_cpu_ms"] * 1000 / count
                         if count else None))
    return rows


def _lane(path, lane, ends, stages):
    """First count page prefixes, then locate only the first unchecked rows.

    Never buffer the backlog. A single unchecked row can be oldest for more
    than one window. The exact upper bound belongs to the next window.
    """
    bins = [Counter() for _ in range(len(ends) + 1)]
    # Only page receipts are read here. The per-record file is streamed once.
    _count_pages(path, lane, ends, bins, stages)
    targets = defaultdict(list)
    checked = 0
    for index, event in enumerate(bins[:-1]):
        checked += event["checked"]
        targets[checked + 1].append(index)
    ages = [None] * len(ends)
    last_sent = last_visible = 0
    receipts = _receipts(path, lane)
    receipt = next(receipts, None)
    for row in _records(path, lane, lane["planned"]):
        sent, visible, seq = row["sent"], row["visible"], row["seq"]
        if (not _number(sent) or not _number(visible) or sent < last_sent
                or visible < last_visible or visible < sent):
            raise ValueError("invalid PREVIEW clocks")
        while receipt and receipt["visible"] == seq:
            if receipt["checked_at"] < visible:
                raise ValueError("audit receipt precedes visibility")
            receipt = next(receipts, None)
        bins[bisect_right(ends, visible)]["visible"] += 1
        for index in targets.get(seq, ()):
            if visible < ends[index]:
                ages[index] = (ends[index] - visible) * 1000
        last_sent, last_visible = sent, visible
    if receipt or lane["planned"] != lane["verified"]:
        raise ValueError("unpaired audit pages")
    return bins, ages, last_sent


def _summary(values, count):
    p50, p95, p99 = np.quantile(values, [.5, .95, .99])
    return dict(pages=len(values), mean=sum(values) / len(values), p50=float(p50),
                p95=float(p95), p99=float(p99), per_1k=sum(values) * 1000 / count)


def analyze(path: Path) -> dict:
    """Run on complete non-recovery reports alongside p4_capacity.analyze()."""
    path = Path(path)
    report = json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=_unique)
    if report["complete"] is not True:
        return {"status": "incomplete"}
    config, lanes = report["config"], report["lanes"]
    if config["restore"]:
        return {"status": "excluded_recovery"}
    seconds = config["seconds"]
    if (not config["incremental_audit"] or not lanes or len(lanes) != config["runs"]
            or len({lane["run"] for lane in lanes}) != len(lanes)
            or type(seconds) is not int or not 1 <= seconds <= 300
            or report["verified"] != sum(lane["verified"] for lane in lanes)
            or report["verified"] <= 0):
        raise ValueError("invalid audit experiment")
    first = min(_first(path, lane) for lane in lanes)
    ends = [first + t for t in range(5, seconds + 1, 5)]
    stages = defaultdict(lambda: dict(wall_ms=array("d"), cpu_ms=array("d")))
    bins = [Counter() for _ in range(len(ends) + 1)]
    ages = [None] * len(ends)
    by_run = {}
    last = cpu = 0.
    for lane in lanes:
        phase, = lane["phases"]
        proof = phase["incremental"]
        costs, oldest, sent = _lane(path, lane, ends, stages)
        last = max(last, sent)
        for total, extra in zip(bins, costs, strict=True):
            total.update(extra)
        for i, age in enumerate(oldest):
            if age is not None:
                ages[i] = max(age, ages[i] or 0.)
        worker_cpu = phase["audit_worker"]["cpu_s"]
        cpu += worker_cpu
        by_run[lane["run"]] = dict(windows_5s=_windows(costs, oldest), drain_ms=proof["drain_ms"],
                                   pending_at_seal=lane["verified"] - proof["checked_at_seal"],
                                   worker_cpu_ms_per_1k=worker_cpu * 1e6 / lane["verified"])
    n = report["verified"]
    windows = int((last - first) / 5)
    for lane in by_run.values():
        del lane["windows_5s"][windows:]
    return dict(status="complete", first_sent=first, rows=n, windows_5s=_windows(bins, ages)[:windows],
                lanes=by_run, worker_cpu_ms_per_1k=cpu * 1e6 / n,
                pending_at_seal=sum(lane["pending_at_seal"] for lane in by_run.values()),
                drain_ms=max(lane["drain_ms"] for lane in by_run.values()),
                stages={stage: {k: _summary(v, n) for k, v in values.items()}
                        for stage, values in stages.items()})
