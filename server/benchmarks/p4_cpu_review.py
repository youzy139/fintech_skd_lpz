"""Reconcile Linux task masks with the exact P4 worker and reader identities."""
from __future__ import annotations

from collections import Counter
import json
from pathlib import Path
from statistics import mean

from .p4_cpu import DRIVER, groups


def _roles(report: dict, audit: frozenset[int]):
    processes, readers = {}, []
    for lane in report["lanes"]:
        owner = lane["lane_worker"]["pid"]
        if owner in processes:
            raise ValueError("reused lane process")
        processes[owner] = "online"
        for phase in lane["phases"]:
            reader = phase["cpu_reader"]
            if (reader["pid"] != owner or reader["cpus"] != sorted(audit)
                    or not reader["start"] < reader["end"]):
                raise ValueError("invalid audit reader interval")
            readers.append(reader)
            for key in ("decision_worker", "model_worker", "audit_worker"):
                pid = phase[key]["pid"]
                if pid in processes or phase[key]["exitcode"] != 0:
                    raise ValueError("reused or unsuccessful child")
                processes[pid] = "audit" if key == "audit_worker" else "online"
    return processes, readers


def _busy(first: dict, last: dict, mask: frozenset[int]) -> float:
    # /proc/stat is VM-wide. Exclude idle and iowait, and do not add guest twice.
    total = 0.
    for index in mask:
        key = f"cpu{index}"
        delta = [b - a for a, b in zip(first[key], last[key], strict=True)]
        if len(delta) != 8 or sum(delta) <= 0:
            raise ValueError("missing CPU time")
        total += 1 - sum(delta[3:5]) / sum(delta)
    return total


def analyze(report: dict, telemetry: Path, reserved: int) -> dict:
    """Use the entire scheduled interval. Task wait deltas exclude exited threads."""
    if not report["complete"] or report["config"]["restore"]:
        raise ValueError("expected a complete non-recovery run")
    online, audit = groups(reserved)
    roles, readers = _roles(report, audit)
    epochs = {lane["phases"][0]["send_epoch"] for lane in report["lanes"]}
    if len(epochs) != 1:
        raise ValueError("mismatched send clocks")
    start = epochs.pop()
    end = start + report["config"]["seconds"]
    mask = {"online": sorted(online), "audit": sorted(audit)}
    seen, observed = set(), set()
    samples, previous = [], {}
    last_at = None
    with telemetry.open(encoding="utf-8") as stream:
        for line in stream:
            row = json.loads(line)
            at = row["at"]
            if last_at is not None and not 0 < at - last_at <= 2:
                raise ValueError("nonmonotonic or missing CPU sample")
            last_at = at
            if row["cpuset"] != "4-23" or row["quota"].split()[0] != "max":
                raise ValueError("driver cgroup differs from plan")
            if not start <= at < end:
                continue
            readers_now = {(r["pid"], r["tid"]) for r in readers if r["start"] <= at < r["end"]}
            tasks, usage, wait, runnable = {}, Counter(), Counter(), Counter()
            for pid, tid, cpus, state, used, delay, switches in row["tasks"]:
                pair = pid, tid
                role = "audit" if pair in readers_now else roles.get(pid, "online")
                if cpus != mask[role] or pair in tasks:
                    raise ValueError(f"unexpected {role} mask or duplicate task {pair} at {at}")
                if pair in readers_now:
                    observed.add(pair)
                if pid == tid:
                    seen.add(pid)
                tasks[pair] = (used, delay, role)
                if state == "R":
                    runnable[role] += 1
                if pair in previous and previous[pair][2] == role:
                    cpu, queued, _ = previous[pair]
                    if used < cpu or delay < queued:
                        raise ValueError("decreasing scheduler clocks")
                    usage[role] += used - cpu
                    wait[role] += delay - queued
            previous = tasks
            samples.append(dict(at=at, ticks=row["ticks"], usage=usage, wait=wait, runnable=runnable,
                                cpu=row["cpu"], threads=len(tasks)))
    if (not samples or samples[0]["at"] > start + 2 or samples[-1]["at"] < end - 2
            or not seen.issuperset(roles) or observed != {(r["pid"], r["tid"]) for r in readers}):
        raise ValueError("incomplete task coverage")
    first, last = samples[0], samples[-1]
    elapsed = last["at"] - first["at"]
    physical = ({"online": online, "audit": audit} if reserved else {"shared": DRIVER})
    vm = {name: _busy(first["ticks"], last["ticks"], cpus)
          for name, cpus in dict(platform=frozenset(range(4)), **physical).items()}
    summary = {}
    for name in mask:
        summary[name] = dict(
            cpus=mask[name], task_cores=sum(s["usage"][name] for s in samples) / 1e9 / elapsed,
            wait_ms_per_s=sum(s["wait"][name] for s in samples) / 1e6 / elapsed,
            runnable_mean=mean(s["runnable"][name] for s in samples),
            runnable_max=max(s["runnable"][name] for s in samples))
    delta = {key: last["cpu"][key] - first["cpu"][key] for key in
             ("usage_usec", "throttled_usec", "nr_throttled")}
    return dict(samples=len(samples), task_samples=sum(s["threads"] for s in samples),
                seconds=elapsed, workers=len(roles), readers=len(observed), vm_busy_cores=vm,
                roles=summary, cgroup=delta, samples_begin=first["at"], samples_end=last["at"])
