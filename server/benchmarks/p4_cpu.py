"""Static CPU experiment for the isolated Linux P4 driver. No traffic control."""
from __future__ import annotations

import argparse
from functools import wraps
import json
import os
from pathlib import Path
import re
import threading
from time import perf_counter as clock


DRIVER = frozenset(range(4, 24))
CGROUP = Path("/sys/fs/cgroup")
_POLICY = "MARKETLENS_P4_CPU_SPLIT"


def groups(reserved: int) -> tuple[frozenset[int], frozenset[int]]:
    if type(reserved) is not int or reserved not in (0, 4, 6):
        raise ValueError("expected shared, four or six dedicated audit CPUs")
    if not reserved:
        return DRIVER, DRIVER
    audit = frozenset(range(24 - reserved, 24))
    return DRIVER - audit, audit


def _bind(cpus: frozenset[int]) -> None:
    os.sched_setaffinity(0, cpus)
    if os.sched_getaffinity(0) != cpus:
        raise RuntimeError("CPU placement truncated by host")


def pin_auditor() -> None:
    if _POLICY in os.environ:
        _, audit = groups(int(os.environ[_POLICY]))
        # spawn inherits the pinned reader's affinity, including during imports.
        if any(os.sched_getaffinity(int(t.name)) != audit for t in Path("/proc/self/task").iterdir()):
            raise RuntimeError("audit child did not inherit its reader's mask")


def audit_reader(work):
    """The lane executor may reuse this native thread later for online work."""
    @wraps(work)
    def bound(self, *args, **kwargs):
        if _POLICY not in os.environ:
            if os.environ.get("MARKETLENS_P4_AUDIT_METRICS") != "1":
                return work(self, *args, **kwargs)
            record = self.stage["cpu_reader"] = dict(
                pid=os.getpid(), tid=threading.get_native_id(), start=clock(),
                cpus=sorted(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else None)
            try:
                return work(self, *args, **kwargs)
            finally:
                record["end"] = clock()
        online, audit = groups(int(os.environ[_POLICY]))
        if os.sched_getaffinity(0) != online:
            raise RuntimeError("unexpected reader affinity before bind")
        try:
            _bind(audit)
            record = self.stage["cpu_reader"] = dict(
                pid=os.getpid(), tid=threading.get_native_id(), cpus=sorted(audit), start=clock())
            try:
                return work(self, *args, **kwargs)
            finally:
                record["end"] = clock()
        finally:
            _bind(online)
    return bound


def _sample() -> dict:
    """Per-thread masks, runnable states and cumulative execution/run-queue times."""
    tasks = []
    for process in Path("/proc").glob("[0-9]*"):
        for task in (process / "task").glob("[0-9]*"):
            try:
                tid = int(task.name)
                mask = sorted(os.sched_getaffinity(tid))
                fields = (task / "stat").read_text().rsplit(")", 1)[1].split()
                used, waiting, switches = map(int, (task / "schedstat").read_text().split())
                tasks.append([int(process.name), tid, mask, fields[0], used, waiting, switches])
            except (ProcessLookupError, FileNotFoundError):
                continue  # Thread exited between enumeration and observation.
    stats = (CGROUP / "cpu.stat").read_text().splitlines()
    lines = Path("/proc/stat").read_text().splitlines()
    ticks = {k: list(map(int, rest[:8])) for k, *rest in map(str.split, lines)
             if re.fullmatch("cpu[0-9]+", k)}
    return dict(at=clock(), cpuset=(CGROUP / "cpuset.cpus.effective").read_text().strip(),
                quota=(CGROUP / "cpu.max").read_text().strip(), tasks=tasks, ticks=ticks,
                cpu={k: int(v) for k, v in (line.split() for line in stats)})


def _monitor(log, stop: threading.Event, errors: list) -> None:
    try:
        while not stop.is_set():
            start = clock()
            sample = _sample()
            if sample["cpuset"] != "4-23" or sample["quota"].split()[0] != "max":
                raise RuntimeError("unexpected cgroup restriction")
            print(json.dumps(sample), file=log, flush=True)
            stop.wait(max(0., 1 - (clock() - start)))
    except Exception as error:
        errors.append(error)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--audit-cpus", required=True, type=int, choices=(0, 4, 6))
    options, remaining = parser.parse_known_args()
    label = os.environ.get("P4_CPU_LABEL", "")
    if not re.fullmatch("[a-zA-Z0-9]+", label) or _POLICY in os.environ:
        parser.error("expected a new isolated P4_CPU_LABEL and no prior CPU policy")
    if os.sched_getaffinity(0) != DRIVER or len(list(Path("/proc/self/task").iterdir())) != 1:
        parser.error("start a single-threaded interpreter with compose.p4-cpu.yaml")
    online, _ = groups(options.audit_cpus)
    _bind(online)
    os.environ[_POLICY] = str(options.audit_cpus)
    # Load numerical libraries and start every online child only after binding.
    from . import p4_realtime
    args = p4_realtime.options(remaining)
    if (not args.audit_delta or not args.direct_delivery or args.max_wait_ms or args.limit != 16
            or args.warmup or args.seal_pipeline or args.source_commit != "wake"
            or args.audit_stride not in ((1,) if options.audit_cpus else (1, 3))):
        parser.error("expected static incremental audit, wake, limit 16, no warmup/wait/seal")
    errors = []
    stop = threading.Event()
    with (Path("/results") / f"{label}.cpu.jsonl").open("x", encoding="utf-8") as log:
        observer = threading.Thread(target=_monitor, args=(log, stop, errors))
        observer.start()
        try:
            p4_realtime.main(args)
        finally:
            stop.set()
            observer.join()
    if errors:
        raise RuntimeError("incomplete CPU telemetry") from errors[0]


if __name__ == "__main__":
    main()
