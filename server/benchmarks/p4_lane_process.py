"""One isolated driver process per run. No live client, writer or loop crosses spawn."""
from __future__ import annotations

import asyncio
from contextlib import suppress
from hashlib import sha256
import json
import multiprocessing as mp
from multiprocessing.connection import wait
import os
from pathlib import Path
from time import monotonic, process_time

from .p4_gateway import gateway, lane_url
from .p4_lane_barrier import make_barriers
from .p4_samples import read_samples
from .preview_model_process import _memory, _pack_bootstrap, _settled, _unpack_bootstrap


async def _watch_abort(barrier, owner):
    while not barrier.aborted:
        await asyncio.sleep(0.05)
    owner.cancel()


async def _serve(args, root, info, plan, barriers, index):
    from .p4_realtime import run_lane

    services, streams = {}, {}
    for barrier in barriers:
        barrier.bind(index)
    args.base_url = lane_url(args.base_url, index)
    if barriers[0].aborted:
        raise asyncio.BrokenBarrierError("aborted before worker startup")
    watch = asyncio.create_task(_watch_abort(barriers[0], asyncio.current_task()))
    try:
        async with gateway(services, streams, port=8100 + index):
            probe = {"diagnostic": plan[3]} if len(plan) == 4 else {}
            await run_lane(args, root, info, services, streams, *plan[:3], barriers, index, **probe)
    finally:
        watch.cancel()
        with suppress(asyncio.CancelledError):
            await watch


def _worker(root, index, bootstrap, barriers):
    from .p4_realtime import archive_samples

    args, info, plan = _unpack_bootstrap(bootstrap)
    result = dict(complete=False, lanes=[info])
    try:
        asyncio.run(_serve(args, root, info, plan, barriers, index))
        result["complete"] = True
    except BaseException as exc:
        barriers[0].abort()
        result["error"] = type(exc).__name__
        raise
    finally:
        # Only the owner reads its temporary SQLite samples. No result queue or
        # huge pickle can block shutdown while the coordinator joins children.
        sent, seen, failures = archive_samples(root, result, batch_limit=args.limit)
        result.update(sent=sent, visible=seen, pid=os.getpid(), port=8100 + index,
                      cpu_s=process_time(), peak_rss_kib=_memory())
        with (root / f"{info['run']}.lane.json").open("x", encoding="utf-8") as f:
            json.dump(result, f, allow_nan=False)
        if failures:
            raise ExceptionGroup("lane archival failed", failures)


def _collect(root: Path, lane: dict, index: int, pid: int, exitcode: int) -> None:
    """Bind a child's diagnostics to the parent's exact predeclared plan."""
    with (root / f"{lane['run']}.lane.json").open(encoding="utf-8") as f:
        result = json.load(f)
    child, = result["lanes"]
    if (result["pid"] != pid or result["port"] != 8100 + index
            or any(child[k] != value for k, value in lane.items() if k != "phases")):
        raise ValueError("lane identity mismatch")
    meta = child["sample_archive"]
    n = lane["planned"]
    if (meta["file"] != lane["run"] + ".samples.jsonl" or meta["rows"] != n
            or not 0 <= meta["visible"] <= meta["sent"] <= n
            or (result["sent"], result["visible"]) != (meta["sent"], meta["visible"])):
        raise ValueError("lane archive count mismatch")
    lane.update(child, lane_worker=dict(pid=pid, port=8100 + index, exitcode=exitcode,
                                        cpu_s=result["cpu_s"], peak_rss_kib=result["peak_rss_kib"]))
    if (exitcode != 0 or result["complete"] is not True or "error" in result
            or child.get("verified") != n or meta["visible"] != n):
        raise RuntimeError("lane failed or did not verify all samples")


def archived_rows(root: Path, lane: dict):
    meta = lane["sample_archive"]
    path = root / meta["file"]
    with path.open("rb") as f:
        if sha256_file(f) != meta["sha256"]:
            raise ValueError("lane sample digest mismatch")
    count = 0
    for count, row in enumerate(read_samples(path), 1):
        yield row
    if count != lane["planned"]:
        raise ValueError("incomplete lane archive")


def sha256_file(f):
    digest = sha256()
    for chunk in iter(lambda: f.read(1 << 20), b""):
        digest.update(chunk)
    return digest.hexdigest()


def _join(children, barrier, grace=90):
    """A crashed peer releases every rendezvous and interrupts active exchanges.

    Give cooperative cancellation time to finish Savepoint, close running
    model/audit children and preserve partial archives. Never credit forced exits.
    """
    remaining = {child.sentinel: child for child in children}
    deadline = None
    while remaining:
        if barrier.aborted and deadline is None:
            deadline = monotonic() + grace
        if deadline is not None and monotonic() >= deadline:
            for child in remaining.values():
                if child.is_alive():
                    child.kill()
            for child in remaining.values():
                child.join(5)
            raise TimeoutError("isolated lane cleanup deadline exceeded")
        for sentinel in wait(remaining, timeout=0.1):
            child = remaining.pop(sentinel)
            child.join()
            if child.exitcode != 0:
                barrier.abort()


async def run_processes(args, root, lanes, plans):
    ctx = mp.get_context("spawn")
    barriers = make_barriers(ctx, len(lanes), deployment=bool(getattr(args, "checkpoint_startup", None)),
                             diagnostic=bool(getattr(args, "diagnostic_probe", None)))
    children, blocks = [], []
    try:
        for index, (lane, plan) in enumerate(zip(lanes, plans, strict=True)):
            # Keep the anonymous allocations alive in the parent until all
            # children leave. Only descriptors cross the spawn startup pipe.
            block = _pack_bootstrap(ctx, args, lane, plan)
            blocks.append(block)
            child = ctx.Process(target=_worker, name=f"lane-{index}",
                                args=(root, index, block, barriers), daemon=False)
            child.start()
            children.append(child)
    except BaseException:
        barriers[0].abort()
        raise
    finally:
        try:
            await _settled(_join, children, barriers[0], interrupt=barriers[0].abort)
        finally:
            failures = []
            for index, child in enumerate(children):
                lane = lanes[index]
                try:
                    _collect(root, lane, index, child.pid, child.exitcode)
                except Exception as exc:
                    if "sample_archive" not in lane:
                        lane["unknown_counts"] = True
                    lane["worker_error"] = type(exc).__name__
                    failures.append(exc)
                finally:
                    if not child.is_alive():
                        child.close()
    if failures:
        raise ExceptionGroup("isolated lanes failed", failures)
    if barriers[0].aborted:
        raise RuntimeError("isolated lanes aborted")
