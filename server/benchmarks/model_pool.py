"""Two bounded, spawned authority workers for repeated isolated replay jobs."""
from __future__ import annotations

import asyncio
from copy import deepcopy
import json
import multiprocessing
import os
from pathlib import Path
from time import monotonic

from .authority_worker import checked_engines, contract_for, run_service
from .confirmation_worker import load_runs


class ModelTemplates:
    """Validate once inside the resident worker. Never expose the pristine model."""
    def __init__(self, snapshot, config, plans):
        history, _ = snapshot
        engines = checked_engines(snapshot, config, plans, contract_for(history, config, plans))
        self.templates = {tuple(days): (history[run], engines[run]) for run, days in plans.items()}
        from .incremental_engine import make_incremental
        self.incremental = {days: make_incremental(engine) for days, (_, engine) in self.templates.items()}
        self.config = config

    def checkout(self, plans, contract, incremental):
        if any(tuple(days) not in self.templates for days in plans.values()):
            raise ValueError("model pool calendar mismatch")
        history = {r: self.templates[tuple(d)][0] for r, d in plans.items()}
        if contract != contract_for(history, self.config, plans):
            raise ValueError("model pool contract mismatch")
        engines = {}
        for run, days in plans.items():
            prototype = self.incremental[tuple(days)] if incremental else self.templates[tuple(days)][1]
            engines[run] = deepcopy(prototype)
        return engines


def _resident(pipe, snapshot, plans):
    with pipe:
        config = json.loads(Path("/app/server/config.example.json").read_text(encoding="utf-8"))
        templates = ModelTemplates(snapshot, config, plans)

        def emit(record):
            pipe.send_bytes(json.dumps(record, allow_nan=False).encode())

        emit({"online": os.getpid()})
        while True:
            request = json.loads(pipe.recv_bytes())
            if request is None:
                return
            root = Path(request["directory"])
            started = monotonic()
            current = load_runs(root, allow_journal=True)
            contract = (root / "contract.txt").read_text(encoding="ascii")
            engines = templates.checkout(current, contract, request["incremental"])
            emit(dict(checkout_ms=(monotonic() - started) * 1000, worker=os.getpid()))
            asyncio.run(run_service(root, request["crash"], None, emit, private=(contract, engines),
                                    compact=request["compact"], merge_only=request["merge_only"],
                                    partitioned=request["partitioned"], single_writer=request["single_writer"],
                                    sharded=request["sharded"], owned=request["owned"]))
            del engines
            emit(dict(finished=True))


class ModelPool:
    """Bounded failover pool; a child handles both isolated lanes for one job at a time."""
    def __init__(self, snapshot, plans):
        self.snapshot, self.plans = snapshot, plans
        self.workers = []
        self.idle = asyncio.Queue(maxsize=2)
        self.stats = {"workers": [], "assignments": 0}

    async def __aenter__(self):
        started = monotonic()
        ctx = multiprocessing.get_context("spawn")
        try:
            for _ in range(2):
                parent, child = ctx.Pipe()
                proc = ctx.Process(target=_resident, args=(child, self.snapshot, self.plans))
                with child:
                    proc.start()
                self.workers.append((proc, parent))
            for proc, pipe in self.workers:
                if not await asyncio.to_thread(pipe.poll, 45):
                    raise TimeoutError("pool did not initialize")
                online = json.loads(pipe.recv_bytes())
                if online["online"] != proc.pid:
                    raise RuntimeError("invalid pool handshake")
                self.stats["workers"].append(proc.pid)
                self.idle.put_nowait((proc, pipe))
            self.stats["setup_ms"] = (monotonic() - started) * 1000
            return self
        except BaseException:
            await self.close()
            raise

    async def submit(self, root, crash, incremental, callback, *, compact=False, merge_only=False,
                     partitioned=False, single_writer=False, sharded=False, owned=False):
        async with asyncio.timeout(15):
            proc, pipe = await self.idle.get()
        self.stats["assignments"] += 1
        request = dict(directory=str(root), crash=crash, incremental=incremental,
                       compact=compact, merge_only=merge_only, partitioned=partitioned, single_writer=single_writer,
                       sharded=sharded, owned=owned)
        try:
            pipe.send_bytes(json.dumps(request).encode())
            while True:
                event = json.loads(await asyncio.to_thread(pipe.recv_bytes))
                if event.get("finished"):
                    self.idle.put_nowait((proc, pipe))
                    return 0
                callback(event)
        except (EOFError, ConnectionError):
            await asyncio.to_thread(proc.join, 5)
            if proc.exitcode in (0, None):
                raise RuntimeError("worker exited without completing its job")
            return proc.exitcode

    async def close(self):
        for proc, pipe in self.workers:
            if proc.is_alive():
                try:
                    pipe.send_bytes(b"null")
                except (OSError, EOFError):
                    pass
            await asyncio.to_thread(proc.join, 3)
            if proc.is_alive():
                proc.terminate()
                await asyncio.to_thread(proc.join, 3)
                if proc.is_alive():
                    proc.kill()
                    await asyncio.to_thread(proc.join)
            pipe.close()
            proc.close()
        self.workers.clear()

    async def __aexit__(self, *exc):
        await self.close()
