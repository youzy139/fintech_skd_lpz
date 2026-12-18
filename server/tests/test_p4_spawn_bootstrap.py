from __future__ import annotations

import asyncio
from datetime import date
import multiprocessing as mp
import os
from pathlib import Path
import subprocess
import sys
from types import SimpleNamespace

import pytest

from benchmarks.p4_audit_process import ScalarAudit
from benchmarks.preview_model_process import _pack_bootstrap, _unpack_bootstrap, resident


def test_bootstrap_is_detached_and_checked_before_deserialization():
    data = bytearray(2**20)
    block, digest = _pack_bootstrap(mp.get_context("spawn"), data, {"cursor": 4})
    assert len(data) < len(block) < len(data) + 128
    copy, state = _unpack_bootstrap((block, digest))
    memoryview(block).cast("B")[:] = bytes(len(block))
    assert state == {"cursor": 4} and copy == data
    with pytest.raises(ValueError, match="damaged"):
        _unpack_bootstrap((block, digest))


async def _probe():
    # A normal Linux launch pipe cannot buffer this if the child exits in
    # prepare() before the second unpickle. Both worker types must be reaped.
    run = "a" * 32
    engine = SimpleNamespace(day=date(2020, 4, 16), history=bytes(3 * 1024 * 1024))
    seed = dict(run_id=run, day=engine.day.isoformat())
    stage = {}
    with pytest.raises((EOFError, OSError)):
        async with resident("pipe", engine, {}, run, 1, stage):
            raise AssertionError("model accepted a failed launch")
    assert stage["model_worker"]["bootstrap_bytes"] > len(engine.history)
    assert stage["model_worker"]["exitcode"] == 73 and not mp.active_children()
    worker = ScalarAudit(engine, seed, 1)
    with pytest.raises((EOFError, OSError)):
        with worker:
            raise AssertionError("audit accepted a failed launch")
    assert worker.bootstrap_bytes > len(engine.history) and not mp.active_children()
    print("both workers reaped")


def test_child_exits_before_reading_spawn_arguments_without_hanging_parent():
    # Isolate the deliberately failed launches so a blocked start cannot
    # wedge pytest, even if the startup protocol regresses.
    root = Path(__file__).resolve().parents[2]
    env = {k: v for k, v in os.environ.items()
           if not k.startswith("COV_CORE_") and k != "COVERAGE_PROCESS_START"}
    env["PYTHONPATH"] = os.pathsep.join((str(root), str(root / "server"), env.get("PYTHONPATH", "")))
    result = subprocess.run([sys.executable, str(Path(__file__).resolve()), "--launch-probe"],
                            cwd=root, env=env, capture_output=True, text=True, timeout=35)
    assert result.returncode == 0, result.stderr
    assert "both workers reaped" in result.stdout


if __name__ == "__mp_main__" and "--launch-probe" in sys.argv:
    os._exit(73)
if __name__ == "__main__" and "--launch-probe" in sys.argv:
    asyncio.run(_probe())
