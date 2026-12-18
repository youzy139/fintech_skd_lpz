from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from hashlib import sha256
import json
import multiprocessing as mp
import os
from types import SimpleNamespace

import pytest

from benchmarks import p4_lane_process as lanes, p4_realtime as rt
from benchmarks.p4_lane_barrier import make_barriers


RUN = "a" * 32
BASE = "http://gateway:8080"
FLAGS = ["--storage", "stream", "--model", "pipe", "--journal", "worker",
         "--audit", "process", "--isolation", "process"]


def test_default_keeps_shared_mode_and_isolation_is_explicit():
    assert rt.options([]).isolation == "shared"
    assert rt.options(FLAGS).runs == 2
    assert rt.options(FLAGS + ["--restore"]).runs == 1
    assert rt.options(FLAGS + ["--model", "shm", "--runs", "8"]).runs == 8
    for flag, value in [("--model", "thread"), ("--journal", "inline"),
                        ("--storage", "memory"), ("--audit", "thread")]:
        with pytest.raises(SystemExit):
            rt.options(FLAGS + [flag, value])


def _result(tmp_path):
    data = b'{"seq":1}\n{"seq":2}\n'
    name = RUN + ".samples.jsonl"
    (tmp_path / name).write_bytes(data)
    meta = dict(file=name, rows=2, sent=2, visible=2, sha256=sha256(data).hexdigest())
    lane = dict(run=RUN, planned=2, day="2020-04-16", contract="c", phases=[])
    output = dict(complete=True, lanes=[dict(lane, sample_archive=meta, verified=2)],
                  sent=2, visible=2, pid=12, port=8101, cpu_s=2, peak_rss_kib=2048)
    return lane, output


def _write(root, output):
    (root / (RUN + ".lane.json")).write_text(json.dumps(output), encoding="utf8")


def test_parent_reuses_child_archive_and_checks_digest_and_count(tmp_path):
    lane, output = _result(tmp_path)
    _write(tmp_path, output)
    lanes._collect(tmp_path, lane, 1, 12, 0)
    assert lane["lane_worker"] == dict(pid=12, exitcode=0, port=8101, cpu_s=2, peak_rss_kib=2048)
    assert rt.archive_samples(tmp_path, dict(lanes=[lane])) == (2, 2, [])
    assert list(lanes.archived_rows(tmp_path, lane)) == [dict(seq=1), dict(seq=2)]
    lane["planned"] = 3
    with pytest.raises(ValueError, match="incomplete"):
        list(lanes.archived_rows(tmp_path, lane))
    lane["sample_archive"]["sha256"] = "0" * 64
    with pytest.raises(ValueError, match="digest"):
        list(lanes.archived_rows(tmp_path, lane))


@pytest.mark.parametrize("field,bad", [
    ("port", 8100), ("pid", 13), ("sent", 1), ("visible", 1), ("complete", False),
    ("contract", "another"), ("run", "b" * 32), ("verified", 1), ("planned", 3),
    ("file", "../invalid"), ("rows", 3), ("error", "test"),
])
def test_parent_rejects_unbound_proof(tmp_path, field, bad):
    lane, output = _result(tmp_path)
    child = output["lanes"][0]
    target = child["sample_archive"] if field in ("file", "rows") else child if field in child else output
    target[field] = bad
    _write(tmp_path, output)
    with pytest.raises((ValueError, RuntimeError)):
        lanes._collect(tmp_path, lane, 1, 12, 0)


def test_nonzero_exit_preserves_partial_counts_but_never_succeeds(tmp_path):
    lane, output = _result(tmp_path)
    output["complete"] = False
    child = output["lanes"][0]
    child.pop("verified")
    child["sample_archive"]["visible"] = output["visible"] = 1
    _write(tmp_path, output)
    with pytest.raises(RuntimeError):
        lanes._collect(tmp_path, lane, 1, 12, 9)
    assert lane["lane_worker"]["exitcode"] == 9
    assert rt.archive_samples(tmp_path, dict(lanes=[lane])) == (2, 1, [])


def test_owner_has_private_gateway_and_aborts_in_flight_work(monkeypatch, tmp_path):
    barriers = make_barriers(mp.get_context("spawn"), 2)
    closed = []

    @asynccontextmanager
    async def stub_gateway(services, streams, *, port):
        assert (services, streams, port) == ({}, {}, 8101)
        try:
            yield
        finally:
            closed.append(port)

    async def stub_lane(args, root, info, services, streams, *rest):
        assert args.base_url == BASE + "/lane/1" and root == tmp_path
        assert rest[-1] == 1
        barriers[0].abort()
        await asyncio.Future()

    monkeypatch.setattr(lanes, "gateway", stub_gateway)
    monkeypatch.setattr(rt, "run_lane", stub_lane)

    async def exercise():
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(lanes._serve(SimpleNamespace(base_url=BASE), tmp_path,
                                               {}, (), barriers, 1), 3)
    asyncio.run(exercise())
    assert closed == [8101]


def test_join_notices_dead_worker_and_aborts_both_phases():
    ctx = mp.get_context("spawn")
    barriers = make_barriers(ctx, 2)
    child = ctx.Process(target=os._exit, args=(7,))
    child.start()
    try:
        lanes._join([child], barriers[0])
        assert child.exitcode == 7
        assert all(barrier.aborted for barrier in barriers)
    finally:
        child.join(5)
        child.close()
