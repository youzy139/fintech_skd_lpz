from __future__ import annotations

import asyncio
from contextlib import closing
from copy import deepcopy
from hashlib import sha256
import json
from threading import Event
from types import SimpleNamespace

import pytest

from benchmarks import p4_incremental_audit as live, p4_realtime as rt
from benchmarks.p4_spool import Spool
from benchmarks.preview_journal import Journal
from benchmarks.preview_result_service import PreviewResultService, final_digest
from benchmarks.preview_stream import _encode
from test_p4_audit_process import workload


def test_incremental_requires_isolated_scalar_and_stream():
    assert not rt.options([]).incremental_audit
    with pytest.raises(SystemExit):
        rt.options(["--audit-stride", "3"])
    options = ["--audit", "process", "--storage", "stream", "--model", "pipe", "--journal", "worker"]
    with pytest.raises(SystemExit):
        rt.options(options + ["--incremental-audit"])
    assert rt.options(options + ["--isolation", "process", "--incremental-audit", "--restore"]).incremental_audit


def test_stride_staggers_pages_and_releases_entire_tail_at_end():
    assert [live.release_at(0, 500, 3, i, 8) for i in range(8)] == list(range(100, 300, 25))
    for end in (0, 1, 100, 103, 1210):
        for stride in range(1, 5):
            for lane in range(8):
                for after in range(0, end, 100):
                    threshold = live.release_at(after, end, stride, lane, 8)
                    assert min(end, after + 100) <= threshold <= end
                    if stride == 1:
                        assert threshold == min(end, after + 100)


def test_online_and_post_barrier_audit_agree_and_recheck_every_source(tmp_path, monkeypatch):
    engine, seed, quotes, facts = workload(103)
    run, contract = seed["run_id"], "b" * 64
    for seq, fact in enumerate(facts, 1):
        fact["features"]["sample_count"] = int(fact["features"]["sample_count"])
        fact.update(kafka_partition=0, kafka_offset=seq)

    async def exercise():
        with (closing(Journal(tmp_path / "run.sqlite", run, contract, create=True)) as journal,
              PreviewResultService(journal, run, contract, lease_ttl_ms=15000) as service, Spool([0]) as spool):
            lease = service.acquire("writer")
            stage = dict(epoch=lease.epoch)
            online = live.IncrementalAudit(tmp_path, "test", contract, engine, seed, quotes, 0, 103, stage, stride=3)
            http = []

            def read(base, run_id, kind, cursor):
                assert run_id == run and kind == "PREVIEW"
                http.append(cursor)
                result = service.read(after=cursor, limit=100)
                return vars(result)

            monkeypatch.setattr(live, "page", read)
            monkeypatch.setattr(rt, "page", read)
            async with asyncio.timeout(30), online.running():
                for first, stop in [(0, 100), (100, 103)]:
                    assert service.append_preview(lease.owner, lease.epoch, facts[first:stop]) == stop - first
                    for i in range(first, stop):
                        spool.positions[i + 1] = 0, i + 1
                        spool.visible.append(sha256(_encode(facts[i])).digest())
                        online.advance(i + 1)
                    if stop == 100:
                        while online.checked < 100:
                            await asyncio.sleep(.005)
                        assert http == [0] and not service.read_final().items
                online.mark_seal()
                proof = await online.drain()
                assert http == [0, 100]
                assert not service.read_final().items and "audit_digest" not in stage
                args = ("test", service, spool, engine, seed, quotes, 103)
                actual = rt.audit_stream(*args, stage, Event(), "process", proof)
                assert http == [0, 100, 0, 100]
                assert actual == rt.audit_stream(*args, {})
                assert actual[0] == final_digest(facts) == stage["audit_worker"]["digest"]
                assert not service.read_final().items
                live.check_resume(stage, facts, lease.epoch + 1, 103)
                with pytest.raises(ValueError, match="lease"):
                    live.check_resume(stage, facts, lease.epoch, 103)
                with pytest.raises(ValueError, match="mismatch"):
                    live.check_resume(stage, facts[:-1] + [dict(facts[-1], kafka_offset=999)], lease.epoch + 1, 103)
                stale = dict(proof, digest="a" * 64)
                bad = dict(incremental=deepcopy(stage["incremental"]))
                with pytest.raises(ValueError, match="unconfirmed"):
                    rt.audit_stream(*args, bad, Event(), "process", stale)
                assert "audit_digest" not in bad
            log = [json.loads(x) for x in online.path.read_bytes().splitlines()]
            assert [r["rows"] for r in log] == [100, 103]
            assert [r["digest"] for r in log] == [final_digest(facts[:100]), final_digest(facts)]
            assert all(r["pid"] == proof["pid"] and r["visible"] >= r["rows"] for r in log)

    asyncio.run(exercise())


@pytest.mark.parametrize("fault", ["cursor", "short", "premature_done", "wrong_contract", "source"])
def test_bad_online_page_aborts_and_cannot_return_final_proof(tmp_path, monkeypatch, fault):
    engine, seed, quotes, facts = workload(4)
    stage = dict(epoch=1)
    online = live.IncrementalAudit(tmp_path, "test", "contract", engine, seed, quotes, 0, 4, stage)
    rows = [dict(kind="PREVIEW", run_id=seed["run_id"], contract="contract", seq=i, source_seq=i, payload=f)
            for i, f in enumerate(facts, 1)]
    response = dict(items=rows, next_cursor=4, done=True)
    if fault == "cursor":
        response["next_cursor"] = 2
    elif fault == "short":
        rows.pop()
    elif fault == "premature_done":
        response["done"] = False
    elif fault == "wrong_contract":
        rows[0]["contract"] = "changed"
    else:
        rows[-1]["payload"]["source_digest"] = "1" * 64
    monkeypatch.setattr(live, "page", lambda *a: response)

    async def exercise():
        async with asyncio.timeout(30):
            with pytest.raises(ExceptionGroup) as failed:
                async with online.running():
                    for i in range(4):
                        online.advance(i + 1)
                    online.mark_seal()
                    await online.drain()
            assert failed.value.subgroup(ValueError)
            assert "audit_digest" not in stage and not online.checked

    asyncio.run(exercise())


def test_worker_death_is_detected_even_without_input(tmp_path):
    online = live.IncrementalAudit(tmp_path, "unused", "contract", None, {"run_id": "f" * 32},
                                   [None] * 4, 0, 4, dict(epoch=1))
    with pytest.raises(EOFError):
        online._next_page(0, 4, SimpleNamespace(exitcode=1))


def test_abort_unblocks_audit_waiting_for_first_complete_page(tmp_path):
    engine, seed, quotes, _ = workload(4)
    online = live.IncrementalAudit(tmp_path, "unused", "contract", engine, seed, quotes, 0, 4, dict(epoch=1))

    async def exercise():
        async with asyncio.timeout(30):
            with pytest.raises(ExceptionGroup) as failed:
                async with online.running():
                    online.advance(1)
                    with pytest.raises(ValueError):
                        online.advance(3)
                    with pytest.raises(ValueError):
                        online.mark_seal()
                    raise OSError("input failure")
            assert failed.value.subgroup(OSError)
            assert online.task.done() and online.cancelled.is_set() and online.checked == 0

    asyncio.run(exercise())


@pytest.mark.parametrize("change", ["missing", "unexpected", "thread"])
def test_partial_incremental_proof_cannot_fall_back_to_final_only(change):
    stage = {} if change == "unexpected" else dict(incremental={})
    with pytest.raises(ValueError, match="incremental"):
        rt.audit_stream("base", None, None, None, None, [], 0, stage, None,
                        "thread" if change == "thread" else "process", None if change == "missing" else {})
