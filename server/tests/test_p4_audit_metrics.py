from __future__ import annotations

import asyncio
from contextlib import closing
from io import BytesIO
import json
import os
from types import SimpleNamespace
import urllib.request

import pytest

from benchmarks import p4_audit_metrics as metrics
from benchmarks.p4_incremental_audit import IncrementalAudit
from benchmarks.preview_journal import Journal
from benchmarks.preview_result_service import PreviewResultService, final_digest
from test_p4_audit_process import workload


@pytest.mark.parametrize("enabled", [False, True])
def test_audit_timings_use_separate_files_and_preserve_proof(tmp_path, monkeypatch, enabled):
    if enabled:
        monkeypatch.setenv("MARKETLENS_P4_AUDIT_METRICS", "1")
    else:
        monkeypatch.delenv("MARKETLENS_P4_AUDIT_METRICS", raising=False)
    engine, seed, quotes, facts = workload(103)
    run, contract = seed["run_id"], "a" * 64
    for seq, fact in enumerate(facts, 1):
        fact["features"]["sample_count"] = int(fact["features"]["sample_count"])
        fact.update(kafka_partition=0, kafka_offset=seq)

    async def exercise():
        with (closing(Journal(tmp_path / "run.sqlite", run, contract, create=True)) as journal,
              PreviewResultService(journal, run, contract, lease_ttl_ms=15000) as service):
            lease = service.acquire("writer")
            stage = dict(epoch=lease.epoch)
            online = IncrementalAudit(tmp_path, "http://gateway:8080", contract, engine, seed,
                                      quotes, 0, len(facts), stage, audit_cache=True, delta=True)

            def respond(url, timeout):
                after = int(url.split("after=")[1].split("&")[0])
                result = service.read(after=after, limit=100)
                response = BytesIO(json.dumps(vars(result)).encode())
                response.headers = {"X-MarketLens-Entry": "p4-nginx-v1"}
                return response

            monkeypatch.setattr(urllib.request, "build_opener", lambda *_: SimpleNamespace(open=respond))
            async with asyncio.timeout(30), online.running():
                for after, stop in ((0, 100), (100, 103)):
                    service.append_preview(lease.owner, lease.epoch, facts[after:stop])
                    for seq in range(after + 1, stop + 1):
                        online.advance(seq)
                online.mark_seal()
                proof = await online.drain()
                assert proof["rows"] == len(facts)
                assert proof["digest"] == stage["incremental"]["digest"] == final_digest(facts)
                assert proof["exitcode"] == 0
                assert not service.read_final().items
                stage["audit_digest"] = proof["digest"]
            return proof, lease.epoch

    proof, epoch = asyncio.run(exercise())
    assert metrics.pending(run, 0) is None
    if not enabled:
        assert not list(tmp_path.glob("*.audit-*.jsonl"))
        return
    for role, expected in (
            ("reader", {"wait_visible", "http", "sqlite_read", "page_check", "client_decode",
                        "prepare", "receipt_wait", "receipt_write"}),
            ("worker", {"recompute", "digest", "receipt_send"})):
        path = tmp_path / f"{run}.{epoch}.audit-{role}.jsonl"
        rows = [json.loads(line) for line in path.read_bytes().splitlines()]
        assert [(r["count"], r["rows"]) for r in rows] == [(100, 100), (3, 103)]
        for row in rows:
            assert row["run"] == run and row["epoch"] == epoch
            assert row["pid"] == (proof["pid"] if role == "worker" else os.getpid())
            for key in ("wall_ms", "cpu_ms"):
                assert set(row[key]) == expected
                assert min(row[key].values()) >= 0
        for key in ("cpu_s", "thread_s", "at"):
            assert rows[1][key] >= rows[0][key] >= 0


def test_failed_request_releases_measuring_context_and_exclusive_files(tmp_path):
    page = metrics.PageTiming()
    with pytest.raises(ValueError):
        with metrics.request_timing("run", 0, page), metrics.database_timing(page):
            assert metrics.pending("run", 0) is metrics.checking() is page
            assert metrics.pending("run", 100) is None
            with pytest.raises(RuntimeError, match="overlapping"):
                with metrics.request_timing("run", 0, metrics.PageTiming()):
                    pass
            raise ValueError("read aborted")
    assert metrics.pending("run", 0) is metrics.checking() is None
    spec = tmp_path, "run", 1
    with metrics.timings(spec, "reader") as write:
        write(page, 1, 1)
    with pytest.raises(FileExistsError):
        with metrics.timings(spec, "reader"):
            pass
    assert json.loads((tmp_path / "run.1.audit-reader.jsonl").read_text())["rows"] == 1
