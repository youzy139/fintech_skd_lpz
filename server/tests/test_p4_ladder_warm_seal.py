"""Admission and incremental seal claims require evidence from each process epoch."""
from __future__ import annotations

from copy import deepcopy
from hashlib import sha256
import json

import pytest

from benchmarks.p4_ladder import step, summarize
from benchmarks.p4_samples import read_samples
from test_p4_commit_metrics import business
from test_p4_ladder_audit import _isolated, _trace


def _seal(root, lane, phase, counts, offsets, *, prefix=False):
    worker = phase["decision_worker"]
    worker["seal_mode"] = "unsealed" if prefix else "incremental"
    worker["write_profile"] = {
        k: dict(n=worker["groups"], mean=2., p50=1., p95=3., p99=4., max=5.)
        for k in ("sqlite_begin_ms", "journal_outbox_full_ms", "outbox_ms", "full_commit_ms")
    }
    audit = phase["incremental"]
    _trace(root, lane, phase, worker["epoch"])
    digest = sha256((root / audit["progress_file"]).read_bytes()).hexdigest()
    phase["seal_pipeline"] = dict(rows=audit["rows"], pages=audit["pages"], digest=audit["digest"],
                                  manifest_sha256=digest, partition_counts=counts, partition_offsets=offsets,
                                  preview_http_ms=40., committed_http_ms=60., receipt_check_ms=80.)


def _report(root, *, warm=True, seal=True):
    report, path = business(root, vector=True)
    report["config"].update(incremental_audit=True, source_pipeline=True, source_batch=8, limit=16, merge_rows=32,
                            fetch="drain", prime=True, warmup=warm, seal_pipeline=seal)
    for lane, sample in zip(report["lanes"], _isolated()["lanes"], strict=True):
        phase, = lane["phases"]
        reference, = sample["phases"]
        for k in ("incremental", "audit_worker", "restored_rows", "phase_start", "send_epoch", "http_audit_ms"):
            phase[k] = reference[k]
        seeds = {str(i): 1 for i in range(7)}
        phase.update(source_groups=484, source_peak=1, source_pipeline=True, split_fetch=True,
                     segmented_audit_ms=68000, seed_prime_offsets=seeds, seed_prime_at=49999.6, seed_prime_ms=10.)
        phase["model_worker"].update(batch_limit=16, startup_ms=300.)
        if warm:
            phase.update(seed_ready_offsets=seeds.copy(), seed_ready_ms=100., seed_ready_at=49999.8, seed_ready_polls=3)
            phase["model_worker"].update(warmup_enabled=True, warmup_batches=[8, 16], warmup_ms=25.,
                                         warmup_cpu_s=.02, warmup_gc_collections=[1, 0, 0], warmup_fit_reused=False)
        if seal:
            _seal(root, lane, phase, [484] + [0] * 6, [484] + [0] * 6)
        else:
            _trace(root, lane, phase, 1)
        archive = lane["sample_archive"]
        sample_path = root / archive["file"]
        raw = bytearray()
        for row in read_samples(sample_path):
            row.update(source_take_ms=0., source_verify_ms=0., source_fetch_ms=0., source_put_ms=0.)
            raw.extend(json.dumps(row).encode() + b"\n")
        sample_path.write_bytes(raw)
        archive["sha256"] = sha256(raw).hexdigest()
    path.write_text(json.dumps(report))
    return report, path


def test_compare_one_dimension_only_and_do_not_credit_a_rescan(tmp_path):
    _, base = _report(tmp_path / "base", seal=False, warm=False)
    _, warm = _report(tmp_path / "warm", seal=False)
    report, sealed = _report(tmp_path / "sealed")
    result = summarize([base, warm, sealed])
    assert [s["status"] for s in result["steps"]] == ["following"] * 3
    assert result["warmup_compared_groups"] == result["seal_pipeline_compared_groups"] == 2
    assert not result["conflicts"]
    report["lanes"][0]["phases"][0]["decision_worker"]["seal_mode"] = "rescan"
    sealed.write_text(json.dumps(report))
    result = summarize([warm, sealed])
    assert result["seal_pipeline_compared_groups"] == 1
    assert result["steps"][1]["runs"][0]["seal_pipeline_comparison"] == "excluded_rescan"


def test_gate_checks_history_only_warmup_and_exact_seal_receipts(tmp_path):
    report, path = _report(tmp_path / "probe")
    phase, = report["lanes"][0]["phases"]
    for target, changes in (
        (phase, dict(seed_ready_ms=900., seed_ready_at=50001., seed_ready_polls=0, seed_ready_offsets={"0": 1})),
        (phase["model_worker"], dict(warmup_enabled=False, warmup_ms=500., warmup_cpu_s=-1.,
                                     warmup_batches=[8], warmup_fit_reused=1, warmup_gc_collections=[0, False, 0])),
        (phase["seal_pipeline"], dict(rows=483, pages=4, manifest_sha256="a" * 64, digest="b" * 64,
                                      partition_counts=[483, 1] + [0] * 5, partition_offsets=[484, 1] + [0] * 5,
                                      receipt_check_ms=81., committed_http_ms=0.)),
        (phase["decision_worker"], dict(seal_mode="unsealed")),
        (phase["decision_worker"]["write_profile"]["full_commit_ms"], dict(p99=6., n=241, mean=-1.)),
        (report["config"], dict(warmup=False, seal_pipeline=False)),
    ):
        for key, value in changes.items():
            prior, target[key] = target[key], value
            assert step(report, path)["status"] == "incomplete", key
            target[key] = prior
    for change in (dict(warmup=1), dict(seal_pipeline=1), dict(prime=False), dict(limit=8), dict(max_wait_ms=1),
                   dict(incremental_audit=False), dict(business_commit=False)):
        with pytest.raises(ValueError):
            step(dict(report, config=dict(report["config"], **change)), path)
    assert step(report, path)["status"] == "following"


@pytest.mark.parametrize("idle", [False, True])
def test_restore_uses_fresh_worker_and_counts_only_business_offsets(tmp_path, idle):
    report, path = _report(tmp_path / "probe", seal=False)
    report["config"].update(restore=True, runs=1, prime=False, seal_pipeline=True)
    report["lanes"].pop()
    lane, = report["lanes"]
    lane.update(planned=4, verified=4)
    prefix, = lane["phases"]
    resumed = deepcopy(prefix)
    lane["phases"].append(resumed)
    for key in list(resumed):
        if key.startswith("seed_"):
            del resumed[key]
    for key in list(resumed["model_worker"]):
        if key.startswith("warmup_"):
            del resumed["model_worker"][key]
    del prefix["seal_start"], prefix["partition_quotes"]
    prefix.update(audit_digest="e" * 64, phase_start=49998.5)
    prefix["incremental"].update(checked_at_seal=2, replayed=0, finished_at=50001.)
    resumed.update(epoch=2, restored_rows=2, phase_start=50003., send_epoch=50004.)
    resumed["incremental"].update(checked_at_seal=4, replayed=2, started_at=50002., finished_at=50065.)
    a, b = ([1, 0, 0, 0, 0, 0, 1], [3, 0, 0, 0, 0, 0, 1]) if idle else ([2] + [0] * 6, [4] + [0] * 6)
    last = b if idle else [5] + [0] * 6
    physical = [3, 0, 0, 0, 0, 0, 2] if idle else last
    for i, phase in enumerate(lane["phases"]):
        n = 2 + 2 * i
        phase.update(source_groups=2, commits=1)
        phase["decision_worker"].update(pid=304 + i, epoch=i + 1, rows=n, restored_rows=2 * i,
                                        positions=physical if i else a, groups=1)
        phase["model_worker"].update(pid=10 + i, batches=1)
        phase["audit_worker"].update(pid=101 + i, rows=n, pages=1, digest=phase["audit_digest"])
        phase["incremental"].update(rows=n, pages=1, digest=phase["audit_digest"], peak_pending=n)
    # The original fixture wrote a different trace. Use fresh epoch numbers.
    for i, phase in enumerate(lane["phases"]):
        phase["decision_worker"]["epoch"] = i + 2
        _seal(path.parent, lane, phase, b if i else a, last if i else a, prefix=not i)
    archive = lane["sample_archive"]
    sample_path = path.parent / archive["file"]
    rows = list(read_samples(sample_path))[:4]
    positions = [(6, 1), (0, 1), (0, 2), (0, 3)] if idle else [(0, 1), (0, 2), (0, 4), (0, 5)]
    for row, (part, offset) in zip(rows, positions, strict=True):
        row.update(partition=part, offset=offset)
    raw = b"".join(json.dumps(row).encode() + b"\n" for row in rows)
    sample_path.write_bytes(raw)
    archive.update(rows=4, sent=4, visible=4, sha256=sha256(raw).hexdigest())
    assert step(report, path)["complete"]
    resumed["seal_pipeline"]["partition_offsets"] = [4] + [0] * 6
    assert not step(report, path)["complete"]
    resumed["seal_pipeline"]["partition_offsets"] = last
    resumed["model_worker"]["warmup_enabled"] = True
    assert not step(report, path)["complete"]
