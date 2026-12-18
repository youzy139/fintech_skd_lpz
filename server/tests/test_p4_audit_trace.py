from __future__ import annotations

import json
import os

import pytest

from benchmarks.p4_audit_trace import verify_trace


def evidence(directory, total=305, replayed=0):
    lane = dict(run="1" * 32, contract="a" * 64)
    name = f"{lane['run']}.2.audit.jsonl"
    rows = []
    for i, after in enumerate(range(0, total, 100), 1):
        rows.append(dict(**lane, pid=12, epoch=2, rows=min(total, after + 100),
                         visible=max(replayed, min(total, after + 140)), checked_at=1 + i / 10,
                         digest=f"{i:064x}"))
    worker = dict(pid=12, exitcode=0, rows=total, pages=len(rows), digest=rows[-1]["digest"])
    proof = dict(rows=total, pages=len(rows), replayed=replayed, started_at=1, finished_at=2,
                 digest=worker["digest"], progress_file=name, peak_pending=max(replayed, min(total, 140)))
    phase = dict(epoch=2, incremental=proof, audit_worker=worker, audit_digest=worker["digest"])
    return lane, phase, directory / name, rows


def encode(rows):
    return b"".join(json.dumps(row, sort_keys=True, separators=(",", ":")).encode() + b"\n" for row in rows)


@pytest.mark.parametrize("total,replayed", [(31, 15), (100, 0), (305, 0), (305, 250)])
def test_trace_accepts_complete_pages_and_replayed_prefix(tmp_path, total, replayed):
    lane, phase, path, rows = evidence(tmp_path, total, replayed)
    path.write_bytes(encode(rows))
    assert verify_trace(tmp_path, lane, phase)


@pytest.mark.parametrize("change", [
    dict(run="2" * 32), dict(contract="c" * 64), dict(pid=13), dict(pid=12.0),
    dict(epoch=3), dict(epoch=2.0), dict(rows=199), dict(rows=200.0),
    dict(visible=199), dict(visible=306), dict(visible=240.0),
    dict(checked_at=True), dict(checked_at=1.05), dict(checked_at=2.01),
    dict(checked_at=float("nan")), dict(checked_at=float("inf")),
    dict(digest="0" * 63), dict(digest="g" * 64), dict(digest=f"{1:064x}"), dict(extra=0),
])
def test_trace_rejects_wrong_receipt_identity_progress_or_clock(tmp_path, change):
    lane, phase, path, rows = evidence(tmp_path)
    rows[1].update(change)
    path.write_bytes(encode(rows))
    assert not verify_trace(tmp_path, lane, phase)


@pytest.mark.parametrize("fault", ["wrong_tail", "visibility_reversal", "missing", "duplicate", "torn",
                                   "extra", "blank", "duplicate_key", "invalid_utf8", "oversize"])
def test_trace_rejects_corrupt_archives(tmp_path, fault):
    lane, phase, path, rows = evidence(tmp_path)
    if fault == "wrong_tail":
        rows[-1]["digest"] = "f" * 64
    if fault == "visibility_reversal":
        rows[0]["visible"] = phase["incremental"]["peak_pending"] = 250
    raw = encode(rows)
    raw = {
        "missing": encode(rows[:-1]),
        "duplicate": encode([rows[0], *rows]),
        "torn": raw[:-1],
        "extra": raw + encode(rows[-1:]),
        "blank": raw + b"\n",
        "duplicate_key": raw.replace(b'"pid":12', b'"pid":12,"pid":12', 1),
        "invalid_utf8": b"\xff" + raw,
        "oversize": b" " * 4096 + raw,
    }.get(fault, raw)
    path.write_bytes(raw)
    assert not verify_trace(tmp_path, lane, phase)


@pytest.mark.parametrize("target,change", [
    ("incremental", dict(progress_file="../other.jsonl")), ("incremental", dict(pages=3)),
    ("incremental", dict(replayed=True)), ("incremental", dict(peak_pending=150)),
    ("incremental", dict(digest="e" * 64)), ("audit_worker", dict(digest="d" * 64)),
    ("audit_worker", dict(exitcode=1)), ("audit_worker", dict(rows=306)),
    ("audit_worker", dict(pages=False)), ("audit_worker", dict(pid=True)),
])
def test_trace_matches_both_reports(tmp_path, target, change):
    lane, phase, path, rows = evidence(tmp_path)
    path.write_bytes(encode(rows))
    phase[target].update(change)
    assert not verify_trace(tmp_path, lane, phase)


def test_trace_requires_a_private_sibling_file(tmp_path):
    lane, phase, path, rows = evidence(tmp_path)
    assert not verify_trace(tmp_path, lane, phase)
    path.write_bytes(encode(rows))
    assert not verify_trace(tmp_path, dict(lane, run="../" + lane["run"]), phase)
    assert not verify_trace(tmp_path, lane, dict(phase, audit_digest="b" * 64))
    os.link(path, tmp_path / "other.jsonl")
    assert not verify_trace(tmp_path, lane, phase)
