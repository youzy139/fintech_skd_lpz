from hashlib import sha256
import json
from math import ceil
import os

import pytest

from benchmarks.p4_ladder import step, summarize
from benchmarks.p4_samples import read_samples
from benchmarks.p4_stream_ladder import _records, _STAGES
from test_p4_ladder import make_report


def archive(root, report, *, modify=None, **config):
    root.mkdir()
    settings = report["config"]
    settings.update(storage="stream", **config)
    for j, lane in enumerate(report["lanes"]):
        rows = lane.pop("samples")
        stage = lane["phases"][0]
        offset = 250 * j / len(report["lanes"]) if settings.get("stagger") else 0
        merged = bool(config.get("merge_rows", 0))
        stage.update(segmented_audit_ms=stage.pop("scalar_audit_ms"), offset_ms=offset,
                     ingress_groups=ceil(2 / config.get("kafka_batch", 1)) * len(rows) // 2,
                     commits=len(rows) // 2, merged_commits=len(rows) // 2 if merged else 0, largest_commit=2)
        for row in rows:
            for key in _STAGES:
                row.setdefault(key, 0)
            for key in ("sent", "durable", "visible"):
                row[key] += offset / 1000
            row.update(partition=0, offset=row["seq"], batch=1 if merged else 2, commit_rows=2,
                       durable_ms=5, websocket_ms=row["input_to_visible_ms"] - 5,
                       planned_to_visible_ms=row["schedule_lag_ms"] + row["input_to_visible_ms"])
        if modify and j == 0:
            modify(rows)
        data = b"".join((json.dumps(row) + "\n").encode() for row in rows)
        filename = lane["run"] + ".samples.jsonl"
        (root / filename).write_bytes(data)
        lane["sample_archive"] = dict(file=filename, sha256=sha256(data).hexdigest(),
                                      rows=len(rows), sent=len(rows), visible=len(rows))
    path = root / "report.json"
    path.write_text(json.dumps(report), encoding="utf-8")
    return path


@pytest.mark.parametrize("runs", [2, 4, 8])
def test_stream_reproduces_legacy_metrics_and_compares_storage(tmp_path, runs):
    legacy = make_report(runs=runs, model="shm")
    baseline = tmp_path / "legacy.json"
    baseline.write_text(json.dumps(legacy), encoding="utf-8")
    new = archive(tmp_path / "new", make_report(runs=runs, model="shm"))
    result = summarize([baseline, new])
    assert result["storage_compared_groups"] == 2 and not result["conflicts"]
    original, streamed = result["steps"]
    assert streamed["status"] == "following" and streamed["runs"][0]["storage_comparison"] == "matched"
    for key in original.keys() - {"config", "path"}:
        assert streamed[key] == original[key]


def test_overload_and_stagger_use_common_window(tmp_path):
    overloaded = archive(tmp_path / "a", make_report(lag=lambda i: (i // 2) * 10))
    staggered = archive(tmp_path / "b", make_report(), stagger=True)
    slow, split = summarize([overloaded, staggered])["steps"]
    assert slow["status"] == "overloaded" and slow["latency_ok"] and slow["planned_to_visible_p95_ms"] > 100
    assert split["status"] == "following" and split["overlap_s"] == 60.125 and split["backlog_max"] == 2


@pytest.mark.parametrize(("raw", "valid"), [
    pytest.param(b'{"seq":1}'.ljust(65535) + b"\n", True, id="at-limit"),
    pytest.param(b'{"seq":1}'.ljust(65536) + b"\n", False, id="over-limit"),
    (b'{"seq":1}', False),
    (b'{"seq":1,"seq":1}\n', False),
    (b'{"seq":true}\n', False),
    (b'{"seq":1,"name":"\xff"}\n', False),
])
def test_coordinator_and_ladder_share_one_bounded_sample_format(tmp_path, raw, valid):
    run = "a" * 32
    path = tmp_path / (run + ".samples.jsonl")
    path.write_bytes(raw)
    lane = dict(run=run, sample_archive=dict(file=path.name, rows=1, sent=1, visible=1,
                                            sha256=sha256(raw).hexdigest()))
    for source in (read_samples(path), _records(tmp_path / "report.json", lane, 1)):
        if valid:
            assert list(source) == [dict(seq=1)]
        else:
            with pytest.raises(ValueError):
                list(source)


def test_short_archive_fails_even_if_rehashed(tmp_path):
    report = make_report()
    path = archive(tmp_path / "a", report)
    meta = report["lanes"][0]["sample_archive"]
    source = path.parent / meta["file"]
    raw = source.read_bytes().rsplit(b"\n", 2)[0] + b"\n"
    source.write_bytes(raw)
    meta["sha256"] = sha256(raw).hexdigest()
    result = step(report, path)
    assert result["status"] == "incomplete"
    assert "sample_archive" in result["runs"][0]["invalid"]
    assert result["runs"][0]["sent"] == 0


@pytest.mark.parametrize("change", [dict(seq=1), dict(offset=10), dict(partition=2), dict(durable=0),
                                    dict(input_to_visible_ms=1), dict(websocket_ms=1), dict(schedule_lag_ms=55),
                                    dict(transaction_ms=float("nan")), dict(commit_rows=1)])
def test_rehashed_tampering_cannot_pass(tmp_path, change):
    path = archive(tmp_path / "a", make_report(), modify=lambda rows: rows[2].update(change))
    result, = summarize([path])["steps"]
    assert result["status"] == "incomplete" and not result["latency_ok"]
    assert "sample_archive" in result["runs"][0]["invalid"]


@pytest.mark.parametrize("field", ["digest", "extra", "count", "path", "hardlink", "terminal"])
def test_sibling_file_digest_and_receipts_are_required(tmp_path, field):
    report = make_report()
    path = archive(tmp_path / "a", report)
    lane = report["lanes"][0]
    manifest = lane["sample_archive"]
    raw = path.parent / manifest["file"]
    if field == "digest":
        manifest["sha256"] = "0" * 64
    elif field == "extra":
        with raw.open("ab") as stream:
            stream.write(b"{}\n")
    elif field == "count":
        manifest["sent"] -= 1
    elif field == "path":
        manifest["file"] = "../a/" + manifest["file"]
    elif field == "hardlink":
        os.link(raw, tmp_path / "alias")
    else:
        del lane["phases"][0]["segmented_audit_ms"]
    assert step(report, path)["status"] == "incomplete"


@pytest.mark.parametrize(("dimension", "change"), [
    ("merge", dict(merge_rows=16, merge_ms=2)),
    ("stagger", dict(stagger=True)),
    ("kafka_batch", dict(kafka_batch=2)),
])
def test_one_policy_only_is_comparable_and_conflicts_are_detected(tmp_path, dimension, change):
    left = archive(tmp_path / "control", make_report())
    right = make_report()
    right["lanes"][0]["result_sha256"] = "a" * 64
    second = archive(tmp_path / "trial", right, **change)
    result = summarize([left, second])
    assert result[dimension + "_compared_groups"] == 2
    assert len(result["conflicts"]) == 1 and result["conflicts"][0]["dimension"] == dimension
    assert result["steps"][0]["runs"][1][dimension + "_comparison"] == "matched"
    assert result["steps"][1]["runs"][0][dimension + "_comparison"] == "conflict"

    third = archive(tmp_path / "different", make_report("worker"), **change)
    unrelated = summarize([left, third])
    assert not unrelated["conflicts"]
    assert all(value == 0 for key, value in unrelated.items() if key.endswith("compared_groups"))


@pytest.mark.parametrize("change", [dict(kafka_batch=True), dict(kafka_batch=33), dict(kafka_batch=0),
                                    dict(merge_rows=7), dict(merge_rows=65), dict(merge_ms=.1),
                                    dict(merge_rows=16, merge_ms=5.1), dict(merge_rows=8, merge_ms=float("inf")),
                                    dict(stagger=1), dict(storage="unknown")])
def test_reject_invalid_policies_before_comparison(change):
    report = make_report()
    report["config"].update(change)
    with pytest.raises(ValueError):
        step(report)


def test_no_partial_results_from_untrusted_archive_or_out_of_order_clock(tmp_path):
    path = archive(tmp_path / "new", make_report(), modify=lambda rows: rows[-1].update(durable=0))
    result, = summarize([path])["steps"]
    assert result["status"] == "incomplete"
    assert result["runs"][0]["sent"] == 0
    assert result["sent"] == result["runs"][1]["sent"] == 484


def test_recovery_skips_an_unavailable_archive_and_running_stream_needs_its_path():
    report = make_report()
    report["config"].update(storage="stream")
    with pytest.raises(ValueError, match="report path"):
        step(report)
    report["config"]["restore"] = True
    assert step(report)["status"] == "excluded_recovery"
