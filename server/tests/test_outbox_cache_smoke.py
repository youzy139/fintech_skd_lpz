from contextlib import closing
import json

import pytest

from benchmarks import outbox_cache_smoke as smoke
from benchmarks.authority_store import Authority


@pytest.mark.parametrize("mode", smoke.MODES)
def test_rollback_expiry_and_reopened_ack(tmp_path, mode):
    result = smoke._faults(tmp_path, mode)
    assert result == dict(rollback=True, fenced=True, mark_rollback=True, reopened=True, deliveries=3, applied=2)


@pytest.mark.parametrize("mode", smoke.MODES)
def test_external_marker_advances_head_and_keeps_cached_bodies_bounded(tmp_path, mode):
    plans = smoke._plan(6)
    db = tmp_path / "test.sqlite"
    with closing(Authority(db, plans, smoke.CONTRACT)) as writer, \
            closing(Authority(db, plans, smoke.CONTRACT)) as reader:
        fence = smoke.RUN, "one", writer.acquire(smoke.RUN, "one")
        sequence = [smoke._append(writer, fence, day, i) for i, day in enumerate(plans[smoke.RUN])]
        head = smoke.Head(reader, mode)
        assert head.read(fence) == sequence[0]
        assert len(head.cache) == (4 if mode == "cached" else 0)
        for i, expected in enumerate(sequence):
            assert head.read(fence) == expected
            writer.mark_sent(*fence, json.loads(expected)["id"])
            assert len(head.cache) <= 4
        assert head.read(fence) is None
        assert not head.cache
        assert reader.position(smoke.RUN) == 6


def test_failed_case_retains_summary_and_does_not_overwrite(tmp_path, monkeypatch):
    def fail(*args):
        raise RuntimeError("injected")

    monkeypatch.setattr(smoke, "_case", fail)
    monkeypatch.setattr(smoke, "_faults", lambda *args: {})
    for _ in range(2):
        with pytest.raises(RuntimeError, match="injected"):
            smoke.run(tmp_path, count=4)
    outputs = list(tmp_path.glob("attempt-*/summary.json"))
    assert len(outputs) == 2
    for output in outputs:
        report = json.loads(output.read_text(encoding="utf-8"))
        assert report["failure"] == "RuntimeError" and not report["complete"]
        assert not report["cases"][0]["complete"]


def test_all_depths_match_durable_payloads_and_counts(tmp_path):
    report = smoke.run(tmp_path, count=4)
    assert report["complete"] and len(report["cases"]) == 18
    assert len({item["digest"] for item in report["cases"]}) == 1
    for item in report["cases"]:
        expected_hits = 4 - 4 // item["depth"] if item["mode"] == "cached" else 0
        assert item["hits"] == expected_hits
    for modes in report["aggregate"].values():
        assert set(modes) == set(smoke.MODES)
        for metrics in modes.values():
            assert metrics["read_ms"]["n"] == 8
            assert 0 <= metrics["read_ms"]["p95"] <= metrics["total_ms"]["p95"]
    samples = next(tmp_path.glob("attempt-*/samples.jsonl")).read_text(encoding="utf-8").splitlines()
    assert len(samples) == 72
