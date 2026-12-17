import asyncio
import json
from pathlib import Path

import pytest

from benchmarks import delivery_smoke as smoke
from test_pipeline_smoke import PLANS, _report


@pytest.mark.parametrize("field,value", [
    ("direct_ms", None), ("direct_ms", float("nan")), ("direct_ms", False),
    ("direct_ms", -1), ("committed_ms", None), ("committed_ms", float("inf")),
])
def test_missing_or_invalid_delivery_times_fail_closed(tmp_path, field, value):
    rows = _report(tmp_path, True, False)["authority"]["rows"]
    for row in rows:
        row.update(direct_ms=80, committed_ms=70)
    rows[-1][field] = value
    with pytest.raises(ValueError, match=field):
        smoke.delivery_metrics(rows)


@pytest.mark.parametrize("failure", [None, "compact", "subscribe", "clock", "digest", "offset", "takeover"])
def test_delivery_abba_and_separate_failover(tmp_path, monkeypatch, failure):
    calls = []
    shared = object()

    class Pool:
        def __init__(self, snapshot, plans):
            self.stats = {}

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            pass

    async def replay(**kwargs):
        index = len(calls)
        calls.append(kwargs)
        root = tmp_path / f"txn-{index}"
        root.mkdir()
        restore = kwargs["restore"]
        report = _report(root, kwargs["pipeline"], restore, index % 2 + 1, 120)
        report.update(compact=kwargs["compact"], subscribe=kwargs["subscribe"])
        stats = report["authority"]
        stats["first_to_direct_ms"] = 8000 if restore else 110
        for tick, row in enumerate(stats["rows"]):
            row.update(direct_ms=[85, 80, 100, 105, 7000][index], committed_ms=55,
                       offer_wait_ms=0, queue_wait_ms=0, outbox_read_ms=1, kafka_ack_ms=8,
                       mark_ms=1, inbox_ms=4, commit_lock_ms=0, mark_lock_ms=0, inbox_lock_ms=0,
                       queued=int(kwargs["compact"]), oldest_ms=0, offered_at=tick, admitted_at=tick,
                       started_at=tick, finished_at=tick + 0.01)
        if restore:
            stats["rows"][0]["committed_ms"] = None
            if failure == "takeover":
                stats["epochs"][1]["2018"] = 1
        if index == 1:
            if failure in ("compact", "subscribe"):
                report[failure] = False
            if failure == "clock":
                stats["first_to_direct_ms"] = -1
            if failure == "offset":
                report["jobs"][0]["offsets"]["2020"] = [19, 18]
            if failure == "digest":
                log = root / "events.jsonl"
                events = [json.loads(line) for line in log.read_text(encoding="utf-8").splitlines()]
                events[0]["digest"] = "changed"
                log.write_text("\n".join(map(json.dumps, events)), encoding="utf-8")
        (root / "report.json").write_text(json.dumps(report), encoding="utf-8")
        return root, report

    monkeypatch.setattr(smoke, "_setup", lambda: (shared, PLANS, object()))
    monkeypatch.setattr(smoke, "ModelPool", Pool)
    monkeypatch.setattr(smoke, "replay", replay)
    if failure:
        with pytest.raises(ValueError):
            asyncio.run(smoke.run(tmp_path))
    else:
        asyncio.run(smoke.run(tmp_path))
    summary = json.loads(next(tmp_path.glob("delivery-*/summary.json")).read_text(encoding="utf-8"))
    cases = summary["cases"]
    if failure:
        assert not summary["complete"] and not cases[-1]["complete"]
        assert (tmp_path / cases[-1]["directory"] / "report.json").exists()
        assert len(calls) == (5 if failure == "takeover" else 2)
        return
    assert summary["complete"] and all(case["complete"] for case in cases)
    assert [case["diagnostics"]["counts"]["synchronous"] for case in cases[:-1]] == [32, 0, 0, 32]
    assert "diagnostics" not in cases[-1]
    assert [c["compact"] for c in calls] == [False, True, True, False, True]
    assert [c["fault"] for c in calls] == [None] * 4 + ["published"]
    assert [c["restore"] for c in calls] == [False] * 4 + [True]
    assert all(c["pool"] is calls[0]["pool"] and c["shared"] is shared and c["journal"] == Path("/journal")
               and c["subscribe"] and c["pipeline"] and c["incremental"] and c["authority"]
               and c["compute_ahead"] and c["chain_windows"] and c["visibility"] == "coordinated" for c in calls)
    assert all("rows" not in c["authority"] and c["jobs"][0]["ready_ms"] == 2100 for c in cases)
    assert cases[-1]["authority"]["committed_ms"]["n"] == 31
    assert cases[-1]["authority"]["first_to_direct_ms"] == 8000
    assert cases[-1]["authority"]["first_to_applied_ms"] == 120
    aggregate = summary["aggregate"]
    assert aggregate["compact"]["direct_ms"] == dict(
        n=64, p50=90, p95=100, p99=100, max=100, under_100_ratio=0.5)
    assert aggregate["original"]["direct_ms"]["max"] == 105
    assert aggregate["compact"]["applied_ms"]["under_100_ratio"] == 0
    assert aggregate["compact"]["committed_ms"]["n"] == 64
