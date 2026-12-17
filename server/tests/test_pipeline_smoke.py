import asyncio
from datetime import date, timedelta
import json
from pathlib import Path

import pytest

from benchmarks import pipeline_smoke as smoke


PLANS = {str(y): [str(date(y, 4, 12) + timedelta(days=i)) for i in range(16)] for y in (2020, 2018)}


def _report(root, pipeline, restore, worker=1, delay=100):
    fault = "published" if restore else None
    rows, events = [], []
    for run, days in PLANS.items():
        for day in days:
            rows.append(dict(run=run, day=day, exact=True, matched=True, applied_ms=delay, model_ms=3,
                             storage_ms=2, input_wait_ms=4, ready_to_applied_ms=delay-4, original_read_ms=500))
            events.append(dict(run=run, day=day, digest=day, candidate="matched", input_to_accepted_ms=510,
                               input_to_committed_ms=500, input_to_calculated_ms=100, read_to_accepted_ms=10,
                               check=dict(source="flink", status="matched")))
    stats = dict(complete=True, rows=rows, exact=len(rows), first_to_applied_ms=120,
                 candidate_ends=dict.fromkeys(PLANS, 16), crash=fault, exits=[93, 0] if restore else [0],
                 checkouts=[dict(worker=worker)], duplicates=int(restore), epochs=[dict.fromkeys(PLANS, 1)])
    if restore:
        stats["epochs"].append(dict.fromkeys(PLANS, 2))
        stats["checkouts"].append(dict(worker=3-worker))
    phases = ["prefix", "suffix"] if restore else ["continuous"]
    jobs = [dict(phase=p, savepoint=True, offsets={r: [10, 10] if p == "prefix" else [19, 19] for r in PLANS},
                 wait_ms=80, ready_ms=2100, tail_batch_ms=300, first_to_stop_ms=3300) for p in phases]
    lanes = [dict(run=run, first=days[0], days=16, late=1, input_target=19) for run, days in PLANS.items()]
    report = dict(complete=True, pipeline=pipeline, incremental=True, authority=stats, jobs=jobs, lanes=lanes,
                  restore=restore, fault=fault, visibility="coordinated", chain_windows=True, compute_ahead=True)
    (root / "events.jsonl").write_text("".join(json.dumps(e) + "\n" for e in events), encoding="utf-8")
    (root / "report.json").write_text(json.dumps(report), encoding="utf-8")
    return report


@pytest.mark.parametrize("corrupt", [
    lambda r: r["jobs"][0]["offsets"].update({"2020": [10, 9]}),
    lambda r: r["lanes"][0].update(late=0),
    lambda r: r["authority"]["rows"][0].update(exact=False),
    lambda r: r["authority"]["rows"][0].update(model_ms=None),
    lambda r: r["authority"]["rows"][1].update(day=PLANS["2020"][0]),
    lambda r: r["authority"]["candidate_ends"].update({"2020": 17}),
    lambda r: r["authority"].update(duplicates=0),
    lambda r: r["authority"]["epochs"][1].update({"2018": 1}),
    lambda r: r["authority"]["checkouts"][1].update(worker=1),
])
def test_incomplete_recovery_rejected(tmp_path, corrupt):
    report = _report(tmp_path, True, True)
    corrupt(report)
    (tmp_path / "report.json").write_text(json.dumps(report), encoding="utf-8")
    with pytest.raises(ValueError):
        smoke._validate(tmp_path, report, True, True, PLANS)


@pytest.mark.parametrize("options,expected", [([], None), (["--compare-storage"], Path("/journal"))])
def test_cli_selects_storage_root(monkeypatch, options, expected):
    async def invoke(results, journal):
        assert results == Path("/results")
        assert journal == expected

    monkeypatch.setattr(smoke, "run", invoke)
    smoke.main(options)


@pytest.mark.parametrize("failure", [False, True])
@pytest.mark.parametrize("journal", [None, Path("/journal")])
def test_same_pool_abba_and_separate_recovery(tmp_path, monkeypatch, failure, journal):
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
        i = len(calls)
        calls.append(kwargs)
        root = tmp_path / f"txn-{i}"
        root.mkdir()
        report = _report(root, kwargs["pipeline"], kwargs["restore"], i % 2 + 1, [180, 85, 100, 300, 9999][i])
        if failure and i == 1:
            report["authority"]["exact"] -= 1
        return root, report

    monkeypatch.setattr(smoke, "_setup", lambda: (shared, PLANS, object()))
    monkeypatch.setattr(smoke, "ModelPool", Pool)
    monkeypatch.setattr(smoke, "replay", replay)
    if failure:
        with pytest.raises(ValueError, match="inexact"):
            asyncio.run(smoke.run(tmp_path, journal=journal))
    else:
        asyncio.run(smoke.run(tmp_path, journal=journal))
    summary = json.loads(next(tmp_path.glob("pipeline-*/summary.json")).read_text(encoding="utf-8"))
    if failure:
        assert not summary["complete"] and len(calls) == 2
        assert summary["cases"][-1]["directory"] == "txn-1" and not summary["cases"][-1]["complete"]
        assert (tmp_path / "txn-1" / "report.json").exists()
        return
    expected_pipeline = [True] * 5 if journal else [False, True, True, False, True]
    expected_storage = [None, journal, journal, None, journal]
    assert summary["complete"] and [c["pipeline"] for c in calls] == expected_pipeline
    assert [c["journal"] for c in calls] == expected_storage
    assert [c["journal"] for c in summary["cases"]] == [x is not None for x in expected_storage]
    assert [c["fault"] for c in calls] == [None] * 4 + ["published"]
    assert [c["restore"] for c in calls] == [False] * 4 + [True]
    assert all(c["pool"] is calls[0]["pool"] and c["shared"] is shared and c["incremental"] and c["authority"]
               and c["compute_ahead"] and c["chain_windows"] and c["visibility"] == "coordinated" for c in calls)
    assert all("rows" not in c["authority"] and c["jobs"][0]["ready_ms"] == 2100 for c in summary["cases"])
    a, b = ("bind", "volume") if journal else ("baseline", "pipeline")
    assert set(summary["aggregate"]) == {a, b}
    assert summary["aggregate"][b]["applied_ms"] == dict(
        n=64, p50=92.5, p95=100, p99=100, max=100, under_100_ratio=0.5)
    assert summary["aggregate"][a]["applied_ms"]["max"] == 300
