import asyncio
from hashlib import sha256
import json
from pathlib import Path

import pytest

from benchmarks import shard_smoke as smoke
from test_pipeline_smoke import PLANS, _report


def _archives(root, sharded):
    names = ["contract.txt", "runs.json", "inbox.sqlite"]
    names.extend(["shards.json", "authority-2018.sqlite", "authority-2020.sqlite"]
                 if sharded else ["authority.sqlite"])
    hashes = {}
    for name in names:
        data = name.encode()
        (root / name).write_bytes(data)
        hashes[name] = sha256(data).hexdigest()
    return hashes


@pytest.mark.parametrize("sharded", [True, False])
def test_archive_uses_exact_run_set_and_file_digests(tmp_path, sharded):
    report = dict(lanes=[dict(run=r) for r in PLANS], archive_sha256=_archives(tmp_path, sharded))
    hashes = smoke._archive(tmp_path, report, sharded)
    assert len(hashes) == (6 if sharded else 4)
    with pytest.raises(ValueError, match="archive set"):
        smoke._archive(tmp_path, report, not sharded)
    if sharded:
        report["lanes"][0]["run"] = "foreign"
        with pytest.raises(ValueError, match="archive set"):
            smoke._archive(tmp_path, report, sharded)
        report["lanes"][0]["run"] = "2020"
    (tmp_path / "inbox.sqlite").write_bytes(b"changed")
    with pytest.raises(ValueError, match="digest mismatch"):
        smoke._archive(tmp_path, report, sharded)


@pytest.mark.parametrize("args,expected", [([], False), (["--owned"], True)])
def test_cli_selects_writer_comparison(monkeypatch, args, expected):
    async def invoke(*, owned):
        assert owned is expected

    monkeypatch.setattr(smoke, "run", invoke)
    smoke.main(args)


@pytest.mark.parametrize("owned", [False, True])
@pytest.mark.parametrize("failure", [None, "mode", "owner", "binding", "offset", "exact", "duplicate", "lock"])
def test_shared_and_sharded_abba_with_separate_recovery(tmp_path, monkeypatch, failure, owned):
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
        report = _report(root, True, restore, index % 2 + 1, 500 if restore else 95)
        report.update(compact=True, subscribe=True, partitioned=True, single_writer=False, owned=kwargs["owned"],
                      sharded=kwargs["sharded"], archive_sha256=_archives(root, kwargs["sharded"]))
        stats = report["authority"]
        stats["first_to_direct_ms"] = 180
        for i, row in enumerate(stats["rows"]):
            # Independent cases have unrelated clock origins.
            t = (index + 1) * 1000 + i
            row.update(direct_ms=80, committed_ms=60, offer_wait_ms=0, queue_wait_ms=index,
                       outbox_read_ms=1, kafka_ack_ms=3, mark_ms=1, inbox_ms=2,
                       commit_lock_ms=index + 1, mark_lock_ms=0.3, inbox_lock_ms=0.2,
                       oldest_ms=2, queued=2, offered_at=t, admitted_at=t,
                       started_at=t + index / 1000, finished_at=t + 0.01)
        if restore:
            stats["rows"][0]["committed_ms"] = None
            if failure == "duplicate":
                stats["duplicates"] = 0
        if index == 1:
            if failure == "mode":
                report["sharded"] = False
            if failure == "owner":
                report["owned"] = not kwargs["owned"]
            if failure == "binding":
                del report["archive_sha256"]["shards.json"]
            if failure == "offset":
                stats["candidate_ends"]["2018"] = 17
            if failure == "exact":
                stats["rows"][0]["exact"] = False
            if failure == "lock":
                stats["rows"][0]["commit_lock_ms"] = -1
        (root / "report.json").write_text(json.dumps(report), encoding="utf-8")
        return root, report

    monkeypatch.setattr(smoke, "_setup", lambda: (shared, PLANS, object()))
    monkeypatch.setattr(smoke, "ModelPool", Pool)
    monkeypatch.setattr(smoke, "replay", replay)
    if failure:
        with pytest.raises(ValueError):
            asyncio.run(smoke.run(tmp_path, owned=owned))
    else:
        asyncio.run(smoke.run(tmp_path, owned=owned))
    summary = json.loads(next(tmp_path.glob("shard-*/summary.json")).read_text(encoding="utf-8"))
    cases = summary["cases"]
    if failure:
        assert not summary["complete"] and not cases[-1]["complete"]
        assert (tmp_path / cases[-1]["directory"] / "report.json").exists()
        assert len(calls) == (5 if failure == "duplicate" else 2)
        return
    assert summary["complete"] and all(case["complete"] for case in cases)
    assert summary["owned"] is owned
    abba = [False, True, True, False, True]
    assert [c["sharded"] for c in calls] == ([True] * 5 if owned else abba)
    assert [c["owned"] for c in calls] == (abba if owned else [False] * 5)
    assert [c["owned"] for c in cases] == [c["owned"] for c in calls]
    assert [c["fault"] for c in calls] == [None] * 4 + ["published"]
    assert [c["restore"] for c in calls] == [False] * 4 + [True]
    assert all(c["pool"] is calls[0]["pool"] and c["shared"] is shared and c["journal"] == Path("/journal")
               and c["compact"] and c["subscribe"] and c["partitioned"] and not c["single_writer"]
               and c["pipeline"] and c["incremental"] and c["authority"] and c["compute_ahead"]
               and c["chain_windows"] and c["visibility"] == "coordinated" for c in calls)
    assert [len(c["archive_sha256"]) for c in cases] == ([6] * 5 if owned else [4, 6, 6, 4, 6])
    assert cases[-1]["authority"]["committed_ms"]["n"] == 31 and "diagnostics" not in cases[-1]
    for case in cases[:-1]:
        assert case["diagnostics"]["rates"]["batch"]["duration_ms"] == pytest.approx(31010)
    aggregate = summary["aggregate"]
    a, b = ("split", "owned") if owned else ("shared", "sharded")
    assert set(aggregate) == {a, b}
    assert aggregate[b]["commit_lock_ms"] == dict(n=64, p50=2.5, p95=3, p99=3, max=3)
    assert aggregate[a]["queue_wait_ms"]["max"] == 3
    assert aggregate[b]["model_to_applied_ms"]["p95"] == 37
    assert aggregate[b]["applied_ms"]["max"] == 95
    assert "rates" not in aggregate[b]
