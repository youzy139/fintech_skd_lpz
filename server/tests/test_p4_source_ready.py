"""Evidence for admission before the common send epoch, never a substitute for FINAL."""
from __future__ import annotations

import asyncio
from contextlib import closing
from copy import deepcopy
from types import SimpleNamespace

import pytest

from benchmarks.p4_decision import DecisionLedger
from benchmarks.p4_ladder import _warmup_proof
from benchmarks.p4_realtime import options
from benchmarks.p4_source_ready import _leaders, _tasks, prepare_writer, valid_proof
from benchmarks.preview_journal import Journal
from benchmarks.preview_result_service import LeaseLost
from test_p4_decision import CONTRACT, evidence


PLAN = """--fetch drain --journal worker --model pipe --storage stream --kafka-batch 8 --audit process
          --isolation process --merge-rows 16 --incremental-audit --vector --business-commit --audit-cache
          --source-batch 8 --split-delivery --source-pipeline --audit-delta --limit 16 --direct-delivery
          --stagger --runs 8 --interval-ms 16 --burst 8 --prime --source-commit wake""".split()


def test_source_probes_are_independent_and_opt_in():
    assert not options([]).source_ready and not options([]).source_clock
    assert options(PLAN + ["--source-clock"]).source_clock
    assert options(PLAN + ["--source-ready"]).source_ready
    for flag in ("--restore", "--warmup", "--seal-pipeline", "--provisional"):
        with pytest.raises(SystemExit):
            options(PLAN + ["--source-ready", flag])


def test_writer_primes_sql_without_a_visible_result(tmp_path):
    seed, quotes, facts, windows = evidence()
    with closing(Journal(tmp_path / "db", seed["run_id"], CONTRACT, create=True)) as journal:
        ledger = DecisionLedger(journal, CONTRACT, seed, quotes, create=True)
        lease = ledger.acquire("one")
        assert prepare_writer(ledger, lease) == lease.epoch
        assert journal.read() == [] and ledger.cursor.seq == 0
        for table in ("previews", "decision_outbox", "service_checks"):
            assert journal._db.execute("SELECT count(*) FROM " + table).fetchone() == (0,)
        ledger.release(lease.owner, lease.epoch)
        with pytest.raises(LeaseLost):
            prepare_writer(ledger, lease)
        active = ledger.acquire("two")
        assert ledger.decide(active, facts, windows) == len(facts)
        with pytest.raises(ValueError):
            prepare_writer(ledger, active)


def test_each_partition_needs_a_leader_and_all_replicas():
    parts = [dict(error_code=0, partition=i, leader=1, replicas=[1, 2], isr=[1, 2]) for i in range(7)]
    topics = [dict(topic="input", error_code=0, partitions=parts)]
    expected = {"input": 7}
    assert _leaders(topics, expected) == {"input": [1] * 7}
    for invalid in (dict(isr=[1]), dict(leader=-1), dict(partition=1), dict(error_code=6)):
        bad = deepcopy(topics)
        bad[0]["partitions"][0].update(invalid)
        assert _leaders(bad, expected) is None
    assert _leaders(topics, {"input": 7, "out": 1}) is None


def test_source_proof_observes_the_seventh_partition():
    metric = "0.partitionedSeedsReady"
    counts = iter((6, 7))

    def poll(path):
        if path.endswith("/metrics"):
            return [{"id": metric}]
        if "?get=" in path:
            return [{"id": metric, "value": str(next(counts))}]
        return {"state": "RUNNING", "vertices": [
            dict(id="v", name=name, status="RUNNING", tasks={"RUNNING": n}, parallelism=n)
            for name, n in (("Source", 2), ("partitioned-incremental-aggregate", 1))]}

    client = SimpleNamespace(manager=SimpleNamespace(_request_sync=poll), job="abc", parts=range(7))
    proof = {}
    asyncio.run(_tasks(client, proof))
    assert proof["seeds"] == 7 and proof["source_polls"] == 2


def test_no_admission_claim_from_unverified_offsets_or_late_sockets():
    admission = dict(start=2., writer_epoch=1, writer_at=2.1, readers_at=2.2, tasks_at=2.2, seeds_at=2.3,
                     seeds=7, isr_at=2.4, leaders={"in": [1]*7, "out": [1], "preview": [1]},
                     metadata_polls=2, task_polls=1, source_polls=3, running=3, ready_at=2.5, sockets_at=2.6)
    phase = dict(admission=admission, epoch=1, seed_prime_at=2., seed_prime_ms=1., send_epoch=3., phase_start=1.,
                 seed_prime_offsets={str(i): 1 for i in range(7)}, model_worker=dict(
                     warmup_enabled=True, warmup_batches=[8, 16], warmup_fit_reused=False,
                     warmup_ms=20., warmup_cpu_s=.01, warmup_gc_collections=[1, 0, 0], startup_ms=500.))
    assert _warmup_proof(phase, True, True)
    assert not _warmup_proof(phase, True)
    for bad in (dict(seeds=6), dict(tasks_at=3.), dict(sockets_at=3.5), dict(writer_epoch=2), dict(isr_at=None)):
        assert not valid_proof(dict(phase, admission={**admission, **bad}))
    assert not valid_proof(dict(phase, seed_ready_offsets={}))
