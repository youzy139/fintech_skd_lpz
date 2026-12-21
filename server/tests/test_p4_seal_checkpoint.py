import asyncio
import json
from time import perf_counter, time_ns
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from benchmarks import p4_partitioned
from benchmarks.p4_commit_trace import reconcile
from benchmarks.p4_ladder import step
from benchmarks.p4_realtime import options
from benchmarks.p4_seal_checkpoint import record_checkpoint, verify_lane
from test_p4_commit_trace import events, run
COMMON = ("--fetch drain --buffer-ms 5 --journal worker --model pipe --storage stream --kafka-batch 8 "
          "--audit process --isolation process --merge-rows 16 --merge-ms 0 --incremental-audit "
          "--audit-stride 1 --vector --business-commit --audit-cache --source-batch 8 --split-delivery "
          "--source-pipeline --audit-delta --limit 16 --max-wait-ms 0 --direct-delivery --source-commit wake").split()
LIVE = COMMON + "--stagger --runs 8 --interval-ms 16 --burst 8 --prime".split()


def test_isolated_wal_baseline_only(monkeypatch):
    monkeypatch.setenv("MARKETLENS_P4_STREAM_PROOF", "wal")
    monkeypatch.setenv("MARKETLENS_P4_AUDIT_MATH", "prefix")
    for switch in ("WRITER_GROUP", "SEAL_CHECKPOINT", "RECEIVE_BUFFER", "RECEIPTS"):
        monkeypatch.delenv("MARKETLENS_P4_" + switch, raising=False)
    assert not hasattr(options(LIVE), "seal_checkpoint")
    monkeypatch.setenv("MARKETLENS_P4_SEAL_CHECKPOINT", "0")
    assert not hasattr(options(LIVE), "seal_checkpoint")
    monkeypatch.setenv("MARKETLENS_P4_SEAL_CHECKPOINT", "1")
    assert options(LIVE).seal_checkpoint and options(COMMON + ["--restore"]).seal_checkpoint
    for change in ("--ack-overlap", "--kafka-inflight 2", "--merge-rows 32", "--limit 32", "--warmup",
                   "--seal-pipeline", "--runs 4", "--audit-stride 3", "--source-commit trace"):
        with pytest.raises(SystemExit):
            options(LIVE + change.split())
    for key, mode in (("RECEIVE_BUFFER", "1"), ("SEAL_CHECKPOINT", "on"), ("WRITER_GROUP", "prepare"),
                      ("AUDIT_MATH", "scalar"), ("STREAM_PROOF", "0")):
        with monkeypatch.context() as env:
            env.setenv("MARKETLENS_P4_" + key, mode)
            with pytest.raises(SystemExit):
                options(LIVE)
    monkeypatch.setenv("MARKETLENS_P4_STREAM_PROOF", "once")
    assert options(LIVE).seal_checkpoint and options(LIVE).stream_proof == "once"
    assert options(LIVE).first_credit is None
    assert options(LIVE + ["--checkpoint-startup", "ready", "--first-credit", "idle"]).first_credit == "idle"
    for startup in ([], ["--checkpoint-startup", "early"]):
        with pytest.raises(SystemExit):
            options(LIVE + startup + ["--first-credit", "immediate"])
    report = dict(config={}, lanes=[dict(phases=[dict(seal_checkpoint={})])])
    with pytest.raises(ValueError, match="unexpected final checkpoint"):
        step(report)
    report["config"]["seal_checkpoint"] = True
    with pytest.raises(ValueError, match="final checkpoint policy"):
        step(report)


def _state(start, fault):
    row = dict(id=11, status="COMPLETED", is_savepoint=False, trigger_timestamp=start + 1,
               latest_ack_timestamp=start + 2, num_subtasks=6, num_acknowledged_subtasks=6)
    old = dict(row, id=10, trigger_timestamp=start - 1000, latest_ack_timestamp=start - 950)
    history = [row, old]
    if fault == "missing":
        row.update(id=12)
    elif fault == "unacked":
        row.update(num_acknowledged_subtasks=5)
    elif fault == "previous":
        old.update(latest_ack_timestamp=start)
    elif fault == "later":
        history.insert(0, dict(row, id=12, trigger_timestamp=start + 3, latest_ack_timestamp=start + 4))
    return dict(history=history, counts=dict(failed=int(fault == "failed"), completed=2, restored=1))


@pytest.mark.parametrize("fault", [None, "timeout", "source_behind", "bad_marker", "missing", "unacked",
                                   "failed", "operation", "no_id", "advanced", "stop"])
def test_single_final_barrier_or_fail_closed_with_stop(monkeypatch, fault):
    client = p4_partitioned.Partitioned(dict(run_id="test", day="2020-02-10", partitions=list(range(7))), 5)
    client.targets = dict.fromkeys(range(7), 3)
    client.read = client.targets.copy()
    client.positions = dict.fromkeys(range(1, 8), None)
    if fault == "source_behind":
        client.read[6] -= 1
    offsets = {tp: SimpleNamespace(offset=3) for tp in client.inputs}
    if fault == "advanced":
        offsets[client.inputs[-1]].offset = 4
    client.admin = SimpleNamespace(list_consumer_group_offsets=AsyncMock(return_value=offsets))
    client.manager.start = AsyncMock(return_value="abc")
    client.manager.stop = AsyncMock(return_value=None if fault == "stop" else "saved")
    stage = {}
    calls = []
    now = time_ns() - 100_000_000

    def request(path, payload=None, method=None):
        if path == "/jobs/abc":
            return dict(state="RUNNING", vertices=[dict(name="Reader", parallelism=2)])
        if path == "/jobs/abc/checkpoints/ticket":
            if fault == "timeout":
                raise TimeoutError()
            operation = {} if fault == "no_id" else dict(checkpointId=11)
            if fault == "operation":
                operation["failureCause"] = "cancelled"
            return dict(status=dict(id="COMPLETED"), operation=operation)
        assert path == "/jobs/abc/checkpoints"
        if method == "POST":
            calls.append(path)
            return {"request-id": "ticket"}
        return _state(now // 1_000_000, fault)

    client.manager._request_sync = request

    async def getone(part):
        assert part == client.outputs[1]
        await asyncio.sleep(.01)
        return SimpleNamespace(topic=part.topic, partition=0, offset=8,
                               value=b"wrong" if fault == "bad_marker" else b"sealed")

    client.consumer = SimpleNamespace(getone=getone)
    tails = {client.outputs[1].topic: 10}
    drained = AsyncMock(return_value=tails)
    monkeypatch.setattr(p4_partitioned, "check_drained", drained)

    async def exercise():
        async with client.phase(stage):
            stage["seal_at"] = dict(sent=perf_counter(), fast_marker=perf_counter(), source_checked=perf_counter())
            stage["seal_checkpoint"] = dict(seal_send_started_ns=now)
            client.seal_marker = b"sealed"

    if fault:
        with pytest.raises((RuntimeError, ValueError, TimeoutError)):
            asyncio.run(exercise())
        assert "tails" not in stage
        drained.assert_not_awaited()
    else:
        asyncio.run(exercise())
        assert stage["seal_checkpoint"]["checkpoint_id"] == 11
        assert stage["input_target"] == stage["input_committed"] == client.targets
        assert stage["savepoint"] == "saved" and stage["tails"] == tails
        stage["seal_at"]["stopped_and_drained"] = perf_counter()
        lane = dict(run="test", verified=7, seal=dict(run_id="test", kind="final", complete=True, accepted_quotes=7,
                                                      partition_count=7, late=0, duplicates=0), phases=[stage])
        verify_lane(json.loads(json.dumps(lane)), False)
        stage["seal_checkpoint"]["marker_offset"] = 10
        with pytest.raises(ValueError):
            verify_lane(lane, False)
    client.manager.stop.assert_awaited_once_with("abc")
    assert len(calls) == int(fault != "source_behind")


@pytest.mark.parametrize(("race", "expected"), [(None, "target_only"), ("early", "before_request"),
                                                ("previous", "earlier_possible"), ("later", "later_possible")])
def test_do_not_credit_a_regular_checkpoint(race, expected):
    state = _state(2000, race)
    proof = dict(seal_send_started_ns=2_000_000_000, marker_offset=9, marker_ns=2_010_000_000,
                 checkpoint_id=11, request_id="request", requested_at=5, completed_at=6,
                 barrier_checked_ns=2_100_000_000)
    phase = run()["lanes"][0]["phases"][0]
    phase["input_target"]["0"] = phase["input_committed"]["0"] = 2
    phase["offset_barrier_ns"] = 2_020_000_000
    phase.update(seal_checkpoint=proof, checkpoints=state["counts"],
                 seal_at=dict(sent=1, fast_marker=2, source_checked=3, transaction_marker=4 if race == "early" else 6))
    record_checkpoint(phase, state)
    assert proof["attribution"] == expected


def test_earlier_offset_commit_cannot_stand_in_for_the_requested_id():
    report = run()
    phase = report["lanes"][0]["phases"][0]
    phase["seal_checkpoint"] = dict(checkpoint_id=8, attribution="earlier_possible", barrier_checked_ns=1_410_000_000)
    with pytest.raises(ValueError, match="no matching"):
        reconcile(report, list(events(7)) + list(events(8))[:2])
    trace = reconcile(report, list(events(7)) + list(events(8)))
    pair, = trace["barriers"]["requested"]
    assert pair["first"] == 7 and pair["checkpoint"] == 8
    phase["seal_checkpoint"]["attribution"] = "target_only"
    with pytest.raises(ValueError, match="conflicting"):
        reconcile(report, list(events(7)) + list(events(8)))


def test_recovery_proof_retains_both_the_duplicate_and_late_barriers():
    stage = run()["lanes"][0]["phases"][0]
    state = _state(2000, None)
    prefix = dict(stage, checkpoints=state["counts"])
    target = {str(i): 3 for i in range(7)}
    target["0"] += 2
    stage.update(seal_checkpoint=dict(seal_send_started_ns=2_000_000_000, marker_offset=8, marker_ns=2_010_000_000,
                                      checkpoint_id=11, request_id="r", requested_at=5, completed_at=6,
                                      barrier_checked_ns=2_100_000_000),
                 input_target=target, input_committed=target.copy(), offset_barrier_ns=2_020_000_000,
                 checkpoints=state["counts"], post_seal_barrier=dict(prefix),
                 tails={"marketlens.rt.test.inc-partitioned-out": 10},
                 seal_at=dict(sent=1, fast_marker=2, source_checked=3, transaction_marker=5.5, stopped_and_drained=7))
    record_checkpoint(stage, state)
    lane = dict(run="test", verified=7, phases=[prefix, stage],
                seal=dict(run_id="test", kind="final", complete=True, accepted_quotes=7, partition_count=7,
                          duplicates=1, late=1))
    verify_lane(lane, True)
    stage["post_seal_barrier"]["input_committed"] = target
    with pytest.raises(ValueError, match="duplicate or late"):
        verify_lane(lane, True)


def test_cancelled_seal_waits_for_outstanding_request_then_stops_and_cancels_reader():
    async def exercise():
        client = p4_partitioned.Partitioned(dict(run_id="test", day="2020-02-10", partitions=list(range(7))), 5)
        client.read = client.targets.copy()
        client.manager.start = AsyncMock(return_value="abc")
        client.manager._request_sync = lambda path: {"vertices": [dict(name="Reader", parallelism=2)]}
        client.manager.stop = AsyncMock(return_value="saved")
        entered, resume, closed = asyncio.Event(), asyncio.Event(), asyncio.Event()

        async def getone(partition):
            try:
                await asyncio.Event().wait()
            finally:
                closed.set()

        async def barrier(stage, manager):
            entered.set()
            await resume.wait()

        client.consumer = SimpleNamespace(getone=getone)
        client.barrier = barrier
        stage = dict(seal_checkpoint={})

        async def operation():
            async with client.phase(stage):
                client.seal_marker = b"sealed"

        task = asyncio.create_task(operation())
        await entered.wait()
        task.cancel()
        await asyncio.sleep(0)
        client.manager.stop.assert_not_awaited()
        resume.set()
        with pytest.raises(asyncio.CancelledError):
            await task
        client.manager.stop.assert_awaited_once_with("abc")
        assert closed.is_set() and stage["savepoint"] == "saved" and "tails" not in stage

    asyncio.run(asyncio.wait_for(exercise(), 5))
