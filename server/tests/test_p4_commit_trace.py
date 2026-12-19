from __future__ import annotations

import asyncio
from copy import deepcopy
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

from aiokafka.errors import GroupCoordinatorNotAvailableError
import pytest

from benchmarks.p4_commit_trace import reconcile
from benchmarks.p4_ladder import summarize
from benchmarks.p4_partitioned import Job, Partitioned
from benchmarks.p4_realtime import options
from test_p4_ladder_warm_seal import _report


RUN = "a" * 32


def run():
    target = {str(p): p + 1 for p in range(7)}
    phase = dict(input_target=target, input_committed=target.copy(), offset_barrier_ns=1_400_000_000,
                 offset_polls=[dict(remaining=[0] * 7)], checkpoints=dict(failed=0), savepoint="path")
    return dict(complete=True, error_rate=0, config=dict(source_commit="wake", runs=1), checkpoint_ms=5000,
                lanes=[dict(run=RUN, phases=[phase])])


def events(checkpoint=7, status="ok"):
    for reader, offsets in enumerate(("0:1,2:3,4:5,6:7", "1:2,3:4,5:6")):
        key = f"{RUN}/{reader}/{checkpoint} {offsets}"
        yield f"prefix ML_COMMIT request {key} 1000000 1200000 1250000 true"
        yield f"prefix ML_COMMIT callback {key} 1500000 1970-01-01T00:00:01.401000Z {status}"


def test_match_exact_checkpoint_after_rejected_commit_even_if_logs_interleaved():
    lines = list(events(6, "CommitFailedException")) + list(events()) + list(events(8))[::2]
    result = reconcile(run(), reversed(lines))
    assert result["callback_status"] == {"ok": 2, "CommitFailedException": 2, "unobserved": 2}
    assert result["barriers"]["end"][0]["checkpoint"] == 7
    stats = result["summary"]["end"]
    assert stats["queue_to_fetch_exit_ms"]["p95"] == .2
    assert stats["exit_to_submit_ms"]["p95"] == .05
    assert stats["submit_to_callback_ms"]["p95"] == 1.5
    assert stats["last_callback_to_barrier_ms"]["min"] == -1


@pytest.mark.parametrize("fault", ["missing", "failure", "different", "conflict", "lag", "wake", "checkpoint",
                                   "alien", "advanced", "duplicate", "wrong_identity", "missing_seed",
                                   "savepoint_only", "unobserved_wakeup", "short_proof"])
def test_never_promote_a_signal_to_success(fault):
    report = run()
    phase = report["lanes"][0]["phases"][0]
    lines = list(events())
    if fault == "missing":
        lines.pop()
    if fault == "failure":
        lines[-1] = lines[-1].replace("ok", "TimeoutException")
    if fault == "different":
        lines[2:] = list(events(8))[2:]
    if fault == "conflict":
        lines[1] = lines[1].replace("0:1", "0:3")
    if fault == "lag":
        phase["offset_polls"][0]["remaining"][3] = 1
    if fault == "wake":
        report["config"]["source_commit"] = "trace"
    if fault == "checkpoint":
        phase["checkpoints"]["failed"] = 1
    if fault == "alien":
        lines = [line.replace(RUN, "b" * 32) for line in lines]
    if fault == "advanced":
        phase["input_committed"]["2"] += 1
    if fault == "duplicate":
        lines.append(lines[1])
    if fault == "wrong_identity":
        lines = [line.replace("0:1", "0:2") for line in lines]
    if fault == "missing_seed":
        report["config"]["warmup"] = True
    if fault == "savepoint_only":
        phase["offset_barrier_ns"] = 1_000_000_000
    if fault == "unobserved_wakeup":
        lines = [line.replace("true", "false") for line in lines]
    if fault == "short_proof":
        phase["offset_polls"][0]["remaining"] = [0]
    with pytest.raises(ValueError):
        reconcile(report, lines)


def test_stock_job_unchanged_and_trace_options_preserve_checkpoint():
    settings = dict(rest_url="http://jobmanager:8081", checkpoint_dir="isolated", preview="pre",
                    out="out", partitions=7, buffer=5)
    for mode in ("stock", "trace", "wake"):
        argv = [] if mode == "stock" else ["--source-commit", mode]
        args = options(argv)
        assert args.source_commit == mode and not args.warmup and not args.seal_pipeline
        job = Job(dict(settings, source_commit=mode))
        params = job._program_args("session", RUN, {"topic": "input"})
        values = dict(zip(params[::2], params[1::2], strict=True))
        assert values["--checkpointInterval"] == "5000"
        assert values.get("--sourceCommit") == (None if mode == "stock" else mode)
    with pytest.raises(SystemExit):
        options(["--source-commit", "other"])


def test_only_pair_one_variable_changes(tmp_path):
    report, path = _report(tmp_path / "source")
    paths = []
    for mode in ("trace", "wake"):
        value = deepcopy(report)
        value["config"]["source_commit"] = mode
        target = path.with_name(f"{mode}.json")
        target.write_text(json.dumps(value))
        paths.append(target)
    paired = summarize(paths)
    assert paired["source_commit_compared_groups"] and not paired["conflicts"]
    value["config"]["source_commit"] = "unknown"
    paths[-1].write_text(json.dumps(value))
    with pytest.raises(ValueError, match="commit mode"):
        summarize(paths)


@pytest.mark.parametrize("failure", [None, "timeout", "exhausted"])
def test_offset_probe_retries_queries_only_and_times_out_closed(monkeypatch, failure):
    client = Partitioned(dict(run_id=RUN, day="2020-04-15", partitions=list(range(7))), 5)
    client.job = "test-job"
    client.targets = dict.fromkeys(range(7), 3)
    client.manager = SimpleNamespace(ensure_running=AsyncMock(), final_checkpoint=AsyncMock(),
                                     _request_sync=Mock(return_value={"counts": {"failed": 0}}))
    committed = {tp: SimpleNamespace(offset=3) for tp in client.inputs}
    unavailable = GroupCoordinatorNotAvailableError()
    replies = ([unavailable] * 6 if failure == "exhausted" else
               [unavailable, {**committed, client.inputs[6]: SimpleNamespace(offset=2)},
                TimeoutError() if failure else committed])
    query = AsyncMock(side_effect=replies)
    client.admin = SimpleNamespace(list_consumer_group_offsets=query)
    pause = AsyncMock()
    monkeypatch.setattr(asyncio, "sleep", pause)
    stage = {}
    if failure:
        with pytest.raises(TimeoutError if failure == "timeout" else GroupCoordinatorNotAvailableError):
            asyncio.run(client.barrier(stage))
        assert "offset_barrier_ns" not in stage and "input_committed" not in stage
        assert not client.manager._request_sync.called
    else:
        asyncio.run(client.barrier(stage))
        assert stage["offset_barrier_ns"] > 0 and stage["input_committed"] == client.targets
        assert stage["offset_polls"][0]["remaining"] == [0] * 6 + [1]
    assert query.await_count == len(replies)
    assert all(call.args == (client.input_group,) for call in query.await_args_list)
    client.manager.final_checkpoint.assert_awaited_once_with(client.job)
