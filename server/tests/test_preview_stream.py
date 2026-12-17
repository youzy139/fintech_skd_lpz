import asyncio
from copy import deepcopy
from datetime import date
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from benchmarks import preview_stream as stream
from market_core.domain.replay import AssetObservation, ReplayDayInput
from test_incremental_engine import SETTINGS, _catalog
from test_replay import ALERT_SETTINGS


RUN = "a" * 32
TOPICS = {kind: f"marketlens.rt.{RUN}.inc-{kind}" for kind in ("in", "out", "preview")}


@pytest.fixture
def workload():
    catalog = _catalog()
    day = catalog.dates[150]
    return stream.prepare(catalog, {"model": SETTINGS, "alerts": ALERT_SETTINGS}, day, RUN)


def _reply(engine, quotes):
    arrived = []
    for q in quotes:
        day = date.fromisoformat(q["day"])
        arrived.append(AssetObservation(q["code"], day, q["value"]))
        result = engine.preview(ReplayDayInput(day, tuple(arrived)))
        features = dict(result.features, sample_count=int(result.features["sample_count"]))
        yield {**{k: v for k, v in q.items() if k != "kind"}, "features": features, "compute_ns": 1}


def test_seed_precedes_day_and_partial_quotes_are_checked_in_order(workload):
    seed, quotes, engine = workload
    assert seed["seq"] == 0 and len(seed["history"]) == 60
    assert all(row["date"] < seed["day"] for row in seed["history"])
    assert {q["code"] for q in quotes} == {"A", "B", "C"}
    assert [q["seq"] for q in quotes] == [1, 2, 3]
    arrived = {}
    for i, reply in enumerate(_reply(engine, quotes), 1):
        checked, _ = stream._check(engine, arrived, reply)
        assert list(arrived) == [q["code"] for q in quotes[:i]]
        assert checked["trained_through"] < seed["day"]
        assert reply["features"]["sample_count"] == i


def test_invalid_run_order_fields_or_model_input_are_rejected(workload):
    _, quotes, engine = workload
    first, second, _ = _reply(engine, quotes)
    for bad in (second, dict(first, run_id="b" * 32), dict(first, seq=True), dict(first, revision=2),
                dict(first, compute_ns=-1), dict(first, features={"sample_count": 1.0})):
        with pytest.raises(ValueError):
            stream._validate(stream._encode(bad), quotes[0])
    with pytest.raises(ValueError, match="mismatch"):
        stream._check(engine, {}, dict(first, features=second["features"]))


@pytest.mark.parametrize("corrupt_copy", [False, True])
def test_dual_capture_requires_byte_identical_committed_copy(workload, corrupt_copy):
    seed, quotes, engine = workload
    replies = list(_reply(engine, quotes))
    report = {}

    async def exercise():
        queues = {TOPICS[k]: asyncio.Queue() for k in ("preview", "out")}

        async def send(topic, raw, partition):
            assert topic == TOPICS["in"] and partition == 0
            i = json.loads(raw)["seq"]
            if i:
                for name, q in queues.items():
                    item = replies[i - 1].copy()
                    if corrupt_copy and name == TOPICS["out"]:
                        item["compute_ns"] += 1
                    q.put_nowait(SimpleNamespace(offset=i - 1, value=stream._encode(item)))
            return SimpleNamespace(offset=i, partition=0)

        return await stream._exchange(SimpleNamespace(send_and_wait=send),
                                      SimpleNamespace(getone=lambda part: queues[part.topic].get()),
                                      TOPICS, seed, quotes, engine, report)

    if corrupt_copy:
        with pytest.raises(ValueError, match="transactional copy"):
            asyncio.run(exercise())
    else:
        assert asyncio.run(exercise()) == len(quotes) + 1
        assert report["matched"] == len(quotes)
        assert all(r["checked_ms"] >= r["preview_ms"] >= 0 for r in report["samples"])


def test_preview_submission_keeps_first_checkpoint_and_isolated_entry(monkeypatch):
    calls = []

    def request(self, path, payload=None, method=None):
        calls.append((path, payload))
        if path.endswith("/run"):
            return {"jobid": "job"}
        if path.endswith("/checkpoints"):
            return {"latest": {"completed": {"id": 1}}}
        return {"state": "RUNNING"}

    monkeypatch.setattr(stream.FlinkJobManager, "_request_sync", request)
    monkeypatch.setattr(stream.PreviewJob, "_jar_id_sync", lambda self: "jar")
    job = stream.PreviewJob(dict(rest_url="http://jobmanager:8081", checkpoint_dir="file:///checkpoints", **TOPICS))
    assert job._start_sync(stream.SESSION, RUN, {"topic": TOPICS["in"]}) == "job"
    assert calls[0][1]["entryClass"] == stream.ENTRY
    args = calls[0][1]["programArgsList"]
    assert dict(zip(args[::2], args[1::2]))["--checkpointInterval"] == "5000"
    assert calls[-1][0] == "/jobs/job/checkpoints"


def test_restore_continues_after_prefix_and_requires_both_barriers(monkeypatch, workload):
    seed, quotes, engine = workload
    replies = list(_reply(deepcopy(engine), quotes))
    queues = {TOPICS[k]: asyncio.Queue() for k in ("preview", "out")}
    produced, starts, targets = [], [], []

    async def send(topic, raw, partition):
        i = json.loads(raw)["seq"]
        produced.append(i)
        if i:
            for queue in queues.values():
                queue.put_nowait(SimpleNamespace(offset=i - 1, value=stream._encode(replies[i - 1])))
        return SimpleNamespace(offset=i, partition=partition)

    def client(**kwargs):
        return SimpleNamespace(start=AsyncMock(), close=AsyncMock(), stop=AsyncMock(), assign=lambda parts: None,
                               seek_to_beginning=AsyncMock(), send_and_wait=send,
                               getone=lambda p: queues[p.topic].get(),
                               create_topics=AsyncMock(return_value=SimpleNamespace(topic_errors=[])))

    async def launch(self, session, run, config, path):
        starts.append(path)
        return str(len(starts))

    async def barrier(manager, job, admin, run, topic, target, stage):
        targets.append(target)
        stage["input_committed"] = target

    for attr in ("AIOKafkaAdminClient", "AIOKafkaProducer", "AIOKafkaConsumer"):
        monkeypatch.setattr(stream, attr, client)
    monkeypatch.setattr(stream.PreviewJob, "start", launch)
    monkeypatch.setattr(stream.PreviewJob, "stop", AsyncMock(side_effect=["first", "second"]))
    monkeypatch.setattr(stream.PreviewJob, "_request_sync", lambda *args: {"counts": {"failed": 0}})
    monkeypatch.setattr(stream, "finish_job", barrier)
    monkeypatch.setattr(stream, "check_drained", AsyncMock(return_value={}))
    report = {"restore": True}
    asyncio.run(stream._measure(seed, quotes, engine, report))
    assert starts == [None, "first"] and targets == [2, 4]
    assert produced == [0, 1, 2, 3]
    assert [r["features"]["sample_count"] for r in report["samples"]] == [1, 2, 3]


def test_offset_failure_still_requires_stop(monkeypatch, workload):
    def client(**kwargs):
        return SimpleNamespace(start=AsyncMock(), close=AsyncMock(), stop=AsyncMock(), assign=lambda parts: None,
                               seek_to_beginning=AsyncMock(), create_topics=AsyncMock(return_value=SimpleNamespace(topic_errors=[])))

    for attr in ("AIOKafkaAdminClient", "AIOKafkaProducer", "AIOKafkaConsumer"):
        monkeypatch.setattr(stream, attr, client)
    stop = AsyncMock(return_value="savepoint")
    monkeypatch.setattr(stream.PreviewJob, "start", AsyncMock(return_value="job"))
    monkeypatch.setattr(stream.PreviewJob, "stop", stop)
    monkeypatch.setattr(stream, "_exchange", AsyncMock(return_value=4))
    barrier = AsyncMock(side_effect=TimeoutError("offset wait"))
    monkeypatch.setattr(stream, "finish_job", barrier)
    with pytest.raises(TimeoutError, match="offset wait"):
        asyncio.run(stream._measure(*workload, {}))
    assert barrier.await_args.args[-2] == 4
    stop.assert_awaited_once_with("job")
