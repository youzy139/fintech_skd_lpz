from __future__ import annotations

import asyncio
from datetime import date
from types import SimpleNamespace

import pytest
from aiokafka import TopicPartition

from app.services.flink import FlinkJobManager, FlinkReplayPipeline
from app.services.kafka import KafkaReplayPipeline


FLINK_SETTINGS = {
    "rest_url": "http://jobmanager:8081",
    "output_topic": "features",
    "late_topic": "late",
    "checkpoint_interval_ms": 5000,
    "checkpoint_dir": "file:///opt/flink/checkpoints",
    "job_start_timeout_ms": 1000,
    "job_stop_timeout_ms": 1000,
}
KAFKA_SETTINGS = {"bootstrap_servers": "kafka:9092", "topic": "input"}


def test_job_start_uses_run_isolation_and_waits_for_checkpoint():
    manager = FlinkJobManager(FLINK_SETTINGS)
    calls = []

    def request(path, payload=None, method=None):
        calls.append((path, payload, method))
        if path == "/jars":
            return {"files": [{"id": "jar-v2", "uploaded": 2, "entry": [{"name": "com.marketlens.flink.DailyWindowJob"}]}]}
        if path == "/jars/jar-v2/run":
            return {"jobid": "job-1"}
        if path == "/jobs/job-1":
            return {"state": "RUNNING"}
        if path == "/jobs/job-1/checkpoints":
            return {"latest": {"completed": {"id": 1}}}
        raise AssertionError(path)

    manager._request_sync = request
    job_id = asyncio.run(manager.start("session-1", "run-1", KAFKA_SETTINGS, "file:///savepoint"))
    assert job_id == "job-1"
    run = next(payload for path, payload, _ in calls if path.endswith("/run"))
    assert run["savepointPath"] == "file:///savepoint"
    assert ["--sessionId", "session-1"] == run["programArgsList"][12:14]
    assert ["--runId", "run-1"] == run["programArgsList"][14:16]
    assert ["--groupId", "marketlens-flink-run-1"] == run["programArgsList"][16:18]
    assert ["--inputTopic", "input"] == run["programArgsList"][2:4]
    isolated = manager._program_args("session-1", "run-1", {**KAFKA_SETTINGS, "topic": "output", "produce_topic": "input"})
    assert ["--inputTopic", "input"] == isolated[2:4]


def test_job_start_timeout_cancels_only_the_new_job():
    manager = FlinkJobManager({**FLINK_SETTINGS, "job_start_timeout_ms": 0})
    calls = []

    def request(path, payload=None, method=None):
        calls.append((path, method))
        if path == "/jars":
            return {"files": [{"id": "jar", "entry": [{"name": "com.marketlens.flink.DailyWindowJob"}]}]}
        if path == "/jars/jar/run":
            return {"jobid": "job-timeout"}
        if path == "/jobs/job-timeout" and method == "PATCH":
            assert payload == {"action": "cancel"}
            return {}
        raise AssertionError((path, method))

    manager._request_sync = request
    with pytest.raises(TimeoutError):
        asyncio.run(manager.start("session", "run", KAFKA_SETTINGS))
    assert calls[-1] == ("/jobs/job-timeout", "PATCH")


@pytest.mark.parametrize("unavailable", [False, True])
def test_stalled_first_output_requests_at_most_one_checkpoint_and_still_reads_kafka(monkeypatch, unavailable):
    settings = {**KAFKA_SETTINGS, "emit_end_of_input": True, "read_committed": True}
    pipe = FlinkReplayPipeline("s", (date(2024, 1, 1),), None, settings, FLINK_SETTINGS)
    pipe.flink_job_id = "job-1"
    pipe.stats["produced_events"] = 1
    calls = []
    messages = iter([None, None, "committed", None, "next"])

    async def receive(self):
        value = next(messages)
        if value is None:
            raise TimeoutError
        return value

    def request(path, payload=None, method=None):
        if path == "/jobs/job-1":
            return {"state": "RUNNING"}
        calls.append((path, payload, method))
        if unavailable:
            raise RuntimeError("unavailable")
        return {"request-id": "requested"}

    monkeypatch.setattr(KafkaReplayPipeline, "_get_message", receive)
    pipe.jobs._request_sync = request
    assert asyncio.run(pipe._get_message()) == "committed"
    assert asyncio.run(pipe._get_message()) == "next"
    assert calls == [("/jobs/job-1/checkpoints", {}, "POST")]
    assert "--checkpointInterval" in pipe.jobs._program_args("s", "run", settings)
    assert pipe.jobs._program_args("s", "run", settings)[9] == "5000"


@pytest.mark.parametrize("produced,consumed", [(0, 0), (1, 1)])
def test_no_output_checkpoint_before_production_or_after_consumption(monkeypatch, produced, consumed):
    settings = {**KAFKA_SETTINGS, "emit_end_of_input": True}
    pipe = FlinkReplayPipeline("s", (date(2024, 1, 1),), None, settings, FLINK_SETTINGS)
    pipe.flink_job_id = "job-1"
    pipe.stats.update(produced_events=produced, consumed_events=consumed)
    messages = iter([None, "output"])

    async def receive(self):
        value = next(messages)
        if value is None:
            raise TimeoutError
        return value

    monkeypatch.setattr(KafkaReplayPipeline, "_get_message", receive)
    pipe.jobs._request_sync = lambda path: {"state": "RUNNING"}
    assert asyncio.run(pipe._get_message()) == "output"
    assert not pipe.output_checkpoint_requested


def test_job_stop_returns_savepoint_location():
    manager = FlinkJobManager(FLINK_SETTINGS)

    def request(path, payload=None, method=None):
        if path == "/jobs/job-1":
            return {"state": "RUNNING"}
        if path == "/jobs/job-1/stop":
            assert payload == {"drain": False, "targetDirectory": "file:///opt/flink/checkpoints"}
            return {"request-id": "trigger-1"}
        if path == "/jobs/job-1/savepoints/trigger-1":
            return {"status": {"id": "COMPLETED"}, "operation": {"location": "file:///savepoints/savepoint-1"}}
        raise AssertionError(path)

    manager._request_sync = request
    assert asyncio.run(manager.stop("job-1")) == "file:///savepoints/savepoint-1"


def test_job_final_checkpoint_waits_until_completed(monkeypatch):
    manager = FlinkJobManager(FLINK_SETTINGS)
    polls = []

    def request(path, payload=None, method=None):
        if path == "/jobs/job-1":
            return {"state": "RUNNING"}
        if path == "/jobs/job-1/checkpoints":
            assert method == "POST"
            assert payload == {}
            return {"request-id": "checkpoint-1"}
        if path == "/jobs/job-1/checkpoints/checkpoint-1":
            polls.append(path)
            return {"status": {"id": "IN_PROGRESS" if len(polls) == 1 else "COMPLETED"}}
        raise AssertionError((path, payload, method))

    monkeypatch.setattr("app.services.flink.sleep", lambda _: None)
    manager._request_sync = request
    asyncio.run(manager.final_checkpoint("job-1"))
    assert polls == ["/jobs/job-1/checkpoints/checkpoint-1", "/jobs/job-1/checkpoints/checkpoint-1"]


def test_job_final_checkpoint_reports_failure():
    manager = FlinkJobManager(FLINK_SETTINGS)

    def request(path, payload=None, method=None):
        if path == "/jobs/job-1":
            return {"state": "RUNNING"}
        if path == "/jobs/job-1/checkpoints":
            return {"request-id": "checkpoint-1"}
        if path == "/jobs/job-1/checkpoints/checkpoint-1":
            return {"status": {"id": "FAILED"}}
        raise AssertionError(path)

    manager._request_sync = request
    with pytest.raises(RuntimeError, match="最终 Checkpoint 失败"):
        asyncio.run(manager.final_checkpoint("job-1"))


def test_job_final_checkpoint_skips_terminal_job():
    manager = FlinkJobManager(FLINK_SETTINGS)
    calls = []

    def request(path, payload=None, method=None):
        calls.append((path, payload, method))
        if path == "/jobs/job-1":
            return {"state": "FINISHED"}
        raise AssertionError(path)

    manager._request_sync = request
    asyncio.run(manager.final_checkpoint("job-1"))
    assert calls == [("/jobs/job-1", None, None)]


def test_pipeline_starts_job_before_kafka_and_stops_own_job(monkeypatch):
    events = []

    class Jobs:
        async def stop_stale(self, session_id, run_id):
            return []

        async def start(self, session_id, run_id, settings, savepoint_path=None):
            events.append(("job-start", session_id, run_id))
            return "job-1"

        async def final_checkpoint(self, job_id):
            events.append(("job-final-checkpoint", job_id))

        async def stop(self, job_id):
            events.append(("job-stop", job_id))
            return "file:///savepoint"

    async def kafka_start(self):
        events.append(("kafka-start",))

    async def kafka_close(self):
        events.append(("kafka-close",))

    async def commit_wait(self):
        events.append(("commit-wait",))

    monkeypatch.setattr(KafkaReplayPipeline, "start", kafka_start)
    monkeypatch.setattr(KafkaReplayPipeline, "close", kafka_close)
    monkeypatch.setattr(FlinkReplayPipeline, "_wait_for_input_commits", commit_wait)

    async def scenario():
        pipeline = FlinkReplayPipeline("session", (date(2024, 1, 1),), None, KAFKA_SETTINGS, FLINK_SETTINGS)
        pipeline.jobs = Jobs()
        await pipeline.start()
        pipeline.stats["produced_events"] = 1
        pipeline.stats["consumed_events"] = 1
        await pipeline.close()
        assert pipeline.savepoint_path == "file:///savepoint"

    asyncio.run(scenario())
    assert events[0][:2] == ("job-start", "session")
    assert events[1:] == [
        ("kafka-start",),
        ("kafka-close",),
        ("job-final-checkpoint", "job-1"),
        ("commit-wait",),
        ("job-stop", "job-1"),
    ]


def test_pipeline_stops_job_after_final_checkpoint_failure(monkeypatch):
    events = []

    class Jobs:
        async def final_checkpoint(self, job_id):
            events.append(("job-final-checkpoint", job_id))
            raise RuntimeError("最终 Checkpoint 失败")

        async def stop(self, job_id):
            events.append(("job-stop", job_id))
            return "file:///savepoint"

    async def kafka_close(self):
        events.append(("kafka-close",))

    monkeypatch.setattr(KafkaReplayPipeline, "close", kafka_close)

    async def scenario():
        pipeline = FlinkReplayPipeline("session", (date(2024, 1, 1),), None, KAFKA_SETTINGS, FLINK_SETTINGS)
        pipeline.jobs = Jobs()
        pipeline.flink_job_id = "job-1"
        pipeline.stats["produced_events"] = 1
        pipeline.stats["consumed_events"] = 1
        with pytest.raises(RuntimeError, match="最终 Checkpoint 失败"):
            await pipeline.close()
        assert pipeline.savepoint_path == "file:///savepoint"

    asyncio.run(scenario())
    assert events == [
        ("kafka-close",),
        ("job-final-checkpoint", "job-1"),
        ("job-stop", "job-1"),
    ]


def test_flink_pipeline_waits_for_committed_input_offsets(monkeypatch):
    created = []

    class Admin:
        def __init__(self, **kwargs):
            assert kwargs == {"bootstrap_servers": "kafka:9092"}
            self.calls = 0
            self.closed = False
            created.append(self)

        async def start(self):
            pass

        async def list_consumer_group_offsets(self, group_id):
            assert group_id == "marketlens-flink-run-1"
            self.calls += 1
            return {TopicPartition("input", 0): SimpleNamespace(offset=1 if self.calls == 1 else 2)}

        async def close(self):
            self.closed = True

    monkeypatch.setattr("app.services.flink.AIOKafkaAdminClient", Admin)
    pipeline = FlinkReplayPipeline("session", (date(2024, 1, 1),), None, KAFKA_SETTINGS, FLINK_SETTINGS)
    pipeline.run_id = "run-1"
    pipeline.produced_next_offsets = {TopicPartition("input", 0): 2}
    asyncio.run(pipeline._wait_for_input_commits())
    assert created[0].calls == 2
    assert created[0].closed is True


def test_stale_job_cleanup_is_scoped_to_the_exact_session_and_run():
    manager = FlinkJobManager(FLINK_SETTINGS)
    stopped = []
    manager._request_sync = lambda path: {
        "jobs": [
            {"jid": "orphan", "name": "MarketLens event-time daily windows session/run", "state": "RUNNING"},
            {"jid": "other-run", "name": "MarketLens event-time daily windows session/other", "state": "RUNNING"},
            {"jid": "other-session", "name": "MarketLens event-time daily windows other/run", "state": "RUNNING"},
            {"jid": "finished", "name": "MarketLens event-time daily windows session/run", "state": "FINISHED"},
        ]
    }
    manager._stop_sync = lambda job_id: stopped.append(job_id) or "file:///crash-savepoint"
    assert asyncio.run(manager.stop_stale("session", "run")) == [{"job_id": "orphan", "savepoint_path": "file:///crash-savepoint"}]
    assert stopped == ["orphan"]


def test_pipeline_cleans_stale_jobs_and_restores_latest_savepoint(monkeypatch):
    calls = []

    class Jobs:
        async def stop_stale(self, session_id, run_id):
            calls.append(("cleanup", session_id, run_id))
            return [{"job_id": "orphan", "savepoint_path": "file:///crash-savepoint"}]

        async def start(self, session_id, run_id, settings, savepoint_path=None):
            calls.append(("start", savepoint_path))
            return "new-job"

    async def kafka_start(self):
        calls.append(("kafka-start",))

    monkeypatch.setattr(KafkaReplayPipeline, "start", kafka_start)

    async def scenario():
        pipeline = FlinkReplayPipeline("session", (date(2024, 1, 1),), None, KAFKA_SETTINGS, FLINK_SETTINGS)
        pipeline.jobs = Jobs()
        pipeline.run_id = "run"
        pipeline.savepoint_path = "file:///committed-savepoint"
        await pipeline.start()
        assert pipeline.stats["stale_jobs_stopped"] == 1

    asyncio.run(scenario())
    assert calls == [("cleanup", "session", "run"), ("start", "file:///crash-savepoint"), ("kafka-start",)]


def test_pipeline_uses_committed_savepoint_when_no_stale_job_exists(monkeypatch):
    calls = []

    class Jobs:
        async def stop_stale(self, session_id, run_id):
            return []

        async def start(self, session_id, run_id, settings, savepoint_path=None):
            calls.append(savepoint_path)
            return "new-job"

    async def kafka_start(self):
        pass

    monkeypatch.setattr(KafkaReplayPipeline, "start", kafka_start)

    async def scenario():
        pipeline = FlinkReplayPipeline("session", (date(2024, 1, 1),), None, KAFKA_SETTINGS, FLINK_SETTINGS)
        pipeline.jobs = Jobs()
        pipeline.savepoint_path = "file:///committed-savepoint"
        await pipeline.start()

    asyncio.run(scenario())
    assert calls == ["file:///committed-savepoint"]
