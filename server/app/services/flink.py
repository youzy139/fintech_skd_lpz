from __future__ import annotations

import asyncio
import json
import logging
from time import monotonic, sleep
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from aiokafka.admin import AIOKafkaAdminClient

from app.services.kafka import KafkaReplayPipeline
from app.services.replay_shadow import ReplayFeatureShadow


class FlinkJobManager:
    def __init__(self, settings: dict[str, Any]):
        self.settings = settings
        self.rest_url = settings["rest_url"].rstrip("/")

    def _request_sync(self, path: str, payload: dict[str, Any] | None = None, method: str | None = None) -> dict[str, Any]:
        body = json.dumps(payload).encode("utf-8") if payload is not None else None
        request = Request(
            f"{self.rest_url}{path}",
            data=body,
            headers={"Content-Type": "application/json"},
            method=method or ("POST" if body is not None else "GET"),
        )
        try:
            with urlopen(request, timeout=float(self.settings.get("request_timeout_seconds", 10))) as response:
                content = response.read()
        except HTTPError as error:
            detail = error.read().decode("utf-8", errors="replace")[:500]
            raise RuntimeError(f"Flink REST 返回 {error.code}：{detail}") from error
        except URLError as error:
            raise RuntimeError("无法连接 Flink JobManager") from error
        return json.loads(content) if content else {}

    def _jar_id_sync(self) -> str:
        files = self._request_sync("/jars").get("files", [])
        candidates = [
            item for item in files
            if any(entry.get("name") == "com.marketlens.flink.DailyWindowJob" for entry in item.get("entry", []))
        ]
        if not candidates:
            raise RuntimeError("Flink 日窗口 JAR 尚未上传")
        return max(candidates, key=lambda item: item.get("uploaded", 0))["id"]

    def _program_args(self, session_id: str, run_id: str, kafka: dict[str, Any]) -> list[str]:
        arguments = {
            "bootstrapServers": kafka["bootstrap_servers"],
            "inputTopic": kafka.get("produce_topic", kafka["topic"]),
            "outputTopic": self.settings["output_topic"],
            "lateTopic": self.settings["late_topic"],
            "checkpointInterval": int(self.settings["checkpoint_interval_ms"]),
            "checkpointDir": self.settings["checkpoint_dir"],
            "sessionId": session_id,
            "runId": run_id,
            "groupId": f"marketlens-flink-{run_id}",
        }
        if self.settings.get("replay_shadow"):
            arguments["replayFeatureShadow"] = "true"
            if self.settings.get("replay_rolling"):
                arguments["replayRolling"] = "true"
        return [part for key, value in arguments.items() for part in (f"--{key}", str(value))]

    @staticmethod
    def _job_name(session_id: str, run_id: str) -> str:
        return f"MarketLens event-time daily windows {session_id}/{run_id}"

    def _cancel_sync(self, job_id: str) -> None:
        self._request_sync(f"/jobs/{job_id}", {"action": "cancel"}, method="PATCH")

    def _stop_stale_sync(self, session_id: str, run_id: str) -> list[dict[str, Any]]:
        name = self._job_name(session_id, run_id)
        matches = self._request_sync("/jobs/overview").get("jobs", [])
        stopped = []
        for job in sorted(matches, key=lambda item: item.get("start-time", 0)):
            if job.get("name") != name or job.get("state") in {"CANCELED", "FAILED", "FINISHED"}:
                continue
            job_id = job["jid"]
            stopped.append({"job_id": job_id, "savepoint_path": self._stop_sync(job_id)})
        return stopped

    def _start_sync(self, session_id: str, run_id: str, kafka: dict[str, Any], savepoint_path: str | None = None) -> str:
        jar_id = self._jar_id_sync()
        request = {
            "entryClass": "com.marketlens.flink.DailyWindowJob",
            "parallelism": 1,
            "programArgsList": self._program_args(session_id, run_id, kafka),
        }
        if savepoint_path:
            request["savepointPath"] = savepoint_path
        response = self._request_sync(f"/jars/{jar_id}/run", request)
        job_id = response["jobid"]
        deadline = monotonic() + int(self.settings.get("job_start_timeout_ms", 90000)) / 1000
        try:
            while monotonic() < deadline:
                state = self._request_sync(f"/jobs/{job_id}").get("state")
                if state in {"FAILED", "CANCELED", "FINISHED"}:
                    raise RuntimeError(f"Flink 回放作业启动失败，状态为 {state}")
                if state == "RUNNING":
                    checkpoints = self._request_sync(f"/jobs/{job_id}/checkpoints")
                    if checkpoints.get("latest", {}).get("completed"):
                        return job_id
                sleep(0.25)
            raise TimeoutError("等待 Flink 作业及首个检查点就绪超时")
        except Exception:
            self._cancel_sync(job_id)
            raise

    def _stop_sync(self, job_id: str) -> str | None:
        state = self._request_sync(f"/jobs/{job_id}").get("state")
        if state in {"CANCELED", "FAILED", "FINISHED"}:
            return None
        response = self._request_sync(f"/jobs/{job_id}/stop", {
            "drain": False,
            "targetDirectory": self.settings["checkpoint_dir"],
        })
        trigger_id = response["request-id"]
        deadline = monotonic() + int(self.settings.get("job_stop_timeout_ms", 60000)) / 1000
        while monotonic() < deadline:
            result = self._request_sync(f"/jobs/{job_id}/savepoints/{trigger_id}")
            if result.get("status", {}).get("id") == "COMPLETED":
                return result.get("operation", {}).get("location")
            sleep(0.25)
        raise TimeoutError("等待 Flink Savepoint 停止超时")

    def _final_checkpoint_sync(self, job_id: str) -> None:
        state = self._request_sync(f"/jobs/{job_id}").get("state")
        if state in {"CANCELED", "FAILED", "FINISHED"}:
            return
        response = self._request_sync(f"/jobs/{job_id}/checkpoints", {}, "POST")
        trigger_id = response.get("request-id")
        if not trigger_id:
            raise RuntimeError("Flink 最终 Checkpoint 未返回 trigger id")
        deadline = monotonic() + int(self.settings.get("job_stop_timeout_ms", 60000)) / 1000
        while monotonic() < deadline:
            result = self._request_sync(f"/jobs/{job_id}/checkpoints/{trigger_id}")
            status = result.get("status")
            status_id = status.get("id") if isinstance(status, dict) else status
            if status_id == "COMPLETED":
                return
            if status_id == "FAILED":
                raise RuntimeError("Flink 最终 Checkpoint 失败")
            sleep(0.25)
        raise TimeoutError("等待 Flink 最终 Checkpoint 超时")

    async def start(self, session_id: str, run_id: str, kafka: dict[str, Any], savepoint_path: str | None = None) -> str:
        return await asyncio.to_thread(self._start_sync, session_id, run_id, kafka, savepoint_path)

    async def stop(self, job_id: str) -> str | None:
        return await asyncio.to_thread(self._stop_sync, job_id)

    async def final_checkpoint(self, job_id: str) -> None:
        await asyncio.to_thread(self._final_checkpoint_sync, job_id)

    async def stop_stale(self, session_id: str, run_id: str) -> list[dict[str, Any]]:
        return await asyncio.to_thread(self._stop_stale_sync, session_id, run_id)

    async def ensure_running(self, job_id: str) -> None:
        details = await asyncio.to_thread(self._request_sync, f"/jobs/{job_id}")
        state = details.get("state")
        if state != "RUNNING":
            raise RuntimeError(f"Flink 回放作业已停止，状态为 {state}")

    async def request_output_checkpoint(self, job_id: str) -> None:
        # A trigger is only a hint. The read_committed consumer still waits
        # for actual window output, even if this checkpoint misses the window.
        try:
            await asyncio.to_thread(self._request_sync, f"/jobs/{job_id}/checkpoints", {}, "POST")
        except (RuntimeError, OSError, json.JSONDecodeError):
            logging.getLogger(__name__).warning("flink_output_checkpoint_unavailable job_id=%s", job_id)


class FlinkReplayPipeline(KafkaReplayPipeline):
    def __init__(self, session_id: str, dates, catalog, settings: dict[str, Any], flink_settings: dict[str, Any]):
        super().__init__(session_id, dates, catalog, settings)
        self.jobs = FlinkJobManager(flink_settings)
        self.flink_job_id: str | None = None
        self.savepoint_path: str | None = None
        self.output_checkpoint_requested = False
        self.shadow: ReplayFeatureShadow | None = None
        self.stats["stale_jobs_stopped"] = 0
        self.timing.update({"stale_job_stop_ms": 0.0, "job_start_ms": 0.0, "job_stop_ms": 0.0})

    def _input_value(self, event) -> bytes:
        if self.shadow is None:
            return super()._input_value(event)
        data = event.to_dict()
        try:
            self.shadow.attach(event, data["payload"])
        except (TypeError, ValueError, KeyError, OverflowError):
            self.shadow.supported = False
            return super()._input_value(event)
        raw = json.dumps(data, ensure_ascii=False).encode("utf-8")
        return raw if len(raw) < 900_000 else super()._input_value(event)

    def compare_shadow(self, batch, result) -> dict:
        # Use the exact committed message selected by next(), including buffered dates.
        message = self.pending[batch.event_id]
        actual = json.loads(message.value).get("shadow_features")
        return self.shadow.compare(result.features, actual, result.event_time)

    def committed_features(self, batch):
        raw = json.loads(self.pending[batch.event_id].value)
        if (raw.get("run_id") != self.run_id or raw.get("session_id") != self.session_id
                or raw.get("event_time") != batch.event_date.isoformat()
                or raw.get("event_id") != f"{self.session_id}:{self.run_id}:{batch.event_date.isoformat()}"):
            return None
        return raw.get("shadow_features")

    async def prepare_job(self) -> None:
        cleanup_started = monotonic()
        stopped = await self.jobs.stop_stale(self.session_id, self.run_id)
        self.stats["stale_jobs_stopped"] = len(stopped)
        self.timing["stale_job_stop_ms"] = (monotonic() - cleanup_started) * 1000
        for item in stopped:
            if item["savepoint_path"]:
                self.savepoint_path = item["savepoint_path"]
        started = monotonic()
        self.flink_job_id = await self.jobs.start(self.session_id, self.run_id, self.settings, self.savepoint_path)
        self.timing["job_start_ms"] = (monotonic() - started) * 1000

    async def start(self) -> None:
        if not self.flink_job_id:
            await self.prepare_job()
        try:
            await super().start()
        except Exception:
            if self.flink_job_id:
                await self.jobs.stop(self.flink_job_id)
            raise

    async def _get_message(self) -> Any:
        while True:
            try:
                return await asyncio.wait_for(super()._get_message(), timeout=1)
            except TimeoutError:
                if self.flink_job_id:
                    await self.jobs.ensure_running(self.flink_job_id)
                    # At most once after end-of-input, on the first stalled read.
                    # Do not change periodic scheduling or the final barrier.
                    if (
                        not self.output_checkpoint_requested
                        and self.settings.get("emit_end_of_input")
                        and self.stats["produced_events"] == len(self.dates)
                        and not self.stats["consumed_events"]
                    ):
                        self.output_checkpoint_requested = True
                        await self.jobs.request_output_checkpoint(self.flink_job_id)

    async def _wait_for_input_commits(self) -> None:
        if not self.produced_next_offsets:
            return
        group_id = f"marketlens-flink-{self.run_id}"
        admin = AIOKafkaAdminClient(bootstrap_servers=self.settings["bootstrap_servers"])
        await admin.start()
        deadline = monotonic() + int(self.jobs.settings.get("job_stop_timeout_ms", 60000)) / 1000
        try:
            while monotonic() < deadline:
                committed = await admin.list_consumer_group_offsets(group_id)
                if all(
                    committed.get(partition) is not None and committed[partition].offset >= target
                    for partition, target in self.produced_next_offsets.items()
                ):
                    return
                await asyncio.sleep(0.25)
            raise TimeoutError("等待 Flink 输入消费组提交最终位点超时")
        finally:
            await admin.close()

    async def close(self) -> None:
        completed_input = (
            self.stats.get("produced_events", 0) >= len(self.dates)
            and self.stats.get("consumed_events", 0) >= len(self.dates)
        )
        try:
            await super().close()
        finally:
            if self.flink_job_id:
                try:
                    if completed_input:
                        await self.jobs.final_checkpoint(self.flink_job_id)
                        await self._wait_for_input_commits()
                finally:
                    started = monotonic()
                    self.savepoint_path = await self.jobs.stop(self.flink_job_id)
                    self.timing["job_stop_ms"] = (monotonic() - started) * 1000
