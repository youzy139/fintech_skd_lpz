"""Single-run recovery fault probe, never a capacity or latency sample.

Use the isolated p4_realtime recovery command with --warmup --source-commit wake.
The Flink source uses manual assignment. A temporary subscribed member makes
the otherwise inactive group reject the source's generation-less commits.
"""
from __future__ import annotations

import asyncio
from time import time_ns
from urllib.parse import quote
from uuid import UUID

from aiokafka import AIOKafkaConsumer, TopicPartition

from . import p4_lane_process as lanes, p4_realtime as driver
from .p4_partitioned import BROKER, Partitioned


def options(argv=None):
    args = driver.options(argv)
    if not (args.restore and args.warmup and args.source_commit == "wake"
            and args.incremental_audit and not args.seal_pipeline):
        raise ValueError("expected an isolated wake recovery with warmup and incremental audit only")
    args.rebalance_probe = True
    return args


class Probe(Partitioned):
    async def open(self, stack, *, split=False):
        await super().open(stack, split=split)
        self._created = self.run

    async def _group(self, record, when):
        response, = await self.admin.describe_consumer_groups([self.input_group])
        (error, group, state, _, _, members, *_), = response.groups
        clients = [m[1] for m in members]
        record[when] = dict(at_ns=time_ns(), state=state, clients=clients, error=error)
        if error or group != self.input_group:
            raise RuntimeError("cannot verify probe group")
        if when in ("active", "held"):
            if state != "Stable" or clients != [record["client"]]:
                raise RuntimeError("invalid probe membership")
        elif state not in ("Dead", "Empty") or clients:
            raise RuntimeError("expected an inactive group")

    async def _status(self, path):
        return await asyncio.to_thread(self.manager._request_sync, f"/jobs/{self.job}" + path)

    async def _failures(self, vertex, subtask):
        path = f"/vertices/{vertex}/subtasks/{subtask}/metrics"
        ids = [m["id"] for m in await self._status(path)
               if m["id"].endswith("KafkaSourceReader.commitsFailed")]
        if not ids:
            return None  # Flink's REST metrics refresh is asynchronous.
        metric, = ids
        row, = await self._status(path + "?get=" + quote(metric, safe=""))
        if row["id"] != metric:
            raise ValueError("unexpected Flink counter")
        return int(row["value"])

    async def _checkpoint(self):
        snapshot = await self._status("/checkpoints")
        if snapshot["counts"]["failed"]:
            raise RuntimeError("checkpoint failure during group probe")
        return snapshot["latest"]["completed"]["id"]

    async def _observe(self, record, vertex):
        checkpoint = await self._checkpoint()
        offsets = await self.admin.list_consumer_group_offsets(self.input_group)
        vector = [offsets[tp].offset if tp in offsets else None for tp in self.inputs]
        sample = dict(at_ns=time_ns(), checkpoint=checkpoint, offsets=vector)
        record["samples"].append(sample)
        if set(offsets).difference(self.inputs) or any(v not in (None, -1, 0) for v in vector):
            raise RuntimeError("seed commit already visible during challenge")
        if vertex is not None:
            sample["failed_commits"] = await asyncio.gather(
                self._failures(vertex, 0), self._failures(vertex, 1))
        return sample

    async def _challenge(self, record):
        await self._group(record, "before")
        await self._observe(record, None)
        job = await self._status("")
        vertex, = [v["id"] for v in job["vertices"] if v["parallelism"] == 2
                   and "Partitioned incremental source" in v["name"]]
        member = AIOKafkaConsumer(self.topics["in"], bootstrap_servers=BROKER,
                                  group_id=self.input_group, client_id=record["client"],
                                  isolation_level="read_committed", enable_auto_commit=False,
                                  auto_offset_reset="latest")
        try:
            await member.start()
            if member.assignment() != set(self.inputs):
                raise RuntimeError("invalid probe partition assignment")
            member.pause(*self.inputs)
            await self._group(record, "active")
            first = await self._checkpoint()
            while True:
                sample = await self._observe(record, vertex)
                if (sample["checkpoint"] > first
                        and all(n is not None and n > 0 for n in sample["failed_commits"])):
                    await self._group(record, "held")
                    break
                await asyncio.sleep(.5)
        finally:
            record["leaving_ns"] = time_ns()
            await member.stop()
            record["stopped_ns"] = time_ns()
        await self._group(record, "after")

    async def wait_seed_commit(self, stage):
        parts = list(range(7))
        target = dict.fromkeys(parts, 1)
        topic = f"marketlens.rt.{self.run}.inc-partitioned-in"
        if (getattr(self, "_created", None) != self.run or UUID(self.run).version != 4
                or self.parts != parts or self.topics["in"] != topic
                or self.inputs != [TopicPartition(topic, p) for p in parts]
                or self.manager.settings.get("source_commit") != "wake"
                or stage.get("restored_rows") != 0 or stage.get("seed_prime_offsets") != target
                or self.targets != target or self.read != target or self.positions):
            raise ValueError("probe requires this run's fresh verified seeds")
        self._created = None
        record = stage["rebalance_probe"] = dict(group=self.input_group, topic=topic,
                                                 client="probe-" + self.run, samples=[])
        # Keep the original seed wait, timeout, polls and measurements running
        # throughout. An early successful group read invalidates the probe.
        async with asyncio.TaskGroup() as tasks:
            tasks.create_task(self._challenge(record))
            await super().wait_seed_commit(stage)
            if "stopped_ns" not in record:
                raise RuntimeError("seed barrier passed before member exit")
        record["recovered_checkpoint"] = await self._checkpoint()
        if record["recovered_checkpoint"] <= record["samples"][-1]["checkpoint"]:
            raise RuntimeError("seed offsets recovered without a later checkpoint")


def _worker(*args):
    original = driver.Partitioned
    try:
        driver.Partitioned = Probe
        lanes._worker(*args)
    finally:
        driver.Partitioned = original


def main():
    args = options()
    original = driver.options, lanes._worker
    try:
        driver.options = lambda: args
        lanes._worker = _worker  # The original driver starts new interpreters via spawn.
        driver.main()
    finally:
        driver.options, lanes._worker = original


if __name__ == "__main__":
    main()
