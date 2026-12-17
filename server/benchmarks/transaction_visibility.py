"""Isolated resident benchmark only. No reads of uncommitted records."""
from __future__ import annotations

import asyncio
import json
from time import monotonic, time_ns

from aiokafka import TopicPartition
from aiokafka.errors import KafkaError

from .realtime_features import distribution


def epoch_ms():
    return time_ns() / 1_000_000


def stages(event, history):
    """Match the next successful barrier, not the checkpoint nearest in wall time."""
    previous = event["previous_snapshot"]
    checkpoints = {item["id"]: item for item in history}
    pair = [checkpoints.get(i) for i in (previous, previous + 1)]
    if previous < 1 or any(not cp or cp["status"] != "COMPLETED" or cp["is_savepoint"] for cp in pair):
        raise ValueError("missing or ambiguous checkpoint history")
    checkpoint = pair[1]
    trigger = checkpoint["trigger_timestamp"]
    ack = checkpoint["latest_ack_timestamp"]
    window = event["window_emitted_ms"]
    start, end = event["feature_start_ms"], event["feature_end_ms"]
    if (event["watermark_ms"] < event["window_end"] - 1
            or not event["sent_ms"] <= event["eligible_ms"] <= window + 1
            or not window <= start <= end <= ack <= event["visible_ms"] + 1
            or trigger > ack or event["feature_ns"] < 0):
        raise ValueError("inconsistent watermark or stage clocks")
    # Trigger precedes barrier arrival. With a concurrent checkpoint the
    # trigger - feature_end delta may legitimately be negative, so retain it.
    return dict(checkpoint=checkpoint["id"], trigger_ms=trigger, last_ack_ms=ack,
                wait_input_ms=event["eligible_ms"] - event["sent_ms"],
                eligible_to_window_ms=window - event["eligible_ms"],
                window_to_operator_ms=start - window, operator_ms=event["feature_ns"] / 1e6,
                operator_to_trigger_ms=trigger - end, checkpoint_ms=ack - trigger,
                ack_to_read_ms=event["visible_ms"] - ack, input_to_read_ms=event["input_to_read_ms"])


async def observe_first(consumer, partition, expected, first, manager, job, hint, stats):
    """Use fetch metadata only. Never accept a checkpoint request as a usable result."""
    async with asyncio.TaskGroup() as tasks:
        while not first.done():
            try:
                high, stable = consumer.highwater(partition), consumer.last_stable_offset(partition)
            except (RuntimeError, ValueError, KeyError, KafkaError) as exc:
                stats["metadata_error"] = type(exc).__name__
                return
            if high is not None and stable is not None and high > stable >= 0:
                stats.setdefault("pending_seen_ms", epoch_ms())
                if high - stable >= expected:
                    stats.update(highwater=high, stable_offset=stable, batch_pending_ms=epoch_ms())
                    if hint:
                        stats["request_ms"] = epoch_ms()
                        tasks.create_task(request_checkpoint(manager, job, stats))
                    break
            await asyncio.wait((first,), timeout=0.01)


async def request_checkpoint(manager, job, stats):
    try:
        reply = await asyncio.to_thread(manager._request_sync, f"/jobs/{job}/checkpoints", {}, "POST")
        stats["request_accepted"] = bool(reply.get("request-id"))
    except (RuntimeError, OSError, json.JSONDecodeError) as exc:
        # Keep reading with the periodic checkpoint even if the optional POST failed.
        stats.update(request_accepted=False, error=type(exc).__name__)


class TransactionProbe:
    def __init__(self, manager, job, stats, hint, log):
        self.manager, self.job, self.stats, self.hint, self.log = manager, job, stats, hint, log
        self.events = []
        stats["first_batches"] = {}

    async def capture(self, consumer, lane, count):
        partition = TopicPartition(lane.output, 0)
        begin = lane.report["days"]
        rows = []

        async def collect():
            for _ in range(begin, count):
                message = await consumer.getone(partition)
                rows.append((message, monotonic(), epoch_ms()))

        # Timestamp the entire batch before any synchronous model verification.
        async with asyncio.TaskGroup() as group:
            reader = group.create_task(collect())
            if begin == 0:
                batch = self.stats["first_batches"][lane.run] = {}
                if self.hint is not None:
                    group.create_task(observe_first(consumer, partition, count, reader,
                                                    self.manager, self.job, self.hint, batch))
        for index, (message, received, visible) in enumerate(rows, begin):
            raw = json.loads(message.value)
            # These lanes have consecutive dates. The terminal control is
            # recorded at index DAYS and can close the final three windows.
            eligible = min(v for k, v in lane.sent_ms.items() if k >= min(index + 3, len(lane.events)))
            fields = {k: raw[k] for k in ("window_emitted_ms", "window_end", "watermark_ms", "feature_start_ms",
                                         "feature_end_ms", "feature_ns", "previous_snapshot")}
            event = dict(job=self.job, run=lane.run, index=index, offset=message.offset, sent_ms=lane.sent_ms[index],
                         eligible_ms=eligible, visible_ms=visible, input_to_read_ms=(received - lane.sent_at[index]) * 1000,
                         **fields)
            self.events.append(event)
            print(json.dumps(event), file=self.log, flush=True)
        return [(message, received) for message, received, _ in rows]

    async def summarize(self):
        info = await asyncio.to_thread(self.manager._request_sync, f"/jobs/{self.job}/checkpoints")
        self.stats["checkpoint_counts"] = info["counts"]
        self.stats["checkpoints"] = info["history"]
        if info["counts"]["failed"]:
            raise ValueError("checkpoint failed during probe")
        rows = []
        for event in self.events:
            timing = stages(event, info["history"])
            if event["index"] == 0:
                self.stats["first_batches"][event["run"]]["first"] = timing
            rows.append(timing)
        self.stats["days"] = len(rows)
        self.stats["stages_ms"] = {k: distribution([row[k] for row in rows]) for k in rows[0]
                                   if k not in ("checkpoint", "trigger_ms", "last_ack_ms")}
