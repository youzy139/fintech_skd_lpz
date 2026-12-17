from __future__ import annotations

import asyncio
import json
from datetime import date
from time import monotonic
from typing import Any
from uuid import uuid4

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from aiokafka.errors import KafkaError

from market_core.domain.events import MarketDayEvent
from market_core.domain.replay import ReplayDayInput


class KafkaReplayPipeline:
    def __init__(
        self, session_id: str, dates: tuple[date, ...], catalog, settings: dict[str, Any],
        *, fresh_run: bool = False,
    ):
        self.session_id = session_id
        self.run_id = uuid4().hex
        self.fresh_run = fresh_run
        self.dates = dates
        self.catalog = catalog
        self.settings = settings
        self.producer: AIOKafkaProducer | None = None
        self.consumer: AIOKafkaConsumer | None = None
        self.buffered: dict[date, tuple[ReplayDayInput, Any]] = {}
        self.pending: dict[str, Any] = {}
        self.processed_ids: set[str] = set()
        self.processed_offsets: set[tuple[TopicPartition, int]] = set()
        self.next_offsets: dict[TopicPartition, int] = {}
        self.produced_next_offsets: dict[TopicPartition, int] = {}
        self.stats = {"produced_events": 0, "consumed_events": 0, "duplicate_events": 0, "retry_count": 0, "commit_count": 0}
        self.timing = {"consumer_start_ms": 0.0, "producer_start_ms": 0.0, "production_ms": 0.0, "control_ms": 0.0, "consumer_wait_ms": 0.0, "commit_ms": 0.0}

    def _record_produced(self, metadata: Any) -> None:
        if metadata is None:
            return
        partition = TopicPartition(metadata.topic, metadata.partition)
        # Only a new direct Kafka run has no earlier deliveries of its own.
        # Seek to the first acknowledged record, never past it. Recovery and
        # Flink's separate output topic retain their broker-selected positions.
        if (
            self.fresh_run and metadata.topic == self.settings["topic"]
            and partition not in self.produced_next_offsets
            and partition in self.consumer.assignment()
        ):
            self.consumer.seek(partition, metadata.offset)
        next_offset = int(metadata.offset) + 1
        self.produced_next_offsets[partition] = max(self.produced_next_offsets.get(partition, 0), next_offset)

    def _input_value(self, event: MarketDayEvent) -> bytes:
        return json.dumps(event.to_dict(), ensure_ascii=False).encode("utf-8")

    async def start(self) -> None:
        if not self.settings.get("enabled", False):
            raise RuntimeError("Kafka 事件通道尚未启用")
        self.consumer = AIOKafkaConsumer(
            self.settings["topic"],
            bootstrap_servers=self.settings["bootstrap_servers"],
            group_id=f"marketlens-{self.session_id}-{self.run_id}",
            client_id=f"marketlens-replay-{self.session_id}",
            auto_offset_reset="earliest",
            enable_auto_commit=False,
            isolation_level="read_committed" if self.settings.get("read_committed") else "read_uncommitted",
        )
        self.producer = AIOKafkaProducer(
            bootstrap_servers=self.settings["bootstrap_servers"],
            client_id=f"marketlens-producer-{self.session_id}",
            acks="all",
            enable_idempotence=True,
            retry_backoff_ms=self.settings.get("retry_backoff_ms", 200),
        )
        consumer_started = monotonic()
        await self.consumer.start()
        self.timing["consumer_start_ms"] = (monotonic() - consumer_started) * 1000
        producer_started = monotonic()
        await self.producer.start()
        self.timing["producer_start_ms"] = (monotonic() - producer_started) * 1000
        production_started = monotonic()
        for event_date in self.dates:
            event = MarketDayEvent.from_batch(self.session_id, self.run_id, self.catalog.read(event_date))
            metadata = await self.producer.send_and_wait(
                self.settings.get("produce_topic", self.settings["topic"]),
                key=event.event_date.isoformat().encode("utf-8"),
                value=self._input_value(event),
            )
            self._record_produced(metadata)
            self.stats["produced_events"] += 1
        self.timing["production_ms"] = (monotonic() - production_started) * 1000
        if self.settings.get("emit_end_of_input"):
            control_started = monotonic()
            control = MarketDayEvent.end_of_input(self.session_id, self.run_id, self.dates[-1])
            metadata = await self.producer.send_and_wait(
                self.settings.get("produce_topic", self.settings["topic"]),
                key=control.event_date.isoformat().encode("utf-8"),
                value=json.dumps(control.to_dict(), ensure_ascii=False).encode("utf-8"),
            )
            self._record_produced(metadata)
            self.timing["control_ms"] = (monotonic() - control_started) * 1000

    async def _commit_message(self, message: Any) -> None:
        partition = TopicPartition(message.topic, message.partition)
        self.next_offsets.setdefault(partition, message.offset)
        self.processed_offsets.add((partition, message.offset))
        # Transaction control records and aborted batches consume offsets without
        # being delivered to this application. Only an earlier delivered market
        # message still pending or buffered may block a later commit; Kafka's
        # partition ordering guarantees that no older data record is unseen.
        waiting = [
            item.offset for item in (*self.pending.values(), *(value[1] for value in self.buffered.values()))
            if TopicPartition(item.topic, item.partition) == partition
        ]
        barrier = min(waiting, default=None)
        acknowledged = [
            offset for item_partition, offset in self.processed_offsets
            if item_partition == partition and (barrier is None or offset < barrier)
        ]
        if acknowledged:
            next_offset = max(acknowledged) + 1
            if next_offset > self.next_offsets[partition]:
                commit_started = monotonic()
                await self.consumer.commit({partition: next_offset})
                self.timing["commit_ms"] += (monotonic() - commit_started) * 1000
                self.next_offsets[partition] = next_offset
                self.stats["commit_count"] += 1
            self.processed_offsets = {
                item for item in self.processed_offsets
                if item[0] != partition or item[1] >= next_offset
            }

    async def _get_message(self) -> Any:
        max_retries = self.settings.get("consumer_max_retries", 3)
        for attempt in range(max_retries + 1):
            wait_started = monotonic()
            try:
                return await self.consumer.getone()
            except KafkaError as error:
                if attempt == max_retries:
                    raise RuntimeError("Kafka 消费在重试后仍然失败") from error
                self.stats["retry_count"] += 1
                await asyncio.sleep(self.settings.get("retry_backoff_ms", 200) / 1000 * (attempt + 1))
            finally:
                self.timing["consumer_wait_ms"] += (monotonic() - wait_started) * 1000

    async def next(self, expected_date: date) -> ReplayDayInput:
        if expected_date in self.buffered:
            batch, message = self.buffered.pop(expected_date)
            self.pending[batch.event_id] = message
            return batch
        while True:
            message = await self._get_message()
            partition = TopicPartition(message.topic, message.partition)
            self.next_offsets.setdefault(partition, message.offset)
            event = MarketDayEvent.from_dict(json.loads(message.value.decode("utf-8")))
            if event.session_id != self.session_id or event.run_id != self.run_id:
                await self._commit_message(message)
                continue
            self.stats["consumed_events"] += 1
            if event.event_id in self.processed_ids:
                self.stats["duplicate_events"] += 1
                await self._commit_message(message)
                continue
            if event.event_date not in self.dates:
                await self._commit_message(message)
                continue
            batch = event.to_batch()
            if event.event_date == expected_date:
                self.pending[event.event_id] = message
                return batch
            if event.event_date in self.buffered:
                raise ValueError(f"事件日期 {event.event_date} 存在不同的重复批次")
            self.buffered[event.event_date] = (batch, message)

    async def ack(self, batch: ReplayDayInput) -> None:
        if not batch.event_id or batch.event_id not in self.pending:
            raise RuntimeError("无法确认未知行情事件")
        message = self.pending.pop(batch.event_id)
        await self._commit_message(message)
        self.processed_ids.add(batch.event_id)

    async def close(self) -> None:
        if self.consumer:
            await self.consumer.stop()
        if self.producer:
            await self.producer.stop()
