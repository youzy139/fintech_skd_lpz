"""Private per-burst model state for the isolated two-run benchmark."""
from __future__ import annotations

import asyncio
from copy import deepcopy
from dataclasses import dataclass, field
import json
from time import monotonic

from aiokafka import TopicPartition
from aiokafka.errors import KafkaError

from app.services.replay_feed import advance_checked
from market_core.domain.events import MarketDayEvent
from .realtime_features import verify_window


def calculate(engine, shadow, raw_bytes, expected):
    raw = json.loads(raw_bytes)
    verify_window(raw, expected)
    result, check = advance_checked(engine, MarketDayEvent.from_dict(raw).to_batch(), shadow, raw.get("shadow_features"))
    if check["source"] != "flink":
        raise ValueError("unexpected feature fallback")
    return result, check


@dataclass
class Prepared:
    committed: asyncio.Task
    run: str
    begin: int
    end: int
    original: tuple
    inputs: list = field(default_factory=list)
    rows: list = field(default_factory=list)
    reason: str = "incomplete"
    snapshot: tuple | None = None

    def promote(self, lane, captured):
        if self.reason != "ready" or not self.committed.done() or self.committed.cancelled():
            return False
        if self.committed.exception() or self.committed.result() is not captured:
            return False
        if (self.run != lane.run or self.begin != lane.report["days"]
                or self.original[0] is not lane.engine or self.original[1] is not lane.shadow):
            self.reason = "stale"
            return False
        if (len(captured) != self.end - self.begin
                or self.inputs != [message.value for message, _ in captured]):
            self.reason = "different_bytes"
            return False
        lane.engine, lane.shadow = self.snapshot
        self.reason = "confirmed"
        return True


def _compute(batch, events):
    engine, shadow = deepcopy(batch.original)
    for i, raw in enumerate(batch.inputs, batch.begin):
        result, check = calculate(engine, shadow, raw, events[i])
        batch.rows.append((result, check, monotonic()))
    batch.snapshot = engine, shadow
    batch.reason = "ready"


async def prepare(lane, consumer, count, committed):
    """The transactional reader wins if the extra topic is slow or unavailable."""
    batch = Prepared(committed, lane.run, lane.report["days"], count, (lane.engine, lane.shadow))
    partition = TopicPartition(lane.candidate, 0)

    async def collect():
        for _ in range(batch.begin, count):
            msg = await consumer.getone(partition)
            batch.inputs.append(msg.value)

    reader = asyncio.create_task(collect())
    try:
        done, _ = await asyncio.wait((committed, reader), return_when=asyncio.FIRST_COMPLETED)
        if committed in done:
            batch.reason = "committed_first"
        else:
            reader.result()
            # Bound the private fork to one burst. The event loop keeps fetching commits.
            await asyncio.to_thread(_compute, batch, lane.events)
    except (KafkaError, ValueError, TypeError, KeyError, ArithmeticError, RuntimeError, OSError) as exc:
        batch.reason = type(exc).__name__
    finally:
        reader.cancel()
        await asyncio.gather(reader, return_exceptions=True)
    return batch
