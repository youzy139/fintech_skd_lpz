"""One bounded checkpoint coordinator per isolated two-lane Flink job."""
from __future__ import annotations

import asyncio
from time import monotonic

from aiokafka.errors import KafkaError

from .transaction_visibility import epoch_ms


class DeliveryCoordinator:
    """Fetch metadata can prompt a checkpoint. Only the readers confirm delivery."""

    MAX_REQUESTS = 4
    MIN_INTERVAL = 1.0
    SOFT_TIMEOUT = 2.5

    def __init__(self, manager, job, stats, *, first_only=False):
        self.manager = manager
        self.path = f"/jobs/{job}/checkpoints"
        self.lock = asyncio.Lock()
        self.next_request = 0.0
        self.used = set()
        self.first_only = first_only
        self.active = None
        self.stats = stats["delivery"] = dict(attempts=0, batches=[], disabled=False)

    async def drain(self):
        """Never cancel a to_thread POST. Wait for its real return before closing the job."""
        if self.active is not None:
            started = monotonic()
            try:
                await asyncio.shield(self.active)
            except asyncio.CancelledError:
                await asyncio.shield(self.active)
                raise
            finally:
                if self.active.done():
                    self.active = None
                self.stats["drain_ms"] = (monotonic() - started) * 1000

    async def _request(self, record):
        def disable():
            record["soft_timeout"] = True
            self.stats["disabled"] = True

        timer = asyncio.get_running_loop().call_later(self.SOFT_TIMEOUT, disable)
        try:
            reply = await asyncio.to_thread(self.manager._request_sync, self.path, {}, "POST")
            trigger = reply.get("request-id")
            if not trigger:
                raise ValueError("missing trigger")
            record["trigger"] = trigger
            deadline = monotonic() + 15
            while True:
                result = await asyncio.to_thread(self.manager._request_sync, f"{self.path}/{trigger}")
                state = result.get("status")
                if isinstance(state, dict):
                    state = state.get("id")
                if state == "COMPLETED" and not (result.get("operation") or {}).get("failure-cause"):
                    record.update(outcome="checkpoint_completed", confirmed_ms=epoch_ms())
                    return
                if state != "IN_PROGRESS" or monotonic() >= deadline:
                    raise ValueError("checkpoint not confirmed")
                await asyncio.sleep(0.05)
        except (RuntimeError, OSError, ValueError, AttributeError) as exc:
            self.stats["disabled"] = True
            record.update(outcome="unconfirmed", error=type(exc).__name__)
        finally:
            timer.cancel()

    async def observe(self, consumer, batch, readers):
        """Each partition maps to (reader task, expected count) for this burst."""
        record = dict(batch=batch, started_ms=epoch_ms(), partitions=len(readers))
        self.stats["batches"].append(record)
        if (self.lock.locked() or self.stats["disabled"] or batch in self.used or len(self.used) >= self.MAX_REQUESTS
                or self.first_only and not batch.startswith("first-")):
            record["outcome"] = "periodic"
            return
        async with self.lock:
            while True:
                pending = {p: n for p, (task, n) in readers.items() if not task.done()}
                if not pending:
                    record["outcome"] = "read_without_request"
                    return
                signals = {}
                for part, count in pending.items():
                    try:
                        high, stable = consumer.highwater(part), consumer.last_stable_offset(part)
                    except (RuntimeError, ValueError, KeyError, KafkaError) as exc:
                        record.update(outcome="periodic", error=type(exc).__name__)
                        return
                    if high is not None and stable is not None and high > stable >= 0 and high - stable >= count:
                        signals[part.topic] = [high, stable]
                if self.stats["disabled"]:
                    record["outcome"] = "periodic"
                    return
                busy = self.active is not None and not self.active.done()
                if not busy and len(signals) == len(pending) and monotonic() >= self.next_request:
                    break
                await asyncio.wait([readers[p][0] for p in pending], timeout=0.01 if self.first_only else 0.02,
                                   return_when=asyncio.FIRST_COMPLETED)
            self.used.add(batch)
            self.stats["attempts"] += 1
            self.next_request = monotonic() + (0 if self.first_only else self.MIN_INTERVAL)
            record.update(signals=signals, requested_ms=epoch_ms())
            # Owned by the job, not the lifetime of any individual reader.
            self.active = asyncio.create_task(self._request(record))
