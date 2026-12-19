"""Small, bounded adaptive batching policy for the isolated preview path."""
from __future__ import annotations

import asyncio
from collections.abc import Sequence
from dataclasses import dataclass
from math import isfinite
from time import perf_counter
from typing import TypeVar


ALLOWED_BATCH_SIZES = (1, 2, 4, 8)
P4_BATCH_SIZES = (*ALLOWED_BATCH_SIZES, 16, 32)
DEFAULT_MAX_WAIT_MS = 0.0
T = TypeVar("T")


@dataclass(frozen=True)
class AdaptiveBatchPolicy:
    """Calculate immediately when idle and batch only a short burst.

    ``max_batch_size`` is capped at eight to keep model memory bounded.  The
    default drains only ready items. A positive budget enables experimental
    waiting after a second item is already queued. Timer resolution and loop
    scheduling may cause the measured wait to exceed that budget.
    """

    max_batch_size: int = 8
    max_wait_ms: float = DEFAULT_MAX_WAIT_MS
    allowed_sizes = ALLOWED_BATCH_SIZES

    def __post_init__(self) -> None:
        if type(self.max_batch_size) is not int or self.max_batch_size not in self.allowed_sizes:
            raise ValueError(f"max batch size must be one of {self.allowed_sizes}")
        if (type(self.max_wait_ms) not in (int, float) or self.max_wait_ms < 0
                or not isfinite(self.max_wait_ms)):
            raise ValueError("max wait must be finite and non-negative")

    @property
    def max_wait_seconds(self) -> float:
        return float(self.max_wait_ms) / 1000

    def strategy(self, queued: int) -> str:
        if type(queued) is not int or queued < 0:
            raise ValueError("queued must be a non-negative integer")
        return "direct" if queued == 0 or self.max_batch_size == 1 else "burst"


@dataclass(frozen=True)
class P4BatchPolicy(AdaptiveBatchPolicy):
    """Drain up to one full 32-row source inbox, using the same head deadline."""

    allowed_sizes = P4_BATCH_SIZES


def validate_p4_policy(config: dict) -> P4BatchPolicy:
    """Keep the live driver and offline proof on the same dispatch contract."""
    policy = P4BatchPolicy(config.get("limit", 8), config.get("max_wait_ms", 0))
    if policy.max_wait_ms > 10:
        raise ValueError("expected at most 10 ms model wait")
    if policy.max_batch_size > 8:
        merge = config.get("merge_rows", 0)
        if (config.get("isolation") != "process"
                or not all(config.get(k) is True for k in ("source_pipeline", "vector", "business_commit"))
                or type(merge) is not int or not policy.max_batch_size <= merge <= 64):
            raise ValueError("large model batches require isolated source, vector and business commit "
                             "with a Journal group at least as large as the batch")
    return policy


def choose_batch_size(queued: int, policy: AdaptiveBatchPolicy) -> tuple[int, str]:
    """How many to take, including the first item if the queue is empty."""
    if type(queued) is not int or queued < 0:
        raise ValueError("queued must be a non-negative integer")
    if policy.max_batch_size == 1:
        return 1, policy.strategy(0)
    if queued <= 1:
        return max(1, queued), policy.strategy(0)
    return min(queued, policy.max_batch_size), policy.strategy(queued - 1)


async def adaptive_group(
    pending: asyncio.Queue[tuple[T, float]],
    ready: Sequence[asyncio.Event] | None,
    start: int,
    total: int,
    policy: AdaptiveBatchPolicy,
) -> tuple[list[tuple[T, float]], float, str]:
    """Consume a contiguous ready prefix from a single-reader FIFO.

    Timestamps are perf_counter() readings from enqueue. Only the head can
    block on its mandatory source proof. A follower lacking proof stays in
    the queue. Use ready=None for inputs verified before enqueue.

    The returned wait measures optional collection only. Model backlog and
    proof waiting consume the same budget, even across multiple arrivals.
    The caller bounds the whole stream, including the head's proof wait.
    """
    if (type(start) is not int or type(total) is not int or not 0 <= start < total
            or (ready is not None and len(ready) < total)):
        raise ValueError("invalid stream range or readiness vector")
    if ready is not None:
        await ready[start].wait()
    first = await pending.get()
    group = [first]
    capacity = min(total - start, policy.max_batch_size)
    immediate, _ = choose_batch_size(min(capacity, 1 + pending.qsize()), policy)
    for index in range(1, immediate):
        if ready is not None and not ready[start + index].is_set():
            break
        group.append(pending.get_nowait())
    if len(group) == 1 or policy.max_wait_ms == 0:
        return group, 0.0, policy.strategy(len(group) - 1)

    deadline = first[1] + policy.max_wait_seconds
    waited = 0.0
    while len(group) < capacity:
        if ready is not None and not ready[start + len(group)].is_set():
            break
        if not pending.empty():
            group.append(pending.get_nowait())
            continue
        begin = perf_counter()
        if begin >= deadline:
            break
        try:
            async with asyncio.timeout(deadline - begin):
                group.append(await pending.get())
        except TimeoutError:
            break
        finally:
            waited += perf_counter() - begin
    return group, waited * 1000, "burst"
