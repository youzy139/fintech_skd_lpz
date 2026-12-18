"""Bounded grouping of already verified preview batches for one Journal writer."""
from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from math import isfinite


Batch = tuple[int, list[dict], float]


async def merged(
    queue: asyncio.Queue[Batch | None], max_rows: int, wait_ms: float,
) -> AsyncIterator[list[Batch]]:
    """Yield consecutive whole batches without changing the model's batch limit.

    A single reader takes at most one lookahead batch. Its budget starts when
    taken, even if the previous group still needs a durable commit. None ends
    the stream. Cancellation and errors abort it without flushing pending rows.
    The caller owns the transaction and only acknowledges after commit.
    """
    if type(max_rows) is not int or not 8 <= max_rows <= 64:
        raise ValueError("expected a Journal group limit of 8..64 rows")
    if type(wait_ms) not in (int, float) or wait_ms < 0 or not isfinite(wait_ms):
        raise ValueError("expected a finite non-negative wait")

    clock = asyncio.get_running_loop().time
    budget = wait_ms / 1000
    expected = None
    group = []
    rows = 0
    deadline = 0.0
    while True:
        if group and (rows == max_rows or (queue.empty() and clock() >= deadline)):
            yield group
            group, rows = [], 0
            continue
        if group and queue.empty():
            timer = asyncio.timeout_at(deadline)
            try:
                async with timer:
                    batch = await queue.get()
            except TimeoutError:
                if not timer.expired():
                    raise
                yield group
                group, rows = [], 0
                continue
        else:
            batch = await queue.get()

        if batch is None:
            if group:
                yield group
            return
        taken = clock()
        if not isinstance(batch, tuple) or len(batch) != 3:
            raise ValueError("expected a model batch")
        first, facts, computed = batch
        if (type(first) is not int or first < 0 or (expected is not None and first != expected)
                or not isinstance(facts, list) or not 1 <= len(facts) <= 8
                or type(computed) not in (int, float) or not isfinite(computed)):
            raise ValueError("invalid or noncontiguous model batch")
        expected = first + len(facts)
        if rows + len(facts) > max_rows:
            yield group
            group, rows = [], 0
        if not group:
            deadline = taken + budget
        group.append(batch)
        rows += len(facts)
