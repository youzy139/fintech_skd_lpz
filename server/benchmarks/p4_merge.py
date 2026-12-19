"""Bounded grouping of already verified preview batches for one Journal writer."""
from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Mapping, Sequence
from math import isfinite
from time import perf_counter

from .adaptive_batch import P4_BATCH_SIZES


Batch = tuple[int, list[dict], float]


async def merged(
    queue: asyncio.Queue[Batch | None], max_rows: int, wait_ms: float,
    samples: Sequence[Mapping] | None = None, *, batch_limit: int = 8,
) -> AsyncIterator[list[Batch]]:
    """Yield consecutive whole batches without changing the model's batch limit.

    The first batch's verification time starts the budget, including time in
    the queue or held as lookahead during the previous commit. Standalone
    callers without samples start at dequeue. None ends the stream.
    Cancellation and errors abort it without flushing pending rows.
    The caller owns the transaction and only acknowledges after commit.
    """
    if type(max_rows) is not int or not 8 <= max_rows <= 64:
        raise ValueError("expected a Journal group limit of 8..64 rows")
    if type(batch_limit) is not int or batch_limit not in P4_BATCH_SIZES or batch_limit > max_rows:
        raise ValueError("invalid model batch limit for Journal group")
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
                or not isinstance(facts, list) or not 1 <= len(facts) <= batch_limit
                or type(computed) not in (int, float) or not isfinite(computed)):
            raise ValueError("invalid or noncontiguous model batch")
        expected = first + len(facts)
        if rows + len(facts) > max_rows:
            yield group
            group, rows = [], 0
        if not group:
            deadline = taken + budget
            if budget and samples is not None:
                checked = samples[first]["checked"]
                # Translate elapsed time, not absolute timestamps: the event
                # loop and the sample clock need not share an epoch.
                now = clock()
                observed = perf_counter()
                if type(checked) not in (int, float) or not isfinite(checked) or checked > observed:
                    raise ValueError("invalid batch verification time")
                deadline = min(deadline, now + budget - (observed - checked))
        group.append(batch)
        rows += len(facts)
