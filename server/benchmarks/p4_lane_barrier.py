"""Reusable asynchronous rendezvous for the isolated spawn-based P4 driver."""
from __future__ import annotations

import asyncio
from math import isfinite


class PhaseBarrier:
    """One process per lane, one waiter per process, no process-owned locks.

    The coordinator assigns distinct lane numbers and aborts on a failed
    child sentinel. Each child binds its own local copy once. Only that
    child writes its arrival slot and one-shot timestamp. Abort is a one-way flag.
    A killed writer cannot leave a lock held or an executor thread blocked.
    """

    def __init__(self, arrivals, aborted, starts):
        self._arrivals = arrivals
        self._aborted = aborted
        self._starts = starts
        self._lane = None
        self._waiting = False

    def bind(self, lane: int) -> PhaseBarrier:
        if self._lane is not None:
            raise RuntimeError("barrier already bound")
        if type(lane) is not int or not 0 <= lane < len(self._arrivals):
            raise ValueError("invalid barrier lane")
        self._lane = lane
        return self

    @property
    def aborted(self) -> bool:
        return bool(self._aborted.value)

    def abort(self) -> None:
        self._aborted.value = 1

    def _check_waiter(self) -> None:
        if self._lane is None:
            raise RuntimeError("bind the child barrier before waiting")
        if self.aborted:
            raise asyncio.BrokenBarrierError("lane barrier aborted")
        if self._waiting:
            self.abort()
            raise RuntimeError("concurrent wait on the same lane")

    async def start_time(self, now: float) -> float:
        """Anchor the send schedule to the latest arrival, before polling delay."""
        self._check_waiter()
        try:
            if self._starts[self._lane] != -1.0:
                raise RuntimeError("phase start time already set")
            if type(now) not in (int, float) or not isfinite(now) or now < 0:
                raise ValueError("invalid phase start time")
            # Publish before arrival. No lane ever overwrites its timestamp,
            # even when it reaches the next rendezvous before peers return.
            self._starts[self._lane] = now
            await self.wait()
            if min(self._starts) < 0:
                raise RuntimeError("missing phase start time")
            return max(self._starts)
        except BaseException:
            self.abort()
            raise

    async def wait(self) -> int:
        self._check_waiter()
        self._waiting = True
        try:
            # Before we arrive, every peer has reached at least our previous
            # generation. Until we leave, peers can get at most one ahead.
            # Three distinct values therefore separate late, current and
            # early arrivals, without a reset race or a counter overflow.
            previous = self._arrivals[self._lane]
            self._arrivals[self._lane] = (previous + 1) % 3
            while previous in self._arrivals:
                if self.aborted:
                    raise asyncio.BrokenBarrierError("lane barrier aborted")
                await asyncio.sleep(0.001)
            if self.aborted:
                raise asyncio.BrokenBarrierError("lane barrier aborted")
            return self._lane
        except BaseException:
            self.abort()
            raise
        finally:
            self._waiting = False


def make_barriers(ctx, count: int, *, deployment=False, diagnostic=False) -> tuple[PhaseBarrier, ...]:
    """Separate counters and clocks for initial and restored phases, shared abort."""
    if type(count) is not int or count <= 0:
        raise ValueError("expected a positive lane count")
    aborted = ctx.RawValue("B", 0)

    def phase():
        return PhaseBarrier(ctx.RawArray("B", count), aborted, ctx.RawArray("d", [-1.0] * count))

    return tuple(phase() for _ in range((4 if deployment else 2) + int(diagnostic)))
