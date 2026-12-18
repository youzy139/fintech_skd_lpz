"""Reusable asynchronous rendezvous for the isolated spawn-based P4 driver."""
from __future__ import annotations

import asyncio


class PhaseBarrier:
    """One process per lane, one waiter per process, no process-owned locks.

    The coordinator assigns distinct lane numbers and aborts on a failed
    child sentinel. Each child binds its own local copy once. Only that
    child writes its single-byte arrival slot, and abort is a one-way flag.
    A killed writer cannot leave a lock held or an executor thread blocked.
    """

    def __init__(self, arrivals, aborted):
        self._arrivals = arrivals
        self._aborted = aborted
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

    async def wait(self) -> int:
        if self._lane is None:
            raise RuntimeError("bind the child barrier before waiting")
        if self.aborted:
            raise asyncio.BrokenBarrierError("lane barrier aborted")
        if self._waiting:
            self.abort()
            raise RuntimeError("concurrent wait on the same lane")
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


def make_barriers(ctx, count: int) -> tuple[PhaseBarrier, PhaseBarrier]:
    """Separate arrival counters for initial and restored phases, shared abort."""
    if type(count) is not int or count <= 0:
        raise ValueError("expected a positive lane count")
    aborted = ctx.RawValue("B", 0)
    return PhaseBarrier(ctx.RawArray("B", count), aborted), PhaseBarrier(ctx.RawArray("B", count), aborted)
