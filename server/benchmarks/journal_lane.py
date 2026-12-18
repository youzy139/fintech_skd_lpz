"""One bounded, ordered execution lane per isolated Journal."""
from __future__ import annotations

import asyncio
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
from time import perf_counter
from typing import Callable, TypeVar


T = TypeVar("T")


class JournalLane:
    """At most one submitted operation. Other callers wait outside the executor.

    Cancellation before admission drops the call. After submission, wait for
    the write to finish before allowing the caller to release or close SQLite.
    """

    capacity = 32  # Includes the active call.
    read_capacity = capacity - 4

    def __init__(self, enabled: bool, *, on_close: Callable[[], None] | None = None):
        if type(enabled) is not bool:
            raise TypeError("enabled must be a boolean")
        if on_close is not None and not callable(on_close):
            raise TypeError("on_close must be callable")
        self.enabled = enabled
        self._on_close = on_close
        self._executor = None
        self._loop = None
        self._used = False
        self._idle = asyncio.Event()
        self._idle.set()
        self._waiting: OrderedDict[asyncio.Future, None] = OrderedDict()
        self._admitted = 0
        self._readers = 0

    async def __aenter__(self) -> JournalLane:
        if self._used:
            raise RuntimeError("journal lane cannot be reused")
        self._used = True
        self._loop = asyncio.get_running_loop()
        if self.enabled:
            self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="preview-journal")
        return self

    async def __aexit__(self, *exc):
        self._loop = None
        # Wake queued callers promptly, even if the active write is still blocked.
        for waiter in self._waiting:
            if not waiter.done():
                waiter.set_result(False)
        self._waiting.clear()
        cancelled = None
        while not self._idle.is_set():
            try:
                await self._idle.wait()
            except asyncio.CancelledError as error:
                cancelled = error
        try:
            if self._on_close is not None:
                await self._invoke(self._on_close)
        finally:
            if self._executor is not None:
                self._executor.shutdown(wait=True)
        if cancelled is not None:
            raise cancelled

    async def _invoke(self, fn):
        if self._executor is None:
            return fn()
        work = asyncio.get_running_loop().run_in_executor(self._executor, fn)
        try:
            return await asyncio.shield(work)
        except asyncio.CancelledError as cancelled:
            # A second cancellation must not let cleanup race the worker.
            while not work.done():
                try:
                    await asyncio.wait([work])
                except asyncio.CancelledError:
                    continue
            if not work.cancelled():
                raise cancelled from work.exception()
            raise

    def _release(self):
        while self._waiting:
            waiter, _ = self._waiting.popitem(last=False)
            if not waiter.done():
                waiter.set_result(True)
                return
        self._idle.set()

    async def _acquire(self, loop):
        if self._idle.is_set():
            self._idle.clear()
            return
        waiter = loop.create_future()
        self._waiting[waiter] = None
        try:
            granted = await waiter
        except asyncio.CancelledError:
            self._waiting.pop(waiter, None)
            if not waiter.cancelled() and waiter.result():
                self._release()  # Cancelled during handoff to this waiter.
            raise
        if not granted:
            raise RuntimeError("journal lane closing")

    async def call(self, fn: Callable[..., T], /, *args, **kwargs) -> T:
        result, _, _ = await self.timed(fn, *args, **kwargs)
        return result

    async def read(self, fn: Callable[..., T], /, *args, **kwargs) -> T:
        """Reserve four admission slots for writes and lease maintenance."""
        if asyncio.get_running_loop() is not self._loop:
            raise RuntimeError("journal lane must be open on the calling loop")
        if self._readers >= self.read_capacity:
            raise asyncio.QueueFull
        self._readers += 1
        try:
            return await self.call(fn, *args, **kwargs)
        finally:
            self._readers -= 1

    async def timed(self, fn: Callable[..., T], /, *args, **kwargs) -> tuple[T, float, float]:
        def invoke():
            start = perf_counter()
            result = fn(*args, **kwargs)
            return result, start, perf_counter()

        loop = asyncio.get_running_loop()
        if loop is not self._loop:
            raise RuntimeError("journal lane must be open on the calling loop")
        if self._admitted >= self.capacity:
            raise asyncio.QueueFull
        self._admitted += 1
        try:
            await self._acquire(loop)
            try:
                if self._loop is None:
                    raise RuntimeError("journal lane closing")
                return await self._invoke(invoke)
            finally:
                self._release()
        finally:
            self._admitted -= 1
