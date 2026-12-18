"""A single verified source producer and one model consumer, counted in rows."""
from __future__ import annotations

import asyncio
from collections import deque


class ModelInbox:
    """Admit an ACK range atomically. No background task or per-row wakeup."""

    def __init__(self):
        self.maxsize = 32
        self.items = deque()
        self.has_data = asyncio.Event()
        self.has_space = asyncio.Event()

    def empty(self):
        return not self.items

    def qsize(self):
        return len(self.items)

    async def put_group(self, rows):
        if not 1 <= len(rows) <= self.maxsize:
            raise ValueError("invalid source range")
        while len(self.items) + len(rows) > self.maxsize:
            self.has_space.clear()
            await self.has_space.wait()
        self.items.extend(rows)
        self.has_data.set()

    async def get(self):
        while not self.items:
            self.has_data.clear()
            await self.has_data.wait()
        return self.get_nowait()

    def get_nowait(self):
        if not self.items:
            raise asyncio.QueueEmpty
        self.has_space.set()
        return self.items.popleft()
