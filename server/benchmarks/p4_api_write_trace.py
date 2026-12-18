"""Optional per-write timing for the synthetic loopback benchmark child only."""
from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from time import perf_counter_ns
from unittest.mock import patch

from app.core.auth import AuthStore


@dataclass
class WriteTrace:
    start: int
    times: dict[str, int] = field(default_factory=dict)

    def mark(self, key):
        if key in self.times:
            raise ValueError("duplicate workspace span")
        self.times[key] = perf_counter_ns()

    def result(self):
        order = ("save", "connecting", "connected", "upsert", "read", "closing", "closed", "returned")
        names = ("before_save", "prepare", "open", "upsert", "select", "fetch", "commit_close", "return")
        if tuple(self.times) != order:
            raise ValueError("incomplete workspace trace")
        points = [self.start, *self.times.values()]
        return {name: (b - a) / 1e6 for name, a, b in zip(names, points[:-1], points[1:], strict=True)}


# AnyIO propagates the ASGI context into endpoint threads. Only a workspace
# save activates the connection wrapper, so auth database reads are unaffected.
current: ContextVar[WriteTrace | None] = ContextVar("workspace_trace", default=None)
saving: ContextVar[bool] = ContextVar("saving", default=False)


class _WriteConnection:
    def __init__(self, db, trace):
        self.db, self.trace = db, trace

    def execute(self, statement, params):
        result = self.db.execute(statement, params)
        self.trace.mark("upsert" if statement.lstrip().upper().startswith("INSERT ") else "read")
        return result


@contextmanager
def instrument_writes():
    """Wrap the actual AuthStore path without modifying its SQL, transaction or timeout."""
    original_save, original_connect = AuthStore.save_research_workspace, AuthStore.connect

    def save(store, *args, **kwargs):
        trace = current.get()
        if trace is None:
            return original_save(store, *args, **kwargs)
        trace.mark("save")
        token = saving.set(True)
        try:
            result = original_save(store, *args, **kwargs)
            trace.mark("returned")
            return result
        finally:
            saving.reset(token)

    @contextmanager
    def connect(store):
        trace = current.get()
        if not saving.get() or trace is None:
            with original_connect(store) as db:
                yield db
            return
        trace.mark("connecting")
        with original_connect(store) as db:
            trace.mark("connected")
            yield _WriteConnection(db, trace)
            trace.mark("closing")
        trace.mark("closed")

    with patch.object(AuthStore, "connect", connect), patch.object(AuthStore, "save_research_workspace", save):
        yield
