"""Optional, per-page timings for the private Nginx audit experiment.

The two sides of a page request share a lane process. The registry is scoped
to that one request. No diagnostic value travels over HTTP or authorizes a
receipt. Stage CPU is charged to the thread performing the work.
"""
from __future__ import annotations

from contextlib import contextmanager
import json
import os
from pathlib import Path
from threading import get_native_id, local
from time import perf_counter, process_time, thread_time


class PageTiming:
    def __init__(self):
        self.wall_ms = {}
        self.cpu_ms = {}

    @staticmethod
    def now():
        return perf_counter(), thread_time()

    def elapsed(self, name, start, *, exclude=None):
        for data, begin, end in zip((self.wall_ms, self.cpu_ms), start, self.now()):
            data[name] = data.get(name, 0.) + (end - begin) * 1000 - data.get(exclude, 0.)


@contextmanager
def timings(spec, role):
    """One exclusive file per role and lease. A truncated file is not proof."""
    if spec is None:
        yield None
        return
    root, run, epoch = spec
    path = Path(root) / f"{run}.{epoch}.audit-{role}.jsonl"
    with path.open("x", encoding="utf-8", buffering=1) as stream:
        def record(page, rows, count):
            item = dict(run=run, epoch=epoch, rows=rows, count=count, pid=os.getpid(),
                        tid=get_native_id(), at=perf_counter(), cpu_s=process_time(),
                        thread_s=thread_time(), wall_ms=page.wall_ms, cpu_ms=page.cpu_ms)
            stream.write(json.dumps(item, allow_nan=False, separators=(",", ":")) + "\n")

        yield record


_requests: dict[tuple[str, int], PageTiming] = {}
_service = local()


@contextmanager
def request_timing(run, after, page):
    key = (run, after)
    if _requests.setdefault(key, page) is not page:
        raise RuntimeError("overlapping audit page measurements")
    try:
        yield
    finally:
        del _requests[key]


def pending(run, after):
    return _requests.get((run, after))


@contextmanager
def database_timing(page):
    # Only the HTTP read() call is measured. Concurrent WS catch-up also
    # uses _rows(), so binding the timer by run alone would double count.
    _service.page = page
    start = page.now()
    try:
        yield
    finally:
        page.elapsed("sqlite_read", start, exclude="page_check")
        del _service.page


def checking():
    return getattr(_service, "page", None)
