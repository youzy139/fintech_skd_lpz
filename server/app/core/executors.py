from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from threading import Lock

from app.core.config import thread_pool_size_from_env

_POOLS: dict[str, ThreadPoolExecutor] = {}
_LOCK = Lock()


def bounded_executor(name: str) -> ThreadPoolExecutor:
    """Separate bounded pools keep short auth/limiter work from queueing behind proxy calls."""
    with _LOCK:
        pool = _POOLS.get(name)
        if pool is None:
            size = max(16, min(64, thread_pool_size_from_env()))
            if name == "proxy":
                size = max(32, size)
            pool = _POOLS[name] = ThreadPoolExecutor(max_workers=size, thread_name_prefix=f"marketlens-{name}")
        return pool
