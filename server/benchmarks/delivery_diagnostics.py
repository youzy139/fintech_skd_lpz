"""Per-case delivery timing. Never pool monotonic timestamps across workers or cases."""
from __future__ import annotations

from math import isfinite

import numpy as np


_STAGES = (
    "offer_wait_ms", "queue_wait_ms", "outbox_read_ms", "kafka_ack_ms", "mark_ms",
    "inbox_ms", "commit_lock_ms", "mark_lock_ms", "inbox_lock_ms", "oldest_ms",
    "direct_ms", "committed_ms", "storage_ms", "applied_ms", "queued",
)
_CLOCKS = ("offered_at", "admitted_at", "started_at", "finished_at")


def _distribution(samples):
    p50, p95, p99 = np.percentile(samples, [50, 95, 99]).tolist()
    return dict(n=len(samples), p50=p50, p95=p95, p99=p99, max=max(samples))


def _window(start, end, arrivals, completions):
    duration = end - start
    # Zero elapsed time provides no rate estimate, including a single offer.
    return dict(duration_ms=duration * 1000, arrivals=arrivals, completions=completions,
                arrivals_per_s=arrivals / duration if duration else None,
                completions_per_s=completions / duration if duration else None)


def summarize(rows):
    """Summarize a single normal batch using its worker's monotonic seconds.

    Rates count actual offers and completed marks in inclusive windows, divided
    by wall duration. The tail excludes marks at the final offer. The separate
    service window includes idle gaps and excludes time before first service.
    """
    if not rows:
        raise ValueError("missing delivery rows")
    seen = set()
    samples = {key: [] for key in (*_STAGES, "service_ms", "model_to_direct_ms", "model_to_applied_ms",
                                   "commit_to_direct_ms", "commit_to_applied_ms")}
    for row in rows:
        key = row.get("run"), row.get("day")
        if not all(isinstance(part, str) and part for part in key) or key in seen:
            raise ValueError("missing or duplicate delivery identity")
        seen.add(key)
        for field in (*_STAGES, *_CLOCKS):
            value = row.get(field)
            if type(value) not in (int, float) or not isfinite(value) or value < 0:
                raise ValueError(f"invalid measurement: {field}")
        if type(row["queued"]) is not int:
            raise ValueError("invalid queue depth")
        offered, admitted, started, finished = (row[k] for k in _CLOCKS)
        if not offered <= admitted <= started <= finished:
            raise ValueError("inconsistent worker timestamps")
        for field in _STAGES:
            samples[field].append(row[field])
        samples["service_ms"].append((finished - started) * 1000)
        # storage_ms starts when the model finishes. Direct polling may see a
        # committed row just before the worker samples its post-commit clock.
        model_end = row["committed_ms"] - row["storage_ms"]
        if model_end < 0 or min(row["direct_ms"], row["applied_ms"]) < model_end:
            raise ValueError("invalid model completion time")
        for path in ("direct", "applied"):
            elapsed = row[f"{path}_ms"]
            samples[f"model_to_{path}_ms"].append(elapsed - model_end)
            samples[f"commit_to_{path}_ms"].append(elapsed - row["committed_ms"])

    n = len(rows)
    first = min(r["offered_at"] for r in rows)
    last = max(r["offered_at"] for r in rows)
    started = min(r["started_at"] for r in rows)
    finished = max(r["finished_at"] for r in rows)
    marked = sum(r["finished_at"] <= last for r in rows)
    rates = dict(
        production=_window(first, last, n, marked),
        service=_window(started, finished, sum(r["offered_at"] >= started for r in rows), n),
        tail=_window(last, finished, 0, n - marked),
        batch=_window(first, finished, n, n),
    )
    return dict(n=n, stages={name: _distribution(v) for name, v in samples.items()}, rates=rates,
                counts=dict(offered=n, admitted=n, finished=n, pending_at_last_offer=n - marked,
                            synchronous=sum(r["queued"] == 0 for r in rows),
                            admitted_with_backlog=sum(r["queued"] > 1 for r in rows),
                            direct_before_commit_sample=sum(v < 0 for v in samples["commit_to_direct_ms"])))
