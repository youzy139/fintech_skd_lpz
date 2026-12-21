"""One bounded, independent scalar verifier per isolated P4 run."""
from __future__ import annotations

from hashlib import sha256
from itertools import tee
import multiprocessing as mp
import os
from time import perf_counter as clock, process_time

from .model_ipc import BatchChannel, make_slot
from .p4_audit_metrics import PageTiming, timings
from .preview_commit import _append, _verify_prefix
from .preview_model_process import _memory, _pack_bootstrap, _unpack_bootstrap
from .preview_stream import _encode
from .realtime_features import verify_features


PAGE = 100
_PAGE_TIMEOUT = 30


def _verify_delta(reference, seed, pairs):
    """Check Python state (including its six features) and alerts byte for byte."""
    arrived = {}
    chain = sha256(_encode(seed)).digest()
    for quote, fact in pairs:
        chain = sha256(chain + _encode(quote)).digest()
        if (fact["source_digest"] != chain.hex() or type(fact["input_offset"]) is not int
                or fact["input_offset"] != quote["seq"]
                or any(type(fact[k]) is not type(quote[k]) or fact[k] != quote[k]
                       for k in ("run_id", "day", "seq", "code", "revision", "value"))):
            raise ValueError("persisted quote differs from the source")
        expected = reference.preview(_append(arrived, quote))
        # The raw Flink window is still subject to the existing cross-language
        # contract. Its bytes are also verified separately against the out topic.
        verify_features(fact["features"], expected.features)
        if _encode([fact["state"], fact["alerts"]]) != _encode([expected.state, expected.alerts]):
            raise ValueError("persisted decision differs from incremental scalar replay")


def _worker(pipe, slot, bootstrap, cached=False, incremental=False, metrics=None, method="scalar"):
    """Only a historical engine and checked pairs cross this private channel."""
    from .p4_cpu import pin_auditor
    pin_auditor()
    with pipe, timings(metrics, "worker") as record:
        reference, seed, expected = _unpack_bootstrap(bootstrap)
        channel = BatchChannel(pipe, slot)
        if cached:
            from .p4_scalar import CachedScalar
            reference = CachedScalar(reference, incremental=incremental, prefix=method == "prefix")
        channel.send(("ready", os.getpid(), seed["run_id"], seed["day"], expected, cached, incremental, method))
        digest = sha256()
        count = 0

        def pairs():
            nonlocal count
            while (page := channel.recv()) is not None:
                if not isinstance(page, list) or len(page) != min(PAGE, expected - count) or not page:
                    raise ValueError("bad scalar audit page")
                if record:
                    timing = PageTiming()
                    started = timing.now()
                for quote, fact in page:
                    if (type(quote["seq"]) is not int or quote["seq"] != count + 1
                            or quote["run_id"] != seed["run_id"] or quote["day"] != seed["day"]):
                        raise ValueError("bad scalar audit cursor")
                    yield quote, fact
                    # Both verifiers advance only after checking the prior pair.
                    if record:
                        before = timing.now()
                    if count:
                        digest.update(b"\n")
                    digest.update(_encode(fact))
                    if record:
                        timing.elapsed("digest", before)
                    count += 1
                if record:
                    timing.elapsed("recompute", started, exclude="digest")
                    before = timing.now()
                channel.send(("checked", count, digest.hexdigest()))
                if record:
                    timing.elapsed("receipt_send", before)
                    record(timing, count, len(page))
            if count != expected:
                raise ValueError("incomplete scalar audit")

        try:
            # zip(strict=True) in _verify_prefix keeps these cursors in lockstep.
            # One invocation retains the original source chain across pages.
            if incremental:
                _verify_delta(reference, seed, pairs())
            else:
                quotes, facts = tee(pairs())
                _verify_prefix(reference, seed, (q for q, _ in quotes), (f for _, f in facts))
        except (KeyError, TypeError, ValueError) as exc:
            channel.send(("failed", count, type(exc).__name__))
            return
        cached_rows, fallback_rows = (reference.cached_rows, reference.fallback_rows) if cached else (0, 0)
        channel.send(("closed", count, digest.hexdigest(), process_time(), _memory(), cached_rows, fallback_rows))


class ScalarAudit:
    """Single use. One 512 KiB shared slot, plus one page in the parent.

    The parent can verify the next HTTP page while the child checks this one.
    Only small framing notices use the pipe, one at a time, so waiting for
    acknowledgement remains interruptible even when a child stalls.
    """

    def __init__(self, reference, seed, expected_count: int, cancelled=None, *,
                 cached: bool = False, incremental: bool = False, metrics=None):
        if type(cached) is not bool or type(incremental) is not bool or incremental and not cached:
            raise ValueError("invalid scalar audit cache policy")
        self.cached = cached
        self.incremental = incremental
        self.method = os.environ.get("MARKETLENS_P4_AUDIT_MATH", "scalar")
        if self.method not in ("scalar", "prefix") or self.method == "prefix" and not incremental:
            raise ValueError("invalid audit math policy (prefix requires --audit-delta)")
        self.metrics = metrics
        if type(expected_count) is not int or expected_count <= 0 or seed["day"] != reference.day.isoformat():
            raise ValueError("invalid scalar audit count or day")
        if any(row["date"] >= seed["day"] for row in seed.get("history", ())):
            raise ValueError("future scalar audit history")
        ctx = mp.get_context("spawn")
        self.parent, self.child = ctx.Pipe()
        slot = make_slot(ctx, "shm")
        self.channel = BatchChannel(self.parent, slot)
        self.initial = (ctx, slot, reference, seed)
        self.process = self.bootstrap = None
        self.run, self.day = seed["run_id"], seed["day"]
        self.expected, self.cancelled = expected_count, cancelled
        self.page = []
        self.sent = self.pages = self.checked = 0
        self._checked_digest = None
        self.used = self.ready = self.finished = False

    def _check(self):
        if self.cancelled is not None and self.cancelled.is_set():
            raise InterruptedError("scalar audit cancelled")

    def _receive(self, timeout):
        deadline = clock() + timeout
        while True:
            self._check()
            remaining = deadline - clock()
            if remaining <= 0:
                raise TimeoutError("scalar audit timed out")
            if self.parent.poll(min(0.05, remaining)):
                reply = self.channel.recv()
                if not isinstance(reply, tuple) or not reply:
                    raise ValueError("invalid scalar audit reply")
                if reply[0] == "failed":
                    raise ValueError(f"scalar audit failed after {reply[1]} rows ({reply[2]})")
                return reply
            if self.process.exitcode is not None and not self.parent.poll():
                raise EOFError("scalar audit exited before reply")

    def __enter__(self):
        if self.used:
            raise RuntimeError("cannot reuse scalar audit")
        self.used = True
        self.started = clock()
        try:
            self._check()
            ctx, slot, reference, seed = self.initial
            self.initial = None
            self.bootstrap = _pack_bootstrap(ctx, reference, seed, self.expected)
            self.bootstrap_bytes = len(self.bootstrap[0])
            self.process = ctx.Process(target=_worker,
                                       args=(self.child, slot, self.bootstrap, self.cached, self.incremental,
                                             self.metrics, self.method),
                                       daemon=True, name=f"audit-{self.run[:8]}")
            self.process.start()
            self.child.close()
            if self._receive(45) != ("ready", self.process.pid, self.run, self.day, self.expected,
                                     self.cached, self.incremental, self.method):
                raise ValueError("invalid scalar audit handshake")
            self.bootstrap = None
            self.startup_ms = (clock() - self.started) * 1000
            self.ready = True
            return self
        except BaseException:
            self._close()
            raise

    def _ack(self, expected_digest: str | None = None):
        if self.sent == self.checked:
            return
        reply = self._receive(_PAGE_TIMEOUT)
        if not isinstance(reply, tuple) or len(reply) != 3:
            raise ValueError("invalid scalar audit acknowledgement")
        kind, rows, digest = reply
        if (kind != "checked" or type(rows) is not int or rows != self.sent
                or rows != min(self.checked + PAGE, self.expected) or self.pages != self.checked // PAGE + 1
                or type(digest) is not str or len(digest) != 64 or any(c not in "0123456789abcdef" for c in digest)):
            raise ValueError("invalid scalar audit acknowledgement")
        if expected_digest is not None and digest != expected_digest:
            raise ValueError("scalar audit page proof mismatch")
        self.checked, self._checked_digest = rows, digest

    def confirm_page(self, expected_digest: str) -> int:
        """Confirm the cumulative prefix just sent, including a short final page.

        Call before buffering the next page. This receipt does not replace
        finish(), which still requires the final proof and a clean exit.
        """
        if not self.ready:
            raise RuntimeError("scalar audit unavailable")
        self.ready = False
        self._check()
        if self.page or self.checked == self.sent:
            raise ValueError("no complete scalar audit page pending")
        if type(expected_digest) is not str:
            raise ValueError("scalar audit page proof mismatch")
        self._ack(expected_digest)
        self._check()
        self.ready = True
        return self.checked

    def submit(self, quote, fact):
        if not self.ready:
            raise RuntimeError("scalar audit unavailable")
        self.ready = False
        self._check()
        if self.sent >= self.expected:
            raise ValueError("extra scalar audit row")
        self.page.append((quote, fact))
        if len(self.page) == PAGE or self.sent + len(self.page) == self.expected:
            self._ack()
            self.channel.send(self.page)
            self.sent += len(self.page)
            self.pages += 1
            self.page.clear()
        self.ready = True

    def finish(self, expected_digest: str) -> dict:
        if not self.ready:
            raise RuntimeError("scalar audit unavailable")
        self.ready = False
        self._check()
        if self.page or self.sent != self.expected:
            raise ValueError("incomplete scalar audit")
        self._ack()
        self.channel.send(None)
        kind, rows, digest, cpu, peak, hits, fallback = self._receive(10)
        if (kind != "closed" or type(rows) is not int or rows != self.expected
                or any(type(n) is not int or n < 0 for n in (hits, fallback))
                or hits + fallback != (rows if self.cached else 0)
                or digest != expected_digest or digest != self._checked_digest):
            raise ValueError("scalar audit proof mismatch")
        self.process.join(5)
        self._check()
        if self.process.exitcode != 0:
            raise RuntimeError("scalar audit did not exit cleanly")
        self.finished = True
        return dict(pid=self.process.pid, exitcode=self.process.exitcode, rows=rows, digest=digest,
                    cached=self.cached, incremental=self.incremental, cached_rows=hits, fallback_rows=fallback,
                    math=self.method,
                    cpu_s=cpu, peak_rss_kib=peak, startup_ms=self.startup_ms,
                    elapsed_ms=(clock() - self.started) * 1000, pages=self.pages, bootstrap_bytes=self.bootstrap_bytes)

    def _close(self):
        self.ready = False
        self.child.close()
        self.parent.close()
        if self.process is not None and self.process.pid is not None and self.process.is_alive():
            self.process.terminate()
            self.process.join(3)
            if self.process.is_alive():
                self.process.kill()
                self.process.join(3)
        if self.process is not None:
            self.process.close()
        self.bootstrap = None

    def __exit__(self, exc_type, *_):
        self._close()
        if exc_type is None and not self.finished:
            raise RuntimeError("scalar audit exited without proof")
