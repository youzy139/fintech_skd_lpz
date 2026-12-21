"""Bounded request/reply transport for trusted local model workers only.

Use a new duplex Pipe and (for shm) one new slot per run. Pickle must never
receive bytes from network clients. The caller owns polling and shutdown.
"""
from __future__ import annotations

import pickle
from time import perf_counter
from struct import Struct
from zlib import crc32


MAX_BATCH_BYTES = 512 * 1024
_HEADER = Struct("!QII")  # conversation sequence, payload bytes, checksum


def make_slot(ctx, mode: str):
    if mode == "pipe":
        return None
    if mode == "shm":
        return ctx.RawArray("B", MAX_BATCH_BYTES)
    raise ValueError("expected pipe or shm transport")


class BatchChannel:
    """One synchronous endpoint. Either peer may start, then turns alternate.

    The sender owns the slot until it publishes the notification. The reader
    consumes the full payload before replying. A framing or I/O failure makes
    the channel unusable so a stale reply cannot satisfy a later request.
    """

    def __init__(self, connection, slot):
        self._pipe = connection
        self._slot = None if slot is None else memoryview(slot).cast("B")
        if self._slot is not None and (self._slot.readonly or len(self._slot) != MAX_BATCH_BYTES):
            raise ValueError("expected a writable 512 KiB model slot")
        self._seq = 0
        self._turn = None
        self.tracing = False

    def _begin(self, action: str) -> None:
        if self._turn is not None and self._turn != action:
            raise RuntimeError("model channel closed or operation out of turn")
        self._turn = "busy"
        self._seq += 1

    def send(self, obj: object) -> int:
        raw = pickle.dumps(obj, protocol=pickle.HIGHEST_PROTOCOL)
        if self.tracing:
            self.encoded = perf_counter()
        size = len(raw)
        if size > MAX_BATCH_BYTES:
            raise ValueError("model payload exceeds 512 KiB")
        self._begin("send")
        notice = _HEADER.pack(self._seq, size, crc32(raw))
        if self._slot is None:
            self._pipe.send_bytes(notice + raw)
        else:
            self._slot[:size] = raw
            self._pipe.send_bytes(notice)
        self._turn = "recv"
        return size

    def recv(self) -> object:
        self._begin("recv")
        limit = _HEADER.size + (MAX_BATCH_BYTES if self._slot is None else 0)
        frame = self._pipe.recv_bytes(maxlength=limit)
        if self.tracing:
            self.received = perf_counter()
        if len(frame) < _HEADER.size:
            raise ValueError("truncated model notification")
        seq, size, checksum = _HEADER.unpack_from(frame)
        if seq != self._seq or not 0 < size <= MAX_BATCH_BYTES:
            raise ValueError("unexpected model sequence or length")
        raw = memoryview(frame)[_HEADER.size:] if self._slot is None else self._slot[:size]
        if len(raw) != size or crc32(raw) != checksum:
            raise ValueError("damaged model payload")
        result = pickle.loads(raw)
        if self.tracing:
            self.decoded = perf_counter()
        self._turn = "send"
        return result
