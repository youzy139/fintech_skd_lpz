"""Single-owner scratch files for one P4 run. The Journal remains authoritative."""
from __future__ import annotations

from contextlib import ExitStack
from struct import Struct
from tempfile import TemporaryFile


_POSITION = Struct("<IQ")  # partition, physical offset
_SPAN = Struct("<QI")  # byte offset, payload length
_KEY_SIZE = Struct("<i")  # -1 means no Kafka key


class _File:
    """Skip seeks on sequential writes and scans, including after a thread handoff."""

    def __init__(self, stack):
        self.file = stack.enter_context(TemporaryFile())
        self.cursor = self.end = 0

    def append(self, raw):
        if self.cursor != self.end:
            self.file.seek(self.end)
        if self.file.write(raw) != len(raw):
            raise OSError("short spool write")
        self.end += len(raw)
        self.cursor = self.end

    def read(self, offset, size):
        if offset + size > self.end:
            raise ValueError("invalid spool range")
        if self.cursor != offset:
            self.file.seek(offset)
        raw = self.file.read(size)
        if len(raw) != size:
            raise ValueError("truncated spool")
        self.cursor = offset + size
        return raw


class _Positions:
    def __init__(self, stack, parts):
        self._data = _File(stack)
        self._parts = parts

    def __len__(self):
        return self._data.end // _POSITION.size

    def __setitem__(self, seq, pair):
        p, offset = pair
        if (type(seq) is not int or seq != len(self) + 1 or type(p) is not int or p not in self._parts
                or type(offset) is not int or not 0 <= offset < 2**63):
            raise ValueError("invalid or noncontiguous Kafka position")
        self._data.append(_POSITION.pack(p, offset))

    def __getitem__(self, seq):
        if type(seq) is not int or not 1 <= seq <= len(self):
            raise KeyError(seq)
        return _POSITION.unpack(self._data.read((seq - 1) * _POSITION.size, _POSITION.size))


class _Bytes:
    """The index also lives on disk. Each iterator retains at most one record."""

    def __init__(self, stack):
        self._index = _File(stack)
        self._data = _File(stack)

    def __len__(self):
        return self._index.end // _SPAN.size

    def append(self, raw):
        if not isinstance(raw, bytes):
            raise TypeError("expected spool bytes")
        span = _SPAN.pack(self._data.end, len(raw))
        self._data.append(raw)
        self._index.append(span)

    def __getitem__(self, index):
        if type(index) is not int:
            raise TypeError("expected integer index")
        if index < 0:
            index += len(self)
        if not 0 <= index < len(self):
            raise IndexError(index)
        span = self._index.read(index * _SPAN.size, _SPAN.size)
        return self._data.read(*_SPAN.unpack(span))

    def __iter__(self):
        for index in range(len(self)):
            yield self[index]


class _Audit(_Bytes):
    def append(self, pair):
        key, raw = pair
        if not isinstance(raw, bytes) or (key is not None and not isinstance(key, bytes)):
            raise TypeError("expected a Kafka key and bytes")
        prefix = _KEY_SIZE.pack(-1) if key is None else _KEY_SIZE.pack(len(key)) + key
        super().append(prefix + raw)

    def __getitem__(self, index):
        packed = super().__getitem__(index)
        size, = _KEY_SIZE.unpack_from(packed)
        start = _KEY_SIZE.size
        if size == -1:
            return None, packed[start:]
        if size < 0 or start + size > len(packed):
            raise ValueError("invalid spool key")
        return packed[start:start + size], packed[start + size:]


class Spool:
    """Use one context per run, shared sequentially across Savepoint phases."""

    def __init__(self, parts):
        self._parts = tuple(parts)
        if (not self._parts or any(type(p) is not int or not 0 <= p < 2**32 for p in self._parts)
                or len(set(self._parts)) != len(self._parts)):
            raise ValueError("invalid spool partitions")
        self._stack = None

    def __enter__(self):
        if self._stack is not None:
            raise RuntimeError("spool cannot be reused")
        with ExitStack() as stack:
            self.audit = {p: _Audit(stack) for p in self._parts}
            self.positions = _Positions(stack, self.audit)
            self.preview = _Bytes(stack)
            self.committed = _Bytes(stack)
            self.visible = _Bytes(stack)
            self.decisions = _Bytes(stack)
            self._stack = stack.pop_all()
        return self

    def __exit__(self, *exc):
        self._stack.close()

    def verify_outputs(self):
        if len(self.preview) != len(self.committed):
            raise ValueError("transactional Kafka output count differs from preview")
        for seq, (preview, committed) in enumerate(zip(self.preview, self.committed, strict=True), 1):
            if preview != committed:
                raise ValueError(f"transactional Kafka output differs from preview at sequence {seq}")
