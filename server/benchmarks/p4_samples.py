"""Bounded scratch space for the isolated load driver, independent of its result Journal."""
from __future__ import annotations

from collections import Counter, OrderedDict
from collections.abc import MutableMapping, Sequence
from contextlib import closing
from hashlib import sha256
from itertools import islice
import json
import marshal
from math import ceil, isfinite
from pathlib import Path
import sqlite3
from struct import Struct
from tempfile import TemporaryFile

import numpy as np

if __package__:
    from .adaptive_batch import P4_BATCH_SIZES
else:
    from adaptive_batch import P4_BATCH_SIZES


_MAX_LINE = 65536
_RECEIPT = Struct("<d")


def _scratch():
    # Empty name creates a private temporary database. Never open an existing
    # path. Handoff to an audit thread is allowed only after the writer stops.
    db = sqlite3.connect("", check_same_thread=False)
    db.execute("PRAGMA temp_store=FILE")
    db.execute("PRAGMA cache_size=-1024")
    db.execute("PRAGMA temp.cache_size=-1024")
    db.execute("PRAGMA mmap_size=0")
    return db


class _Row(MutableMapping):
    """Keep only the index across an await. A late update must see the latest snapshot."""
    def __init__(self, store, index):
        self.store, self.index = store, index

    def __getitem__(self, key):
        return self.store._load(self.index)[key]

    def __setitem__(self, key, value):
        if key == "seq" and (type(value) is not int or value != self.index + 1):
            raise ValueError("sample sequence mismatch")
        self.store._load(self.index, write=True)[key] = value

    def update(self, *args, **kwargs):
        values = dict(*args, **kwargs) if args else kwargs
        if "seq" in values:
            self["seq"] = values.pop("seq")
        self.store._load(self.index, write=True).update(values)

    def __delitem__(self, key):
        if key == "seq":
            raise ValueError("sample sequence is required")
        del self.store._load(self.index, write=True)[key]

    def __iter__(self):
        return iter(self.store._load(self.index))

    def __len__(self):
        return len(self.store._load(self.index))


class _Rows(Sequence):
    """Like a list slice of mutable records without copying the slice."""
    def __init__(self, store, indices):
        self.store, self.indices = store, indices

    def __len__(self):
        return len(self.indices)

    def __getitem__(self, key):
        index = self.indices[key]
        return _Rows(self.store, index) if isinstance(key, slice) else _Row(self.store, index)


class SampleStore(_Rows):
    """Single writer. Backpressure is synchronous eviction, never a lossy queue."""
    def __init__(self, count, *, capacity=512):
        if any(type(n) is not int or n <= 0 for n in (count, capacity)):
            raise ValueError("sample count and capacity must be positive integers")
        super().__init__(self, range(count))
        self.capacity = capacity
        self._receipts, self._received = None, 0
        self._cache = OrderedDict()
        self._dirty = set()
        self._db = _scratch()
        self._db.execute("CREATE TABLE samples(i INTEGER PRIMARY KEY, body BLOB NOT NULL)")

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    def close(self):
        self._cache.clear()
        self._dirty.clear()
        self._db.close()
        if self._receipts is not None:
            self._receipts.close()

    def transaction_received(self, index, at):
        """Sequential capture avoids evicting active rows for each checkpoint burst."""
        if (type(index) is not int or index != self._received or index >= len(self)
                or type(at) not in (int, float) or not isfinite(at) or at < 0):
            raise ValueError("invalid transaction receipt")
        if self._receipts is None:
            self._receipts = TemporaryFile()
        if self._receipts.tell() != self._received * _RECEIPT.size:
            self._receipts.seek(self._received * _RECEIPT.size)
        if self._receipts.write(_RECEIPT.pack(at)) != _RECEIPT.size:
            raise OSError("short transaction receipt")
        self._received += 1

    def _with_receipt(self, i, row):
        if i < self._received:
            if self._receipts.tell() != i * _RECEIPT.size:
                self._receipts.seek(i * _RECEIPT.size)
            raw = self._receipts.read(_RECEIPT.size)
            if len(raw) != _RECEIPT.size or "sent" not in row or "transaction_ms" in row:
                raise ValueError("unmatched transaction receipt")
            at, = _RECEIPT.unpack(raw)
            if not isfinite(at) or at < row["sent"]:
                raise ValueError("invalid transaction clock")
            row["transaction_ms"] = (at - row["sent"]) * 1000
        return row

    def _flush(self, i):
        if i in self._dirty:
            # Only this process writes and reads these private temporary blobs.
            # External evidence uses JSONL exclusively, never marshal.
            body = marshal.dumps(self._cache[i])
            self._db.execute("INSERT OR REPLACE INTO samples VALUES (?,?)", (i, body))
            self._dirty.remove(i)

    def _load(self, i, write=False):
        if i in self._cache:
            self._cache.move_to_end(i)
        else:
            if len(self._cache) == self.capacity:
                oldest = next(iter(self._cache))
                self._flush(oldest)
                del self._cache[oldest]
            record = self._db.execute("SELECT body FROM samples WHERE i=?", (i,)).fetchone()
            self._cache[i] = marshal.loads(record[0]) if record else {"seq": i + 1}
        if write:
            self._dirty.add(i)
        return self._cache[i]

    def rows(self, start=0, stop=None):
        """Sequential snapshots for a quiescent [start, stop) range, including gaps."""
        for i in self._cache:
            self._flush(i)
        indices = self.indices[start:stop]
        cursor = self._db.execute("SELECT i,body FROM samples WHERE i>=? AND i<? ORDER BY i",
                                  (indices.start, indices.stop))
        with closing(cursor):
            record = next(cursor, None)
            for i in indices:
                if record and i == record[0]:
                    yield self._with_receipt(i, marshal.loads(record[1]))
                    record = next(cursor, None)
                else:
                    yield self._with_receipt(i, {"seq": i + 1})

    def archive(self, path, stages, *, complete=True, batch_limit=8):
        """Publish once. Preserve the entire raw trace even if final validation fails."""
        path = Path(path)
        digest, sent, visible = sha256(), 0, 0
        error = None
        with path.open("xb") as stream:
            for seq, row in enumerate(self.rows(), 1):
                if complete and error is None:
                    try:
                        _validate(row, stages, seq, batch_limit)
                    except ValueError as exc:
                        error = exc
                sent += "sent" in row
                visible += "visible" in row
                raw = (json.dumps(row, separators=(",", ":"), allow_nan=False) + "\n").encode()
                stream.write(raw)
                digest.update(raw)
        if error:
            raise error
        return dict(file=path.name, sha256=digest.hexdigest(), rows=len(self), sent=sent, visible=visible)


def _unique(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("duplicate sample field")
    return result


def _sample_lines(stream):
    # Bare iteration over a corrupt archive with no newlines can read the
    # entire file into memory, even when skipping to a later segment.
    while raw := stream.readline(_MAX_LINE + 1):
        if len(raw) > _MAX_LINE or not raw.endswith(b"\n"):
            raise ValueError("missing or oversized sample")
        yield raw


def _sample_rows(stream, start=0, stop=None, *, digest=None):
    for seq, raw in enumerate(islice(_sample_lines(stream), start, stop), start + 1):
        if digest is not None:
            digest.update(raw)
        row = json.loads(raw.decode("utf-8"), object_pairs_hook=_unique)
        if not isinstance(row, dict) or type(row.get("seq")) is not int or row["seq"] != seq:
            raise ValueError("sample sequence mismatch")
        yield row


def read_samples(path, start=0, stop=None):
    """Read an ordered zero-based half-open interval from the JSONL evidence."""
    with Path(path).open("rb") as stream:
        yield from _sample_rows(stream, start, stop)


def _validate(row, stages, seq, batch_limit=8):
    if "seq" in row and (type(row["seq"]) is not int or row["seq"] != seq):
        raise ValueError("sample sequence mismatch")
    for key in ("sent", "durable", "visible", "input_to_visible_ms", *stages):
        value = row.get(key)
        if type(value) not in (int, float) or not isfinite(value):
            raise ValueError(f"missing or invalid {key} at sample {seq}")
    if (type(batch_limit) is not int or batch_limit not in P4_BATCH_SIZES
            or type(row.get("batch")) is not int or not 1 <= row["batch"] <= batch_limit):
        raise ValueError(f"invalid batch size at sample {seq}")
    if not row["sent"] <= row["durable"] <= row["visible"]:
        raise ValueError(f"invalid delivery clock at sample {seq}")


def _percentiles(db, column, count):
    # One external sort per column. Retain only the neighboring ranks.
    # NumPy applies the same linear interpolation as the
    # original np.percentile(values, [50, 95, 99, 100]) including rounding.
    ranks = [(count - 1) * q for q in (.50, .95, .99, 1.)]
    selected = sorted({i for rank in ranks for i in (int(rank), ceil(rank))})
    values, offset = {}, 0
    with closing(db.execute(f"SELECT v{column} FROM timings ORDER BY v{column}")) as cursor:
        for i in selected:
            values[i] = next(islice(cursor, i - offset, None))[0]
            offset = i + 1
    return {key: float(np.quantile([values[int(r)], values[ceil(r)]], r - int(r)))
            for key, r in zip(("p50", "p95", "p99", "max"), ranks, strict=True)}


def streaming_summary(groups, stages, recovery=False, *, batch_limit=8):
    """Match p4_realtime.summary for complete inputs without materializing sample lists."""
    stages = tuple(stages)
    if not stages or len(stages) != len(set(stages)):
        raise ValueError("expected distinct stage names")
    count = under = 0
    earliest = overlap_end = float("inf")
    latest = overlap_start = -float("inf")
    batches = Counter()

    def timings():
        nonlocal earliest, latest, overlap_start, overlap_end, count, under
        for group in groups:
            rows = group.rows() if isinstance(group, SampleStore) else group
            last = None
            for seq, row in enumerate(rows, 1):
                _validate(row, stages, seq, batch_limit)
                if seq == 1:
                    overlap_start = max(overlap_start, row["sent"])
                last = row["sent"]
                earliest = min(earliest, last)
                latest = max(latest, row["visible"])
                count += 1
                under += row["input_to_visible_ms"] < 100
                batches[row["batch"]] += 1
                yield tuple(row[key] for key in stages)
            if last is None:
                raise ValueError("no full samples")
            overlap_end = min(overlap_end, last)

    with closing(_scratch()) as db:
        names = ",".join(f"v{i} REAL NOT NULL" for i in range(len(stages)))
        db.execute(f"CREATE TABLE timings({names})")
        placeholders = ",".join("?" for _ in stages)
        db.executemany(f"INSERT INTO timings VALUES ({placeholders})", timings())
        if not count:
            raise ValueError("no full samples")
        span, elapsed = overlap_end - overlap_start, latest - earliest
        if elapsed <= 0:
            raise ValueError("invalid delivery clock")
        return dict(samples=count, overlap_s=span, elapsed_with_drain_s=elapsed,
                    sustained=not recovery and span >= 60, verified_previews_per_s=count / elapsed,
                    under_100=under, batch_sizes=dict(batches),
                    stages={key: _percentiles(db, i, count) for i, key in enumerate(stages)})
