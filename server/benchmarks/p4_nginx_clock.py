"""Read one private Nginx upgraded ingest connection after WebSocket close."""
from __future__ import annotations

from collections.abc import Iterable, Iterator
from itertools import islice, tee
from math import isfinite
from pathlib import Path
import re


def arrival_times(path: Path | str, payload_sizes: Iterable[int]) -> Iterator[float]:
    """Match each unfragmented, masked binary payload to its last-byte read.

    Consume to exhaustion for the final strict length check. A resumed run
    has a separate connection file for each epoch. Do not combine epochs.
    """
    cumulative = previous = 0
    with Path(path).open("rb") as trace:
        for index, size in enumerate(payload_sizes, 1):
            if type(size) is not int or not 0 <= size <= 16_777_216:
                raise ValueError(f"invalid payload length at frame {index}")
            cumulative += size + (6 if size < 126 else 8 if size < 65536 else 14)
            line = trace.readline(64)
            parts = line.split()
            if (not line.endswith(b"\n") or len(parts) != 2
                    or not all(part.isdigit() for part in parts)):
                raise ValueError(f"missing or malformed Nginx evidence at frame {index}")
            received, ns = map(int, parts)
            if received != cumulative or ns < previous or ns == 0:
                raise ValueError(f"Nginx byte or time mismatch at frame {index}")
            yield ns / 1_000_000_000
            previous = ns
        if trace.read(1):
            raise ValueError("extra Nginx frames or truncated connection")


def _matched(rows, path):
    # tee stays one row apart. zip(strict=True) also consumes the trace trailer.
    frames, samples = tee(rows)
    stamps = arrival_times(path, (row["frame_bytes"] for row in frames))
    for row, stamp in zip(samples, stamps, strict=True):
        lag = (stamp - row["sent"]) * 1000
        if not isfinite(lag) or not 0 <= lag <= row["ingress_ms"]:
            raise ValueError("Nginx time outside client and Python receive bounds")
        yield row, lag


def match_lane(path, lane):
    """Join the archived clocks to one lane, including both restore epochs."""
    from .p4_stream_ladder import _records

    run = lane["run"]
    if not re.fullmatch("[a-f0-9]{32}", run):
        raise ValueError("invalid run")
    files = list(path.parent.glob(f"p4-{run}-*.clock"))
    if (len(files) != len(lane["phases"]) or len(files) not in (1, 2)
            or any(p.is_symlink() or not p.is_file() or p.stat().st_nlink != 1
                   or not re.fullmatch(f"p4-{run}-[0-9]+[.]clock", p.name) for p in files)):
        raise ValueError("expected one Nginx trace per phase")
    files.sort(key=lambda p: int(p.stem.rsplit("-", 1)[1]))
    n = lane["planned"]
    source = _records(path, lane, n)
    if len(files) == 2:
        yield from _matched(islice(source, n // 2), files[0])
    yield from _matched(source, files[-1])


def review(path, *, capacity=None):
    """Cross-check both sides of the proxy clock against the verified lane samples."""
    from hashlib import sha256
    import json
    from tempfile import TemporaryFile
    import numpy as np
    from .p4_capacity import analyze
    from .p4_samples import _unique

    path = Path(path)
    if capacity is None:
        capacity = analyze(path)
    raw = path.read_bytes()
    report = json.loads(raw, object_pairs_hook=_unique)
    is_restore = report["config"].get("restore")
    if (not report["complete"] or type(report["config"].get("receive_buffer")) is not bool
            or sha256(raw).hexdigest() != capacity["report_sha256"]
            or (not capacity.get("recovery_complete") if is_restore
                else capacity["status"] not in ("following", "overloaded"))):
        raise ValueError("verified receive evidence required")
    count = report["verified"]
    if type(count) is not int or not 1 <= count <= 1_200_064:
        raise ValueError("invalid gateway sample count")
    target = None if is_restore else capacity["business_committed"]["p95_ms"]
    near, distance, index = None, float("inf"), 0
    with TemporaryFile() as scratch:
        # One mounted-clock domain. Keep the full sample table off heap.
        table = np.memmap(scratch, mode="w+", dtype="float64", shape=(count, 4))
        for lane in report["lanes"]:
            phase = lane["phases"][0]
            for row, delay in match_lane(path, lane):
                python = row["ingress_ms"] - delay
                table[index] = (delay, python, row["sent"] - phase["send_epoch"],
                                (row["seq"] - 1) // 8 * 16 + phase["offset_ms"])
                index += 1
                if target is not None and abs(row["committed_ms"] - target) < distance:
                    distance = abs(row["committed_ms"] - target)
                    near = dict(run=lane["run"], seq=row["seq"], nginx_ms=delay, python_ms=python)
        if index != count:
            raise ValueError("incomplete Nginx clock evidence")
        result = dict(n=count, near_p95=near, report_sha256=capacity["report_sha256"])
        windows = {"all": slice(None)}
        if not is_restore:
            windows.update(first3=table[:, 3] < 3000, first10=table[:, 2] < 10, steady=table[:, 2] >= 10)
        for group, mask in windows.items():
            values = table[mask, :2]
            if not len(values):
                raise ValueError("empty receive window")
            result[group] = {name: dict(zip(("p50", "p95", "p99", "max"),
                                            np.percentile(values[:, i], [50, 95, 99, 100]).tolist()))
                             for i, name in enumerate(("nginx", "python"))}
        del table
    return result


if __name__ == "__main__":
    import argparse
    import json

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report", type=Path)
    print(json.dumps(review(parser.parse_args().report), indent=2, allow_nan=False))
