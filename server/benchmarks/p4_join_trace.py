"""Offline attribution for the isolated, single-output-partition P4 experiment."""
from __future__ import annotations

import argparse
from collections import Counter
from contextlib import ExitStack
import csv
from hashlib import sha256
from heapq import merge
from itertools import islice
import json
from math import isclose, isfinite
from pathlib import Path
import re
from tempfile import TemporaryFile

import numpy as np

from . import p4_capacity
from .p4_samples import _unique
from .p4_stream_ladder import _records


HEADERS = {
    "ready": "run_id,seq,input_partition,input_offset,t1_ns,t1_wall_ns",
    "ack": "run_id,seq,partition,offset,t2_ns,t3_ns,t2_wall_ns,t3_wall_ns,error",
}
COMMON = ("committed", "model_response", "wait_last_received", "wait_own_ready",
          "wait_group_ready", "later_peers", "after_both", "verified_to_writer")
EXTRA = ("sent_to_t1", "t1_t2", "t2_t3", "t3_t4_signed", "t2_t4", "t4_t5",
         "t5_t6", "t6_t8", "t7_t8", "both_to_t8", "t8_to_release", "clock_disagreement")


def _events(stream, run, kind):
    if stream.readline().rstrip("\r\n") != HEADERS[kind]:
        raise ValueError("invalid producer header")
    last = 0
    for fields in csv.reader(stream, strict=True):
        if (len(fields) != len(HEADERS[kind].split(",")) or fields[0] != run
                or kind == "ack" and fields.pop() != ""):
            raise ValueError("failed or mismatched producer trace")
        values = tuple(map(int, fields[1:]))
        if values[0] <= last or min(values) < 0 or min(values[3:]) == 0:
            raise ValueError("invalid producer sequence or clock")
        last = values[0]
        yield values


def _producer(root, run, kind, count):
    if not re.fullmatch("[a-f0-9]{32}", run):
        raise ValueError("invalid run")
    with ExitStack() as stack:
        files = list(root.glob(f"{kind}-{run}-*.csv"))
        if not 1 <= len(files) <= 2:
            raise ValueError("missing or extra producer files")
        streams = []
        for path in files:
            if path.is_symlink() or not path.is_file() or path.stat().st_nlink != 1:
                raise ValueError("invalid producer file")
            source = stack.enter_context(path.open(encoding="ascii", newline=""))
            streams.append(_events(source, run, kind))
        records = merge(*streams)
        for i in range(1, count + 1):
            entry = next(records, None)
            if entry is None or entry[0] != i:
                raise ValueError("missing or duplicate producer event")
            yield entry
        if next(records, None) is not None:
            raise ValueError("trailing producer event")


def _times(row, produced, ack):
    seq, source, offset, t1, wall1 = produced
    out_seq, part, pos, t2, t3, wall2, wall3 = ack
    t4, t5, t6, t7, returned, t8 = (row[k] for k in (
        "preview_poll_at", "preview_received_at", "preview_ready_at", "model_end_at",
        "model_return_at", "matched_at"))
    sent = row["sent"]
    if ((seq, source, offset) != (row["seq"], row["partition"], row["offset"])
            or (out_seq, part, pos) != (seq, row["preview_partition"], row["preview_offset"])
            or part != 0 or pos != seq - 1):
        raise ValueError("producer and consumer positions differ")
    if (not sent <= t1 / 1e9 <= t2 / 1e9 <= t4 <= t5 <= t6 <= t8 <= row["checked"] <= row["durable"]
            or not sent <= t7 <= returned <= t8 or t3 < t2
            or not isclose((t5 - sent) * 1000, row["preview_ms"], rel_tol=0, abs_tol=1e-5)
            or not isclose((returned - t7) * 1000, row["response_ms"], rel_tol=0, abs_tol=1e-5)):
        raise ValueError("join clocks are inconsistent")
    # Same Linux VM and time namespace only. Wall clocks are a cross-check,
    # never a substitute for MONOTONIC. A consumer can precede the ACK callback.
    wall = row["preview_wall_ns"] - round(t5 * 1e9)
    skew = max(abs(wall - (epoch - mono)) for epoch, mono in (
        (wall1, t1), (wall2, t2), (wall3, t3)))
    return ((t1 / 1e9 - sent) * 1000, (t2 - t1) / 1e6, (t3 - t2) / 1e6,
            (t4 - t3 / 1e9) * 1000, (t4 - t2 / 1e9) * 1000,
            (t5 - t4) * 1000, (t6 - t5) * 1000, (t8 - t6) * 1000,
            (t8 - t7) * 1000, (t8 - max(returned, t6)) * 1000,
            (row["checked"] - t8) * 1000, skew / 1e6)


def _batch(rows, run, traced, prefix):
    first = rows[0]
    size = first["batch"]
    if not 1 <= size <= 128 or len(rows) != size:
        raise ValueError("truncated model request")
    end = first["sent"] + (first["source_ms"] + first["queue_ms"] + first["model_ms"]) / 1000
    returned = end + first["response_ms"] / 1000
    seen = [r["sent"] + r["preview_ms"] / 1000 for r in rows]
    ready = [r["preview_ready_at"] for r in rows] if traced else seen
    if traced:
        end, returned = first["model_end_at"], first["model_return_at"]
    if any(a > b + 1e-8 for a, b in zip(ready, ready[1:])):
        raise ValueError("out of order preview handoff")
    stop, counts, values = 0, [], []
    for i, row in enumerate(rows):
        if i == stop:
            group = row["ready_rows"] if prefix else size
            if type(group) is not int or not 1 <= group <= size - stop:
                raise ValueError("invalid verification group")
            counts.append(group)
            stop += group
            checked = row["checked"]
        infer = row["sent"] + (row["source_ms"] + row["queue_ms"] + row["model_ms"]) / 1000
        if (row["batch"] != size or row["checked"] != checked
                or abs(end - infer) > 1e-8 or abs(end + row["response_ms"] / 1000 - returned) > 1e-8
                or checked + 1e-8 < max(ready[stop - 1], returned)
                or abs((checked - end) * 1000 - row["join_ms"] + row["verified_wait_ms"]) > 1e-5
                or traced and (row["ready_rows"] != group or row["model_end_at"] != end
                               or row["model_return_at"] != returned)):
            raise ValueError("inconsistent verification boundaries")
        own = max(ready[i], returned)
        both = max(ready[stop - 1], returned)
        values.append((row["committed_ms"], row["response_ms"], max(0., seen[-1] - returned) * 1000,
                       (own - returned) * 1000, (both - returned) * 1000, max(0., both - own) * 1000,
                       max(0., checked - both) * 1000, row["verified_wait_ms"]))
    missing = [r["seq"] for r, at in zip(rows, ready) if at > end]
    last = rows[-1]
    info = dict(run=run, first=first["seq"], size=size, model_end=end, returned=returned,
                ready_at_end=size - len(missing), missing_seq=missing,
                missing_at_return=sum(at > returned for at in ready),
                last_seq=last["seq"], last_partition=last["partition"], last_asset=last.get("asset"),
                verification_groups=counts)
    return info, values


def _quantiles(values):
    p50, p95, p99 = np.percentile(values, [50, 95, 99])
    return dict(p50=float(p50), p95=float(p95), p99=float(p99), peak=float(values.max()),
                negative=int(np.count_nonzero(values < 0)), over_1ms=int(np.count_nonzero(values > 1)))


def analyze(path: Path, output, traces: Path | None = None, *, capacity=None):
    """Pass a checked capacity from this report, or verify the complete ladder now."""
    raw = path.read_bytes()
    report = json.loads(raw, object_pairs_hook=_unique)
    check = p4_capacity.analyze(path) if capacity is None else capacity
    if (check.get("status") not in ("following", "overloaded")
            or check.get("report_sha256") != sha256(raw).hexdigest() or not report["complete"]):
        raise ValueError("expected a verified sustained run")
    cfg = report["config"]
    traced = cfg.get("trace_join", False)
    prefix = cfg.get("ready_prefix", False)
    if traced != (traces is not None) or prefix and not traced:
        raise ValueError("producer files required exactly for traced runs")
    columns = COMMON + (EXTRA if traced else ())
    n = report["verified"]
    if type(n) is not int or not 1 <= n <= 8 * 999000:
        raise ValueError("invalid workload")
    index = 0
    hist = {k: Counter() for k in ("all", "planned_3s")}
    tails = {k: Counter() for k in hist}
    with TemporaryFile() as scratch:
        matrix = np.memmap(scratch, dtype="float64", mode="w+", shape=(n, len(columns) + 1))
        for lane in report["lanes"]:
            run, count = lane["run"], lane["planned"]
            phase, = lane["phases"]
            samples = _records(path, lane, count)
            if traced:
                ready = _producer(traces, run, "ready", count)
                ack = _producer(traces, run, "ack", count)
            for first in samples:
                size = first["batch"]
                if type(size) is not int or not 1 <= size <= cfg["limit"]:
                    raise ValueError("invalid model request")
                rows = [first, *islice(samples, size - 1)]
                info, values = _batch(rows, run, traced, prefix)
                output.write(json.dumps(info, allow_nan=False, separators=(",", ":")) + "\n")
                for i, (row, durations) in enumerate(zip(rows, values, strict=True)):
                    planned = phase["offset_ms"] + (row["seq"] - 1) // cfg["burst"] * cfg["interval_ms"]
                    if i == 0:
                        for key in hist:
                            if key == "planned_3s" and planned >= 3000:
                                continue
                            hist[key][f"{info['ready_at_end']}/{size}"] += 1
                            if info["missing_at_return"] == 1:
                                tails[key][f"{info['last_partition']}/{info['last_asset']}"] += 1
                    if traced:
                        durations += _times(row, next(ready), next(ack))
                    if not all(map(isfinite, durations)):
                        raise ValueError("non-finite join measurement")
                    matrix[index] = (planned, *durations)
                    index += 1
            if traced and (next(ready, None) is not None or next(ack, None) is not None):
                raise ValueError("unmatched producer records")
        if index != n:
            raise ValueError("incomplete join")
        result = dict(report_sha256=check["report_sha256"], traced=traced, ready_prefix=prefix,
                      p4_closed=False, units="ms", batch_bucket="planned time of first sequence",
                      ready_boundary="queue or future" if traced else "consumer receipt approximation")
        for key in hist:
            selection = slice(None) if key == "all" else matrix[:, 0] < 3000
            result[key] = dict(batches=sum(hist[key].values()), ready_at_end=hist[key],
                               single_missing_at_return=tails[key], rows=len(matrix[selection, 0]),
                               stages={name: _quantiles(matrix[selection, col])
                                       for col, name in enumerate(columns, 1)})
        del matrix
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--traces", type=Path)
    args = parser.parse_args()
    folder = args.output.resolve()
    data = Path(__file__).resolve().parents[1] / "data"
    if data.resolve().parent != data.parent or not folder.is_relative_to(data.resolve()):
        parser.error("use a new directory under server/data")
    folder.mkdir(exist_ok=False)
    with (folder / "batches.jsonl").open("x", encoding="utf-8") as out:
        result = analyze(args.report, out, args.traces)
    with (folder / "summary.json").open("x", encoding="utf-8") as out:
        json.dump(result, out, allow_nan=False, indent=2)


if __name__ == "__main__":
    main()
