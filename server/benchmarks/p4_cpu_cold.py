"""First three seconds of the isolated business-commit stream, on its original clock."""
from __future__ import annotations

import argparse
from array import array
from bisect import bisect_right
from collections import Counter
from hashlib import sha256
import json
from itertools import islice
from math import isclose
from pathlib import Path

from . import p4_capacity
from .p4_ladder import _percentile
from .p4_samples import _unique
from .p4_stream_ladder import _records


DATA = Path(__file__).resolve().parents[1] / "data"
_ENDS = (500, 1000, 2000, 3000)
_COLUMNS = (*p4_capacity._FLOW, "queue", "flink_preview", "dispatch", "response", "lag",
            "committed", "planned_to_committed", "ordered_commit", "preview_ws",
            "await_last_flink_preview", "post_both")
_NOTES = {
    "scope": "isolated business stream, no capacity or ramp decision",
    "bins": "half-open ms from common send_epoch, including stagger and late dispatch",
    "status": "original PREVIEW ladder scheduling only",
    "ack": "send through Nginx to Kafka all-acks observation including event-loop scheduling",
    "queue": "source handoff to inference start, includes dispatch and inbox waits",
    "model": "batch wall time weighted by records, not per-input CPU",
    "check": "inference end to dual verification, includes response and waiting for Flink",
    "await_last_flink_preview": "after model response until the last preview of this verification group is received",
    "post_both": "after both inputs until the verification group is checked, including local scheduling",
    "write": "business writer call through FULL commit, not isolated disk or lock time",
    "committed_delivery": "FULL return to raw COMMITTED WS receipt, including outbox lookup and IPC",
    "preview_ws": "FULL return to PREVIEW WS receipt, independent of COMMITTED ordering",
    "limits": "No separate metadata/ISR, group assignment, rebalance or WAL initialization clock. "
              "Missing readiness times are unknown. Percentiles are not additive.",
}


class _Window:
    """Keep only numeric columns from the cold horizon. Check the entire archive."""

    def __init__(self, overlap=False) -> None:
        self.spans = p4_capacity._OVERLAP_FLOW if overlap else p4_capacity._FLOW
        # Keep the full ACK latency for threshold counts. Only its residual
        # belongs on the model branch. Response is already a disjoint span.
        columns = ((*self.spans, "queue", "flink_preview", "dispatch", "ack", "lag", "committed",
                    "planned_to_committed", "ordered_commit", "preview_ws", "await_last_flink_preview",
                    "post_both") if overlap else _COLUMNS)
        self.values = {name: array("d") for name in columns}
        self.longest = Counter()
        self.check_longest = Counter()

    def add(self, parts: tuple[float, ...], values: tuple[float, ...]) -> None:
        for column, value in zip(self.values.values(), parts + values, strict=True):
            if value is not None:
                column.append(value)
        if self.values["committed"][-1] >= 100:
            stage = self.spans[parts.index(max(parts))]
            self.longest[stage] += 1
            if stage == "check" and values[-1] is not None:
                keys = ("response", "await_last_flink_preview", "post_both")
                self.check_longest[max(keys, key=lambda k: self.values[k][-1])] += 1

    def merge(self, other: _Window) -> None:
        for key, values in other.values.items():
            self.values[key].extend(values)
        self.longest.update(other.longest)
        self.check_longest.update(other.check_longest)

    def summary(self) -> dict:
        elapsed = self.values["committed"]
        return dict(rows=len(elapsed), slow=sum(self.longest.values()),
                    ack_ge100=sum(value >= 100 for value in self.values["ack"]),
                    longest_for_slow=dict(self.longest), longest_within_check=dict(self.check_longest),
                    p50_ms=_percentile(elapsed, .50), p99_ms=_percentile(elapsed, .99),
                    p95_ms={key: _percentile(values, .95) for key, values in self.values.items()})


def _readiness(stage: dict, epoch: float, started: float | None) -> dict:
    """Signed times relative to the original send barrier, never a new t0."""
    marks = stage.get("readiness_at", {})
    times = {key: marks.get(key) for key in ("client_open", "writer", "audit")}
    times["flink_start"] = stage["phase_start"]
    times["flink_ready"] = (stage["phase_start"] + stage["ready_ms"] / 1000
                            if "ready_ms" in stage else None)
    times.update(model=marks.get("model"), seed_ack=marks.get("seed_ack"),
                 seed_prime=stage.get("seed_prime_at"), seed_commit=stage.get("seed_ready_at"),
                 websockets=marks.get("websockets"))
    last = started if started is not None else 0.
    for timestamp in times.values():
        if timestamp is not None:
            if not p4_capacity._nonnegative(timestamp) or not last <= timestamp <= epoch:
                raise ValueError("inconsistent readiness chronology")
            last = timestamp
    return {key: (value - epoch) * 1000 if value is not None else None for key, value in times.items()}


def _first(row: dict, epoch: float) -> dict:
    sent = (row["sent"] - epoch) * 1000
    model_start = sent + row.get("model_ready_ms", row["source_ms"]) + row["queue_ms"]
    durable = (row["durable"] - epoch) * 1000
    return dict(sent_ms=sent, ack_ms=sent + row["ack_ms"], model_start_ms=model_start,
                model_end_ms=model_start + row["model_ms"], model_rows=row["batch"],
                full_start_ms=durable - row["journal_ms"], full_end_ms=durable,
                full_duration_ms=row["journal_ms"], full_rows=row["commit_rows"],
                preview_ws_ms=(row["visible"] - epoch) * 1000,
                committed_ws_ms=(row["committed_at"] - epoch) * 1000)


def _windows(overlap=False) -> dict[str, list[_Window]]:
    return {name: [_Window(overlap) for _ in _ENDS] for name in ("planned", "actual")}


def _joined(rows, *, ready_prefix=False):
    """One model request may produce several ordered verification groups."""
    stream = iter(rows)
    stamped = None
    for first in stream:
        if stamped is None:
            stamped = "checked" in first
        size = first["batch"]
        if type(size) is not int or not 1 <= size <= 128:
            raise ValueError("invalid model batch size")
        batch = [first, *islice(stream, size - 1)]
        if len(batch) != size or any(r["batch"] != size or ("checked" in r) != stamped for r in batch):
            raise ValueError("incomplete model batch")
        if not stamped:
            for row in batch:
                yield row, None, None
            continue
        checked = first["checked"]
        if not p4_capacity._nonnegative(checked):
            raise ValueError("invalid check clock")
        returned = checked - (first["join_ms"] - first["verified_wait_ms"] - first["response_ms"]) / 1000
        stop = 0
        for index, row in enumerate(batch):
            if index == stop:
                count = row["ready_rows"] if ready_prefix else size
                if type(count) is not int or not 1 <= count <= size - index:
                    raise ValueError("invalid ready prefix")
                stop += count
                checked = row["checked"]
                last_preview = max(r["sent"] + r["preview_ms"] / 1000 for r in batch[index:stop])
                if not p4_capacity._nonnegative(checked) or checked + 1e-8 < max(returned, last_preview):
                    raise ValueError("batch was checked before both inputs arrived")
            ready = row.get("model_ready_ms", row["source_ms"])
            end = row["sent"] + (ready + row["queue_ms"] + row["model_ms"]) / 1000
            if (ready_prefix and row["ready_rows"] != count or row["checked"] != checked
                    or abs(end + row["response_ms"] / 1000 - returned) > 1e-8
                    or abs((checked - end) * 1000 - row["join_ms"] + row["verified_wait_ms"]) > 1e-5):
                raise ValueError("inconsistent model batch clocks")
            yield row, max(0., last_preview - returned) * 1000, max(0., checked - max(returned, last_preview)) * 1000


def _scan(path: Path, lane: dict, config: dict, epoch: float, totals: dict) -> dict:
    phase, = lane["phases"]
    if phase["send_epoch"] != epoch:
        raise ValueError("missing common send epoch")
    overlap = config.get("ack_overlap", False)
    first_burst, windows = _Window(overlap), _windows(overlap)
    boundaries = [epoch + ms / 1000 for ms in _ENDS]
    first = None
    for row, wait, residual in _joined(_records(path, lane, lane["planned"]),
                                       ready_prefix=config.get("ready_prefix", False)):
        seq = row["seq"]
        planned = phase["offset_ms"] + (seq - 1) // config["burst"] * config["interval_ms"]
        lag = row["schedule_lag_ms"]
        if not isclose((row["sent"] - epoch) * 1000, planned + lag, abs_tol=1e-4):
            raise ValueError("dispatch differs from plan")
        if planned >= _ENDS[-1]:
            continue
        parts = p4_capacity._flow(row)
        extra = (row["queue_ms"], row["preview_ms"], row["dispatch_ms"],
                 row["ack_ms"] if overlap else row["response_ms"], lag,
                 row["committed_ms"], row["planned_to_committed_ms"], row["ordered_commit_ms"],
                 row["websocket_ms"], wait, residual)
        if seq == 1:
            first = _first(row, epoch)
        if seq <= config["burst"]:
            first_burst.add(parts, extra)
        # Plan offsets are exact. Do not reconstruct them by subtracting
        # floating point timestamps, especially on a 500/1000 ms boundary.
        windows["planned"][bisect_right(_ENDS, planned)].add(parts, extra)
        actual = bisect_right(boundaries, row["sent"])
        if actual < len(_ENDS):
            windows["actual"][actual].add(parts, extra)
    result = dict(run=lane["run"], day=lane["day"], offset_ms=phase["offset_ms"],
                  first_from_epoch=first, first_burst=first_burst.summary())
    for name, bins in windows.items():
        result[name] = [window.summary() for window in bins]
        for overall, window in zip(totals[name], bins, strict=True):
            overall.merge(window)
    return result


def _measure(path: Path, report: dict) -> dict:
    lanes, config = report["lanes"], report["config"]
    epoch = lanes[0]["phases"][0]["send_epoch"]
    started = report.get("monotonic_start")
    if not p4_capacity._nonnegative(epoch) or started is not None and not p4_capacity._nonnegative(started):
        raise ValueError("invalid startup clock")
    totals, runs = _windows(config.get("ack_overlap", False)), []
    for lane in lanes:
        ready = _readiness(lane["phases"][0], epoch, started)
        runs.append(dict(readiness_from_epoch_ms=ready, **_scan(path, lane, config, epoch, totals)))
    output = dict(send_epoch=epoch, launch_to_epoch_ms=None if started is None else (epoch - started) * 1000,
                  end_ms=_ENDS, runs=runs, definitions=_NOTES)
    if config.get("ack_overlap"):
        output["definitions"] = dict(_NOTES, queue="Validated immutable send bytes to model begin",
                                     remaining_ack="ACK time remaining after model return",
                                     batch_check="After ACK, model and local preview until group verification",
                                     post_both="After model and group previews, may include an outstanding ACK")
    for name, bins in totals.items():
        summaries = []
        for i, window in enumerate(bins):
            values = [run[name][i]["p95_ms"]["committed"] for run in runs]
            worst = max(values) if None not in values else None
            summaries.append(dict(worst_lane_p95_ms=worst, **window.summary()))
        output[name] = summaries
    return output


def analyze(path: str | Path, *, capacity: dict | None = None) -> dict:
    """Optionally reuse a trusted p4_capacity.analyze result from this same run."""
    path = Path(path)
    if path.is_dir():
        path /= "report.json"
    result = dict(status="incomplete", p4_closed=False)
    try:
        if capacity is None:
            capacity = p4_capacity.analyze(path)
        if capacity["status"] not in ("following", "overloaded"):
            return dict(result, status=capacity["status"], reason=capacity.get("reason", capacity["status"]))
        if not capacity.get("business_committed") or "source_to_commit" not in capacity:
            return dict(result, status="unsupported_pipeline")
        if path.is_symlink() or not path.is_file() or path.stat().st_nlink != 1:
            raise ValueError("invalid report path")
        with path.open("rb") as stream:
            raw = stream.read(8 * 1024 * 1024 + 1)
        if len(raw) > 8 * 1024 * 1024 or sha256(raw).hexdigest() != capacity["report_sha256"]:
            raise ValueError("mismatched report")
        report = json.loads(raw.decode("utf-8-sig"), object_pairs_hook=_unique)
        result.update(status=capacity["status"], report_sha256=capacity["report_sha256"], **_measure(path, report))
    except (OSError, ValueError, TypeError, AttributeError, KeyError, IndexError, ArithmeticError, RecursionError) as exc:
        result["reason"] = f"invalid_evidence:{type(exc).__name__}"
    return result


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report", type=Path)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args(argv)
    if args.output:
        path = args.output.resolve()
        if (DATA.resolve().parent != DATA.parent or not path.is_relative_to(DATA.resolve())
                or path.suffix != ".json" or args.output.is_symlink() or path.exists()):
            parser.error("expected a new .json under server/data")
    result = analyze(args.report)
    text = json.dumps(result, indent=2, allow_nan=False)
    if args.output:
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("x", encoding="utf-8") as stream:
            stream.write(text + "\n")
    else:
        print(text)
    if result["status"] not in ("following", "overloaded"):
        raise SystemExit(2)


if __name__ == "__main__":
    main()
