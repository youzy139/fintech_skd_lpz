"""Offline writer diagnostics. Use after, never instead of, the P4 correctness checks."""
from __future__ import annotations

from collections import Counter
from contextlib import closing
from itertools import islice
import json
from math import isclose, isfinite
from pathlib import Path

from .p4_samples import _percentiles, _scratch


def _elapsed(a, b):
    if any(type(t) not in (int, float) or not isfinite(t) for t in (a, b)) or b < a:
        raise ValueError("invalid writer clock")
    return (b - a) * 1000


def _transaction(p):
    """One observation per FULL commit, not weighted by number of rows."""
    prepare = ("verify_start", "encode_start", "prepared")
    lock = ("begin_requested", "begin_returned")
    if p["mode"] not in ("trace", "prepare"):
        raise ValueError("invalid group profile")
    order = prepare + lock if p["mode"] == "prepare" else lock + prepare
    order = ("started", *order, "journal_start", "outbox_start", "outbox_end", "commit_requested",
             "commit_returned", "durable", "receipts_read", "reply", "publishing", "notified")
    for a, b in zip(order, order[1:]):
        _elapsed(p[a], p[b])
    return dict(verify_receipts=_elapsed(p["verify_start"], p["encode_start"]),
                encode=_elapsed(p["encode_start"], p["prepared"]),
                begin_immediate=_elapsed(p["begin_requested"], p["begin_returned"]),
                journal=_elapsed(p["journal_start"], p["outbox_start"]),
                outbox=_elapsed(p["outbox_start"], p["outbox_end"]),
                commit=_elapsed(p["commit_requested"], p["commit_returned"]),
                begin_to_commit_return=_elapsed(p["begin_returned"], p["commit_returned"]),
                decide=_elapsed(p["started"], p["durable"]),
                receipt_read=_elapsed(p["durable"], p["receipts_read"]),
                ipc_return=_elapsed(p["receipts_read"], p["reply"]),
                validate_delivery=_elapsed(p["reply"], p["publishing"]),
                notify=_elapsed(p["publishing"], p["notified"]))


def _records(rows, p, previous):
    """Attribute only overlap with the immediately preceding transaction, never assume causality."""
    for i, row in enumerate(rows):
        if (row["seq"] != p["first"] + i or row["commit_rows"] != p["rows"]
                or row["durable"] != p["durable"] or bool(i) == ("writer_transaction" in row)):
            raise ValueError("writer group boundary mismatch")
        checked, queued = row["checked"], row["writer_queued"]
        dispatch = checked + row["verified_wait_ms"] / 1000
        if (not isclose(_elapsed(dispatch, p["started"]), row["journal_queue_ms"], abs_tol=1e-5)
                or not isclose(_elapsed(p["started"], p["durable"]), row["journal_ms"], abs_tol=1e-5)):
            raise ValueError("writer clocks differ from gateway")
        overlap = 0
        if previous is not None:
            overlap = max(0, min(dispatch, previous["durable"]) - max(queued, previous["started"])) * 1000
        yield dict(checked_to_queued=_elapsed(checked, queued),
                   queued_to_dispatch=_elapsed(queued, dispatch), overlap_previous_decide=overlap,
                   dispatch_to_writer=_elapsed(dispatch, p["started"]),
                   checked_to_writer=_elapsed(checked, p["started"]),
                   durable_to_received=_elapsed(p["durable"], row["committed_at"]),
                   publishing_to_received=_elapsed(p["publishing"], row["committed_at"]))


class _Summary:
    def __init__(self):
        self.db = _scratch()
        self.count = 0

    def add(self, values):
        if not self.count:
            self.keys = tuple(values)
            self.insert = "INSERT INTO timings VALUES (" + ",".join("?" for _ in values) + ")"
            self.db.execute("CREATE TABLE timings(" + ",".join(f"v{i} REAL" for i in range(len(values))) + ")")
        self.db.execute(self.insert, tuple(values[k] for k in self.keys))
        self.count += 1

    def close(self):
        self.db.close()

    def result(self):
        if self.count == 0:
            raise ValueError("empty writer profile")
        return {k: dict(_percentiles(self.db, i, self.count),
                        mean=self.db.execute(f"SELECT avg(v{i}) FROM timings").fetchone()[0])
                for i, k in enumerate(self.keys)}


def summarize(lanes, limit):
    """Stream bounded groups from (lane metadata, samples) pairs, including lease changes."""
    if type(limit) is not int or not 8 <= limit <= 64:
        raise ValueError("invalid writer group limit")
    modes, sizes = set(), Counter()
    with closing(_Summary()) as groups, closing(_Summary()) as records:
        for lane, samples in lanes:
            source = iter(samples)
            offset = term = 0
            for phase in lane["phases"]:
                writer = phase["decision_worker"]
                if (writer["exitcode"] != 0 or writer["restored_rows"] != offset
                        or writer["epoch"] <= term or writer["groups"] < 1 or writer["groups"] != phase["commits"]):
                    raise ValueError("incomplete writer phase")
                term = writer["epoch"]
                modes.add(writer["writer_group"])
                previous = None
                for _ in range(writer["groups"]):
                    first = next(source, {})
                    p = first.get("writer_transaction")
                    if (not isinstance(p, dict) or p["first"] != offset + 1 or type(p["rows"]) is not int
                            or not 1 <= p["rows"] <= limit or p["mode"] != writer["writer_group"]
                            or p["epoch"] != term or previous and previous["notified"] > p["started"]):
                        raise ValueError("unmatched writer group")
                    rows = [first, *islice(source, p["rows"] - 1)]
                    if len(rows) != p["rows"]:
                        raise ValueError("missing writer rows")
                    groups.add(_transaction(p))
                    for values in _records(rows, p, previous):
                        records.add(values)
                    sizes[p["rows"]] += 1
                    offset += p["rows"]
                    previous = p
                if offset != writer["rows"]:
                    raise ValueError("writer proof total differs")
            if offset != lane["planned"] or next(source, None) is not None:
                raise ValueError("wrong number of writer records")
        if len(modes) != 1:
            raise ValueError("mixed or absent writer modes")
        return dict(mode=modes.pop(), rows=records.count, groups=groups.count, limit=limit,
                    group_sizes=dict(sorted(sizes.items())), per_group_ms=groups.result(),
                    per_row_ms=records.result())


def review(path):
    from .p4_lane_process import archived_rows

    path = Path(path)
    report = json.loads(path.read_text(encoding="utf-8"))
    config = report["config"]
    if (report["complete"] is not True or not config["direct_delivery"] or config["merge_ms"] != 0
            or config["seal_pipeline"] or config.get("provisional") or config.get("trace_join")):
        raise ValueError("expected isolated zero-wait writer experiment")
    return summarize(((lane, archived_rows(path.parent, lane)) for lane in report["lanes"]), config["merge_rows"])


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report", type=Path)
    print(json.dumps(review(parser.parse_args().report), indent=2, allow_nan=False))
