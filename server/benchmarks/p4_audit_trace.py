"""Check the bounded page receipts of one isolated audit, without loading the driver."""
from __future__ import annotations

import json
from math import isfinite
import os
from pathlib import Path
import re
import stat


_PAGE = 100
_MAX_LINE = 4096
_FIELDS = {"run", "contract", "epoch", "pid", "rows", "visible", "digest", "checked_at"}


def _receipt(pairs):
    row = dict(pairs)
    if len(pairs) != len(row) or row.keys() != _FIELDS:
        raise ValueError("unexpected or duplicate receipt fields")
    return row


def _clock(value):
    return type(value) in (int, float) and isfinite(value) and value >= 0


def _verify(stream, lane, phase):
    proof, worker = phase["incremental"], phase["audit_worker"]
    total, visible = proof["rows"], proof["replayed"]
    when, end = proof["started_at"], proof["finished_at"]
    if (any(type(x) is not int for x in (total, visible, proof["peak_pending"], proof["pages"],
                                        worker["rows"], worker["pages"], worker["pid"], worker["exitcode"]))
            or not 0 <= visible < total or worker["pid"] <= 0 or worker["exitcode"] != 0
            or worker["rows"] != total or proof["pages"] != worker["pages"]
            or proof["pages"] != (total + _PAGE - 1) // _PAGE or not _clock(when) or not _clock(end)):
        return False
    peak, previous = visible, None
    for after in range(0, total, _PAGE):
        raw = stream.readline(_MAX_LINE + 1)
        if len(raw) > _MAX_LINE or not raw.endswith(b"\n"):
            return False
        row = json.loads(raw.decode("utf-8"), object_pairs_hook=_receipt)
        stop = min(total, after + _PAGE)
        if (any(type(row[k]) is not int for k in ("epoch", "pid", "rows", "visible"))
                or row["run"] != lane["run"] or row["contract"] != lane["contract"]
                or row["epoch"] != phase["epoch"] or row["pid"] != worker["pid"]
                or row["rows"] != stop or not max(visible, stop) <= row["visible"] <= total
                or not _clock(row["checked_at"]) or not when <= row["checked_at"] <= end
                or not re.fullmatch("[0-9a-f]{64}", row["digest"]) or row["digest"] == previous):
            return False
        # Under the driver's condition lock visible only advances between
        # receipts. Its value just before each checked-cursor jump gives the peak.
        visible, when, previous = row["visible"], row["checked_at"], row["digest"]
        peak = max(peak, visible - after)
    return (not stream.read(1) and peak == proof["peak_pending"]
            and previous == worker["digest"] == proof["digest"] == phase["audit_digest"])


def verify_trace(directory: Path, lane: dict, phase: dict) -> bool:
    """Require the complete sibling trace. Only the last digest has an external witness."""
    try:
        run, epoch = lane["run"], phase["epoch"]
        if (not re.fullmatch("[0-9a-f]{32}", run) or not re.fullmatch("[0-9a-f]{64}", lane["contract"])
                or type(epoch) is not int or epoch < 1):
            return False
        name = f"{run}.{epoch}.audit.jsonl"
        if phase["incremental"]["progress_file"] != name:
            return False
        path = directory / name
        before = path.lstat()
        if (not stat.S_ISREG(before.st_mode) or before.st_nlink != 1 or path.is_symlink()
                or path.resolve(strict=True).parent != directory.resolve(strict=True)):
            return False
        with path.open("rb") as stream:
            return os.path.samestat(before, os.fstat(stream.fileno())) and _verify(stream, lane, phase)
    except (OSError, ValueError, TypeError, KeyError, OverflowError, RecursionError):
        return False
