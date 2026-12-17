"""Offline read-only audit of an isolated confirmation experiment."""
from __future__ import annotations

from hashlib import sha256
import json
from pathlib import Path
import sqlite3

from .compare_compute_ahead import distribution, summarize


def audit(root: Path):
    report = json.loads((root / "report.json").read_text(encoding="utf-8"))
    digests, metrics = summarize(root, True, report["restore"])
    if "confirmation" not in report:
        return digests, metrics
    service = report["confirmation"]
    first_exit = {"before": 81, "after": 82}.get(report["crash"])
    if not service["complete"] or service["exits"] != ([first_exit, 0] if first_exit else [0]):
        raise ValueError("unverified worker exit")
    events = [json.loads(row) for row in (root / "events.jsonl").read_text(encoding="utf-8").splitlines()]
    expected = {(e["run"], e["day"]): e for e in events}
    times = {(r["run"], r["day"]): r for r in service["receipts"]}
    if times.keys() != expected.keys() or len(times) != len(service["receipts"]):
        raise ValueError("receipt set mismatch")
    db = sqlite3.connect((root / "ledger.sqlite").resolve().as_uri() + "?mode=ro", uri=True)
    try:
        if db.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
            raise ValueError("damaged ledger")
        rows = db.execute("""SELECT r.run,r.day,r.kind,r.offset,r.digest,r.value,r.conflict,
                                    MIN(d.offset),MAX(d.offset),COUNT(d.offset)
                             FROM receipts r LEFT JOIN deliveries d USING(run,kind,day)
                             GROUP BY r.run,r.kind,r.day""").fetchall()
        if db.execute("PRAGMA foreign_key_check").fetchall():
            raise ValueError("orphaned deliveries")
    finally:
        db.close()
    seen = set()
    for run, day, kind, offset, digest, value, conflict, first, last, count in rows:
        key = run, day
        if key not in expected or kind not in ("candidate", "out") or first != offset or count < 1 or last < first:
            raise ValueError("invalid delivery")
        if conflict or digest != sha256(value).hexdigest() or times[key]["digest"] != digest:
            raise ValueError("unmatched window")
        event = json.loads(value)
        if event["run_id"] != run or event["event_time"] != day:
            raise ValueError("cross-run window")
        if kind == "out":
            if expected[key]["offset"] != offset or times[key]["offset"] != offset:
                raise ValueError("offset discrepancy")
            if times[key]["confirmed_ms"] > expected[key]["input_to_accepted_ms"]:
                raise ValueError("model accepted before durable confirmation")
        seen.add((run, day, kind))
    if len(seen) != 2 * len(expected):
        raise ValueError("missing confirmation")
    metrics.update(durable=len(seen), replayed=service["replays"], duplicates=service["duplicates"],
                   recovery_ms=service.get("recovery_ms"), exits=service["exits"],
                   prepared_ms=distribution([r["prepared_ms"] for r in times.values()]),
                   confirmed_ms=distribution([r["confirmed_ms"] for r in times.values()]))
    return digests, metrics


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("runs", nargs="+", type=Path)
    reference = None
    complete = True
    for folder in parser.parse_args().runs:
        result, summary = audit(folder)
        if reference is None:
            reference = result
        summary["digest_differences"] = sorted(k for k in reference.keys() | result.keys()
                                               if result.get(k) != reference.get(k))
        complete = complete and not summary["digest_differences"]
        print(json.dumps({"run": folder.name, **summary}, allow_nan=False))
    raise SystemExit(int(not complete))
