"""Reconcile a post-barrier snapshot, its two HTTP/WS projections and scalar receipts."""
from __future__ import annotations

from contextlib import closing
from hashlib import sha256
import json
import os
from time import perf_counter as clock

from .p4_audit_process import PAGE
from .p4_decision import check_delivery
from .p4_gateway import check_item, page, page_session
from .preview_stream import _encode


def _read(base, session, run, kind, after, stop, end):
    result = page(base, run, kind, after, fast=True, session=session)
    if (type(result["next_cursor"]) is not int or result["next_cursor"] != stop
            or result["done"] is not (stop == end) or len(result["items"]) != stop - after):
        raise ValueError("invalid durable page boundary")
    return result["items"]


def _receipt(trace, run, contract, epoch, pid, stop, end, digest):
    line = trace.readline(4096)
    if not line.endswith(b"\n"):
        raise ValueError("missing scalar page receipt")
    entry = json.loads(line)
    if (_encode(entry) + b"\n" != line or entry["run"] != run or entry["contract"] != contract
            or entry["epoch"] != epoch or entry["pid"] != pid or entry["rows"] != stop
            or not stop <= entry["visible"] <= end or entry["digest"] != digest):
        raise ValueError("scalar page receipt differs from snapshot")
    return line


def reconcile(base, service, spool, seed, end, stage, cancelled, proof, root):
    """One read-only WAL snapshot, one live pair of HTTP pages, no history-sized list."""
    started = clock()
    run, contract, epoch = seed["run_id"], service.contract, stage["epoch"]
    info = stage["incremental"]
    pages = (end + PAGE - 1) // PAGE
    filename = f"{run}.{epoch}.audit.jsonl"
    if (end < 1 or root is None or "decision_worker" not in stage or service.run != run
            or len(spool.decisions) != end or info["progress_file"] != filename
            or proof["rows"] != end or info["rows"] != end or proof["pages"] != pages or info["pages"] != pages
            or proof["exitcode"] != 0 or proof["pid"] <= 0 or proof["pid"] == os.getpid()):
        raise ValueError("unconfirmed decision or scalar process audit")
    full, business, manifest = sha256(), sha256(), sha256()
    counts = [0] * len(seed["partitions"])
    offsets = [0] * len(counts)
    preview_s = committed_s = check_s = 0.
    previous_epoch = 0
    with (closing(service.journal.iter_verified_bytes()) as rows, page_session(base) as session,
          (root / filename).open("rb") as trace):
        for after in range(0, end, PAGE):
            if cancelled is not None and cancelled.is_set():
                raise InterruptedError("segmented audit cancelled")
            stop = min(end, after + PAGE)
            before = clock()
            preview = _read(base, session, run, "PREVIEW", after, stop, end)
            received = clock()
            committed = _read(base, session, run, "COMMITTED", after, stop, end)
            checking = clock()
            preview_s += received - before
            committed_s += checking - received
            for i, (item, durable) in enumerate(zip(committed, preview, strict=True), after + 1):
                check_item(item, run, contract, i, "COMMITTED", i)
                check_delivery(item, run, contract, i)
                if (not previous_epoch <= item["commit_epoch"] <= epoch
                        or _encode(item["payload"]) != _encode(durable["payload"])
                        or sha256(_encode(item)).digest() != spool.decisions[i - 1]):
                    raise ValueError("committed receipt differs from WS or durable preview")
                previous_epoch = item["commit_epoch"]
            check_s += clock() - checking
            for seq, item in enumerate(preview, after + 1):
                check_item(item, run, contract, seq, "PREVIEW", seq)
                last, raw = next(rows, (None, None))
                if last is None:
                    raise ValueError("missing Journal row")
                part, offset = spool.positions[seq]
                if (_encode(item["payload"]) != raw or sha256(raw).digest() != spool.visible[seq - 1]
                        or (part, offset) != (last["kafka_partition"], last["kafka_offset"])
                        or not 0 <= part < len(counts) or offset <= offsets[part]):
                    raise ValueError("WebSocket, HTTP or Kafka position differs from Journal")
                counts[part] += 1
                offsets[part] = offset
                if seq > 1:
                    full.update(b"\n")
                    business.update(b"\n")
                full.update(raw)
                business.update(_encode({k: last[k] for k in ("day", "seq", "code", "features", "state", "alerts")}))
            manifest.update(_receipt(trace, run, contract, epoch, proof["pid"], stop, end, full.hexdigest()))
        # Exhaustion checks final WAL progress and the entire service_checks chain.
        if next(rows, None) is not None or trace.read(1):
            raise ValueError("unexpected Journal or scalar receipt tail")
    if cancelled is not None and cancelled.is_set():
        raise InterruptedError("segmented audit cancelled")
    if proof["digest"] != full.hexdigest() or info["digest"] != full.hexdigest():
        raise ValueError("incremental audit differs from final snapshot")
    finished = clock()
    info["recheck_ms"] = (finished - started) * 1000
    stage["seal_pipeline"] = dict(rows=end, pages=pages, digest=full.hexdigest(),
                                  manifest_sha256=manifest.hexdigest(), partition_counts=counts,
                                  partition_offsets=offsets, preview_http_ms=preview_s * 1000,
                                  committed_http_ms=committed_s * 1000, receipt_check_ms=check_s * 1000)
    stage.update(audit_worker=proof, audit_digest=full.hexdigest(),
                 segmented_audit_ms=(finished - info["started_at"]) * 1000,
                 http_audit_ms=(preview_s + committed_s + check_s) * 1000)
    return full.hexdigest(), business.hexdigest(), last
