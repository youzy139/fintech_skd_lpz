"""Offline validation for paired delivery manifests and scalar receipts."""
from __future__ import annotations

from hashlib import sha256
import json
from math import isfinite
import os
import re
import stat


def _time(value):
    return type(value) in (float, int) and isfinite(value) and value >= 0


def _sha(value):
    return isinstance(value, str) and re.fullmatch("[0-9a-f]{64}", value)


def snapshot_root(binding, manifest, audit):
    """Canonical writer statement plus two fixed-width page file digests."""
    return sha256(b"snapshot-v1\0" + binding + bytes.fromhex(manifest) + bytes.fromhex(audit)).hexdigest()


def _fenced(lane, phase, manifest, audit):
    proof = phase["stream_proof"]
    fence = proof["fence"]
    binding = fence["binding"]
    raw = json.dumps(binding, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
    writer = phase["decision_worker"]
    targets = dict(enumerate(binding["targets"]))
    return (binding["run"] == lane["run"] and binding["contract"] == lane["contract"]
            and binding["epoch"] == phase["epoch"] and binding["count"] == lane["planned"]
            and binding["digest"] == proof["wal_digest"] == lane["final_sha256"]
            and _sha(binding["chain"]) and _sha(binding["source"])
            and binding["positions"] == writer["positions"] and _time(fence["open_ms"])
            and targets == {int(k): v for k, v in phase["input_target"].items()}
            and phase["input_committed"] == phase["input_target"]
            and fence["root"] == snapshot_root(raw, manifest, audit) == writer["snapshot_root"])


def _stream(state, audit, counts, offsets):
    if (type(state["cursor"]) is not int or state["cursor"] != audit["rows"]
            or state["digest"] != audit["digest"] or state["gaps"] != []
            or any(type(state[k]) is not int or state[k] != 0 for k in ("duplicates", "out_of_order"))
            or state["partition_counts"] != counts or state["partition_offsets"] != offsets
            or any(type(x) is not int for x in state["partition_counts"] + state["partition_offsets"])
            or not isinstance(state["reconnects"], list) or len(state["reconnects"]) > 2):
        return False
    previous, last = audit["replayed"], 0
    events = state["reconnects"]
    for index, event in enumerate(events):
        times = [last, event["lost_at"], event["connected_at"]]
        if (event["code"] not in (1001, 1006) or type(event["after"]) is not int
                or not previous <= event["after"] < audit["rows"]):
            return False
        if "first_seq" in event:
            if type(event["first_seq"]) is not int or event["first_seq"] != event["after"] + 1:
                return False
            previous = event["first_seq"]
            times.append(event["resumed_at"])
        else:
            # A second loss before the first resumed row must reopen the same cursor.
            if ("resumed_at" in event or index + 1 == len(events)
                    or events[index + 1]["after"] != event["after"]):
                return False
            previous = event["after"]
        if not all(map(_time, times)) or times != sorted(times):
            return False
        last = times[-1]
    return True


def _paired(lane, phase, manifest, trace, wal, once):
    proof = phase["stream_proof"]
    audit = phase["incremental"]
    total = audit["rows"]
    final_fence = once and total == lane["planned"]
    if (once and not wal or ("fence" in proof) != final_fence
            or ("snapshot_root" in phase["decision_worker"]) != final_fence):
        return False
    if wal:
        if ("control_ms" in proof or phase["http_audit_ms"] != 0
                or proof["wal_digest"] != audit["digest"] or proof["wal_rows"] != total
                or not _sha(proof["wal_business_sha256"])
                or total == lane["planned"] and proof["wal_business_sha256"] != lane["result_sha256"]):
            return False
        check = proof["wal_ms"]
    else:
        check = proof["control_ms"]
        if "wal_ms" in proof or not 0 < phase["http_audit_ms"] <= check:
            return False
    if (proof["matched"] is not True or proof["digest"] != audit["digest"]
            or proof["rows"] != total or proof["start"] != audit["replayed"] or proof["pages"] != audit["pages"]
            or any(type(proof[k]) is not int for k in ("rows", "start", "pages"))
            or not _time(check) or check <= 0 or not _time(proof["proof_ms"])
            or check + proof["proof_ms"] > audit["recheck_ms"] + 1e-5):
        return False
    file_hash, prefixes, receipts = sha256(), sha256(), sha256()
    counts, offsets = [0] * 7, [0] * 7
    # The recovery probe inserts one physical duplicate before the new epoch.
    # It may produce a gap in exactly one partition, or follow its last quote.
    gaps = 0
    for after in range(0, total, 100):
        end = min(total, after + 100)
        line = manifest.readline(4097)
        receipt = trace.readline(4097)
        if len(line) > 4096 or len(receipt) > 4096:
            return False
        entry = json.loads(line)
        file_hash.update(line)
        receipts.update(receipt)
        if (line != json.dumps(entry, sort_keys=True, separators=(",", ":"), allow_nan=False).encode() + b"\n"
                or entry["run"] != lane["run"] or entry["contract"] != lane["contract"]
                or entry["epoch"] != phase["epoch"] or entry["first"] != after + 1 or entry["last"] != end
                or entry["rows"] != end - after or len(entry["positions"]) != 7
                or any(type(entry[k]) is not int for k in ("epoch", "first", "last", "rows"))
                or entry["audit_sha256"] != sha256(receipt).hexdigest()
                or entry["digest"] != json.loads(receipt)["digest"]
                or not all(_sha(entry[k]) for k in ("segment_sha256", "outbox_sha256", "digest"))):
            return False
        prefixes.update(bytes.fromhex(entry["digest"]))
        for part, (first, last, size) in enumerate(entry["positions"]):
            if any(type(n) is not int or n < 0 for n in (first, last, size)):
                return False
            if size == 0:
                if first or last:
                    return False
                continue
            if first <= offsets[part] or size > last - first + 1:
                return False
            gaps += last - offsets[part] - size
            offsets[part] = last
            counts[part] += size
        if sum(counts) != end:
            return False
    if (manifest.read(1) or trace.read(1) or file_hash.hexdigest() != proof["manifest_sha256"]
            or prefixes.hexdigest() != proof["prefixes_sha256"] or gaps > int(bool(proof["start"]))
            or set(proof["streams"]) != {"PREVIEW", "COMMITTED"}):
        return False
    writer = phase["decision_worker"]["positions"]
    if (len(writer) != 7 or any(x < y for x, y in zip(writer, offsets))
            or sum(writer) != total + int(bool(proof["start"]))):
        return False
    if final_fence and not _fenced(lane, phase, file_hash.hexdigest(), receipts.hexdigest()):
        return False
    return all(_stream(state, audit, counts, offsets) for state in proof["streams"].values())


def verify_delivery(directory, lane, phase, *, wal=False, once=False):
    """Call only after checking the scalar trace for this run and epoch."""
    try:
        name = f"{lane['run']}.{phase['epoch']}"
        path = directory / (name + ".delivery.jsonl")
        before = path.lstat()
        if (phase["stream_proof"]["manifest"] != path.name
                or not stat.S_ISREG(before.st_mode) or before.st_nlink != 1 or path.is_symlink()
                or path.resolve(strict=True).parent != directory.resolve(strict=True)):
            return False
        with path.open("rb") as manifest, (directory / (name + ".audit.jsonl")).open("rb") as trace:
            return (os.path.samestat(before, os.fstat(manifest.fileno()))
                    and _paired(lane, phase, manifest, trace, wal, once))
    except (OSError, ValueError, TypeError, KeyError, OverflowError, RecursionError):
        return False
