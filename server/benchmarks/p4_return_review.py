"""Analyze a complete isolated 8-lane ABBA run, keeping response and overlap separate."""
from __future__ import annotations

import argparse
from collections import defaultdict
from hashlib import sha256
import json
from pathlib import Path

import numpy as np


def require(value):
    if not value:
        raise ValueError("invalid or incomplete return evidence")


def stats(sequence):
    a = np.asarray(sequence)
    require(a.size and np.isfinite(a).all())
    return dict(n=len(a), mean=float(a.mean()), p95=float(np.percentile(a, 95)),
                p99=float(np.percentile(a, 99)), maximum=float(a.max()))


def batches(rows, lane, mode, groups):
    phase, = lane["phases"]
    worker = phase["model_worker"]
    require(worker["model_return"] == mode and worker["exitcode"] == 0
            and worker["model_contract"] == lane["contract"]
            and worker.get("handoff_peak", 0) == int(mode == "direct"))
    i = count = size = 0
    previous = None
    while i < len(rows):
        head = rows[i]
        n = head["batch"]
        require(head["batch_id"] == i + 1 and head["model_version"] == lane["contract"]
                and 1 <= n <= 16 and i+n <= len(rows))
        require(head["event_ids"] == [
            sha256(f"decision-v1:{lane['run']}:{lane['contract']}:{seq}".encode()).hexdigest()
            for seq in range(i+1, i+n+1)])
        for row in rows[i:i+n]:
            require(row["batch"] == n and row["batch_wait_ms"] == 0
                    and abs(row["sent"] + (row["source_ms"] + row["queue_ms"])/1000 - head["model_begin"]) < 1e-6
                    and abs(row["response_ms"] - (head["matched"]-head["model_end"])*1000) < 1e-4)
        start = head["model_begin"]
        if previous is not None:
            gap = start - previous["model_end"]
            require(start >= previous["decoded"] and gap >= 0)
            groups["gap"].append(gap*1000)
            groups["overlap"].append(int(start < previous["resumed"]))
            # First input available before completion, using the post-put clock
            # so a blocked producer cannot be mistaken for an available group.
            if head["sent"] + (head["source_ms"] + head["source_put_ms"])/1000 <= previous["model_end"]:
                groups["busy_gap"].append(gap*1000)
                groups["busy_overlap"].append(int(start < previous["resumed"]))
        times = [head[k] for k in ("model_end", "encoded", "written", "result_read",
                                    "decoded", "resumed", "matched", "distributed")]
        end, encoded, written, read, decoded, resumed, matched, distributed = times
        require(start <= end <= encoded <= written and encoded <= read <= decoded <= resumed <= matched <= distributed)
        # Pipe read may finish before send_bytes returns. Preserve that signed
        # delta separately and clip the overlap only for additive attribution.
        groups["read_signed"].append((read-written)*1000)
        times[2] = min(written, read)
        for key, value in zip(("encode", "write", "read", "decode", "resume", "match", "publish"),
                              np.diff(times), strict=True):
            groups[key].append(value*1000)
        groups["parent"].append((read-end)*1000)
        groups["total"].append((distributed-end)*1000)
        groups["bytes"].append(head["result_bytes"])
        groups["blocked"].append(max(0, head.get("read_admitted", end)-end)*1000)
        groups["join"].append((head["checked"]-matched)*1000)
        if mode == "direct":
            require(decoded <= head["reply_checked"] <= resumed)
            groups["checked_to_resume"].append((resumed-head["reply_checked"])*1000)
        previous = head
        i += n
        count += 1
        size += head["result_bytes"]
    require(size == worker["result_bytes"] and count == worker["batches"] and i == len(rows))


def review(path):
    report = json.loads(path.read_bytes())
    mode = report["config"].get("model_return")
    lanes = report["lanes"]
    require(report["complete"] and not report["error_rate"] and report["verified"] == 244096
            and len(lanes) == 8 and report["checkpoint_ms"] == 5000)
    epoch, = {l["phases"][0]["send_epoch"] for l in lanes}
    spans, groups, tail = defaultdict(list), defaultdict(list), defaultdict(list)
    for index, lane in enumerate(lanes, 1):
        phase, = lane["phases"]
        at = phase["seal_at"]
        require(phase["savepoint"] and phase["input_committed"] == phase["input_target"]
                and phase["checkpoints"]["failed"] == 0 and phase["stream_proof"]["matched"])
        for k, v in dict(seal=lane["seal_to_final_ms"], marker=(at["transaction_marker"]-at["fast_marker"])*1000,
                         wal=phase["stream_proof"]["wal_ms"], recheck=phase["incremental"]["recheck_ms"],
                         remaining=lane["verified"]-phase["incremental"]["checked_at_seal"],
                         finalize=phase["final_profile"]["finalize_ms"],
                         audit_to_final=(at["visible"]-at["audit_ready"])*1000,
                         stop=phase["stop_ms"], barrier=phase["commit_wait_ms"],
                         checkpoint=phase["final_checkpoint_ms"]).items():
            tail[k].append(v)
        archive = lane["sample_archive"]
        data = (path.parent/archive["file"]).read_bytes()
        require(sha256(data).hexdigest() == archive["sha256"])
        rows = list(map(json.loads, data.splitlines()))
        require(len(rows) == lane["verified"])
        if mode:
            batches(rows, lane, mode, groups)
        for seq, row in enumerate(rows, 1):
            require(seq == row["seq"])
            spans["lane"].append(index)
            spans["t"].append(row["sent"]-epoch)
            for k in ("committed_ms","planned_to_committed_ms","ack_ms","queue_ms","response_ms","model_ms",
                      "verified_wait_ms","journal_ms","schedule_lag_ms","journal_queue_ms","journal_resume_ms",
                      "transaction_ms","preview_ms","feature_compute_ms","ordered_commit_ms"):
                spans[k].append(row[k])
            spans["delivery"].append((row["committed_at"]-row["durable"])*1000)
            spans["paired_ms"].append(row["join_ms"] - row["verified_wait_ms"] - row["response_ms"])
            spans["after_ack"].append(row["source_ms"] - row["ack_ms"])
    arrays = {k: np.asarray(v) for k,v in spans.items()}
    t, lane, duration = arrays["t"], arrays["lane"], arrays["committed_ms"]
    windows = {}
    for k, keep in dict(cold3=t<3, cold10=t<10, steady=t>=10, full=t>=0).items():
        active = duration[keep]
        p95 = [np.percentile(duration[keep & (lane==i)],95) for i in range(1,9)]
        windows[k] = dict(**stats(active), worst=float(max(p95)), worst_lane=int(np.argmax(p95))+1,
                          ge100=int((active>=100).sum()))
    middle = int(np.argmin(abs(duration - windows["full"]["p95"])))
    target = int(lane[middle])
    target_lane = lanes[target-1]
    seq = int((lane[:middle+1] == target).sum())
    data = (path.parent/target_lane["sample_archive"]["file"]).read_bytes()
    sample = json.loads(data.splitlines()[seq-1])
    if mode:
        for line in data.splitlines()[max(0,seq-16):seq]:
            batch = json.loads(line)
            if "batch_id" in batch and batch["seq"]+batch["batch"]>seq:
                sample["return_trace"] = {k:v for k,v in batch.items()
                                          if k in {"model_begin","model_end","encoded","written","result_read",
                                                   "decoded","reply_checked","resumed","matched","distributed"}}
                break
    return dict(run=path.parent.name, mode=mode, sample=sample, sample_lane=target, windows=windows,
                stages={k:stats(v) for k,v in arrays.items()}, batches={k:stats(v) for k,v in groups.items()},
                read_before_write=sum(x<0 for x in groups.get("read_signed", [])),
                tail={k:max(v) for k,v in tail.items()}, pending=sum(tail["remaining"]),
                digests=sorted({l["result_sha256"] for l in lanes}))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report", type=Path)
    print(json.dumps(review(parser.parse_args().report), indent=2, allow_nan=False))
