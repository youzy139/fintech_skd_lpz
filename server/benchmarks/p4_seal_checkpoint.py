"""Evidence for the opt-in, post-fast-marker final checkpoint experiment."""
from __future__ import annotations

from math import isfinite


def valid_config(config):
    return (config.get("stream_proof") in ("wal", "once") and config.get("source_commit") == "wake"
            and config.get("isolation") == "process" and config.get("model") == "pipe"
            and config.get("limit") == config.get("merge_rows") == 16
            and config.get("merge_ms") == config.get("max_wait_ms") == 0
            and config.get("kafka_inflight") == config.get("audit_stride") == 1
            and config.get("kafka_batch") == config.get("source_batch") == config.get("burst") == 8
            and config.get("fetch") == "drain" and config.get("buffer_ms") == 5
            and config.get("runs") == (1 if config.get("restore") else 8)
            and (config.get("restore") or config.get("interval_ms") == 16 and config.get("prime")
                 and config.get("stagger"))
            and all(config.get(k) is True for k in ("incremental_audit", "business_commit", "audit_delta",
                                                    "source_pipeline", "direct_delivery", "vector"))
            and "receive_buffer" not in config
            and not any(config.get(k) for k in ("seal_pipeline", "trace_join", "ack_overlap", "warmup",
                                                "deploy_pairs", "provisional", "source_ready", "source_clock")))


def _attribution(proof, times):
    # Compare wall times only within the shared Linux VM. An earlier checkpoint
    # whose tasks were still acknowledging during seal could contain the marker.
    # Retain ambiguous races separately rather than credit them to the request.
    marker_ms = proof["marker_ns"] // 1_000_000
    if times["transaction_marker"] < proof["requested_at"]:
        return "before_request"
    if (proof["previous_ack_ms"] >= proof["seal_send_started_ns"] // 1_000_000
            or marker_ms <= proof["last_ack_ms"]):
        return "earlier_possible"
    if proof["next_ack_ms"] is not None and proof["next_ack_ms"] <= marker_ms:
        return "later_possible"
    return "target_only"


def _check(stage):
    proof, times = stage["seal_checkpoint"], stage["seal_at"]
    timeline = [times["sent"], times["fast_marker"], times["source_checked"],
                proof["requested_at"], proof["completed_at"]]
    if (not all(type(x) in (int, float) and isfinite(x) and x > 0
                for x in (*timeline, times["transaction_marker"]))
            or timeline != sorted(timeline) or times["transaction_marker"] < times["fast_marker"]
            or not isinstance(proof["request_id"], str) or not proof["request_id"]
            or not stage["checkpoints"]["completed"] or stage["checkpoints"]["failed"]
            or stage["input_target"] != stage["input_committed"]
            or len(stage["input_target"]) != 7 or stage["offset_polls"][-1]["remaining"] != [0] * 7
            or any(type(offset) is not int or offset < 2 for offset in stage["input_target"].values())
            or any(type(proof[k]) is not int or proof[k] <= 0 for k in (
                "seal_send_started_ns", "marker_ns", "marker_offset", "checkpoint_id", "previous_ack_ms",
                "trigger_ms", "last_ack_ms", "subtasks", "acknowledged", "barrier_checked_ns"))
            or not proof["previous_ack_ms"] <= proof["trigger_ms"] <= proof["last_ack_ms"]
            or proof["subtasks"] != proof["acknowledged"]
            or proof["next_ack_ms"] is not None and not (
                type(proof["next_ack_ms"]) is int and proof["next_ack_ms"] >= proof["last_ack_ms"])
            or not proof["seal_send_started_ns"] <= proof["marker_ns"] <= proof["barrier_checked_ns"]
            or not proof["seal_send_started_ns"] <= stage["offset_barrier_ns"] <= proof["barrier_checked_ns"]
            or proof["attribution"] != _attribution(proof, times)):
        raise ValueError("invalid final checkpoint evidence")


def record_checkpoint(stage, state):
    proof = stage["seal_checkpoint"]
    completed = [row for row in state["history"] if row["status"] == "COMPLETED" and not row["is_savepoint"]]
    target = proof["checkpoint_id"]
    # Never substitute the latest periodic checkpoint for the triggered one.
    matches = [r for r in completed if r["id"] == target]
    previous = [r["latest_ack_timestamp"] for r in completed if r["id"] < target]
    later = [r["latest_ack_timestamp"] for r in completed if r["id"] > target]
    if len(matches) != 1 or not previous:
        raise ValueError("cannot identify the seal checkpoint and its predecessor")
    row, = matches
    proof.update(previous_ack_ms=max(previous), next_ack_ms=min(later, default=None),
                 trigger_ms=row["trigger_timestamp"], last_ack_ms=row["latest_ack_timestamp"],
                 subtasks=row["num_subtasks"], acknowledged=row["num_acknowledged_subtasks"])
    proof["attribution"] = _attribution(proof, stage["seal_at"])
    _check(stage)


def verify_lane(lane, restore):
    phases = lane["phases"]
    if len(phases) != (2 if restore else 1) or restore and "seal_checkpoint" in phases[0]:
        raise ValueError("unexpected checkpoint on unsealed prefix")
    stage = phases[-1]
    _check(stage)
    offset = stage["seal_checkpoint"]["marker_offset"]
    seal = lane["seal"]
    topic = f"marketlens.rt.{lane['run']}.inc-partitioned-out"
    if (not stage["savepoint"] or seal["complete"] is not True or seal["kind"] != "final"
            or seal["accepted_quotes"] != lane["verified"]
            or set(stage["input_target"]) != {str(i) for i in range(7)}
            or sum(stage["input_target"].values()) != lane["verified"] + 14 + 2 * int(restore)
            or seal["run_id"] != lane["run"] or seal["partition_count"] != 7
            or not seal["duplicates"] == seal["late"] == int(restore)
            or not lane["verified"] <= offset < stage["tails"][topic]
            or max(stage["seal_at"]["transaction_marker"], stage["seal_checkpoint"]["completed_at"])
               > stage["seal_at"]["stopped_and_drained"]
            or restore and not stage["checkpoints"]["restored"]):
        raise ValueError("incomplete post-checkpoint seal")
    if restore:
        for prefix in (phases[0], stage["post_seal_barrier"]):
            if (prefix["input_target"] != prefix["input_committed"] or len(prefix["input_target"]) != 7
                    or prefix["offset_polls"][-1]["remaining"] != [0] * 7 or prefix["checkpoints"]["failed"]
                    or not prefix["checkpoints"]["completed"]):
                raise ValueError("missing duplicate or late input checkpoint")
