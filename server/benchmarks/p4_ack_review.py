"""Signed ACK/model timing comparison. All inputs must be complete sibling archives."""
from __future__ import annotations

import argparse
from collections import Counter, deque
from hashlib import sha256
import json
from math import isclose
from pathlib import Path

from . import p4_capacity
from .p4_ladder import _percentile
from .p4_samples import _unique
from .p4_stream_ladder import _records


def timings(row, previous_ack):
    if "ingress_ms" not in row or "prior_ack_overlap_ms" not in row:
        raise ValueError("missing single-flight ingress clocks")
    sent, ack, ingress = row["sent"], row["ack_ms"], row["ingress_ms"]
    prior, lag = row["prior_ack_overlap_ms"], row["schedule_lag_ms"]
    ready = row.get("model_ready_ms", row["source_ms"])
    begin = ready + row["queue_ms"]
    end = begin + row["model_ms"]
    returned = end + row["response_ms"]
    checked = (row["checked"] - sent) * 1000
    visible = row["committed_ms"]
    if (not isclose(prior, max(0., (previous_ack - sent) * 1000), abs_tol=1e-5)
            or not 0 <= prior <= ingress <= min(ready, ack)
            or max(returned, row["preview_ms"], ack) > checked + 1e-5):
        raise ValueError("invalid ingress or confirmation timeline")
    return dict(committed=visible, planned=visible + lag, lag=lag, admission=row["admission_ms"],
                sender_late=max(0., lag - row["admission_ms"]), ingress=ingress, prior_ack=prior,
                ingress_after_prior=ingress - prior, ack=ack, after_ingress=ack - ingress,
                reread=row["source_ms"], queue=row["queue_ms"], model_begin=begin, model_end=end,
                model_return=returned, preview=row["preview_ms"], checked=checked,
                concurrent_inference=max(0., min(end, ack) - begin),
                concurrent_queue_and_inference=max(0., min(end, ack) - ready),
                verified_wait=row["verified_wait_ms"], full=row["journal_ms"],
                delivery=visible - row["durable_ms"])


class SendCredits:
    """Earliest possible send under the lane's 128 outstanding row bound."""

    def __init__(self):
        self.releases = deque(maxlen=128)
        self.previous = 0.

    def measure(self, row):
        sent, lag = row["sent"], row["schedule_lag_ms"]
        release = sent + row["ordered_commit_ms"] / 1000
        eligible = self.releases[0] if len(self.releases) == self.releases.maxlen else 0.
        if (not 0 <= self.previous <= sent <= release or lag < 0 or eligible > sent + 1e-8
                or self.releases and release < self.releases[-1] - 1e-8):
            raise ValueError("inconsistent ordered credit timeline")
        # A delayed row may not even reach acquire() until its scheduled
        # instant is long past. Measure prerequisites from the original due
        # time. Overlap with a late predecessor is charged to the credit first.
        credit = min(lag, max(0., lag - (sent - eligible) * 1000))
        blocked = min(lag, max(credit, lag - (sent - self.previous) * 1000))
        self.previous = sent
        self.releases.append(release)
        return dict(credit_late=credit, predecessor_late=blocked - credit, after_ready_late=lag - blocked)


def review(path, *, capacity=None):
    """Retain only the bounded first three seconds and one near-p95 example."""
    path = Path(path)
    if capacity is None:
        capacity = p4_capacity.analyze(path)
    raw = path.read_bytes()
    if (capacity.get("status") not in ("following", "overloaded")
            or sha256(raw).hexdigest() != capacity["report_sha256"]):
        raise ValueError("unverified or incomplete capacity report")
    report = json.loads(raw, object_pairs_hook=_unique)
    config = report["config"]
    if (config["runs"] != 8 or config["interval_ms"] != 16 or config["burst"] != 8
            or config["kafka_batch"] != 8 or config["kafka_inflight"] != 1 or not config["stagger"]
            or not config["business_commit"] or config.get("provisional") or config.get("restore")):
        raise ValueError("expected the isolated 4000/s plan")
    cold, near, distance = [], None, float("inf")
    totals = Counter()
    target = capacity["business_committed"]["p95_ms"]
    for index, lane in enumerate(report["lanes"], 1):
        phase, = lane["phases"]
        credits = SendCredits()
        prev = current = 0.
        for row in _records(path, lane, lane["planned"]):
            seq = row["seq"]
            at = row["sent"] + row["ack_ms"] / 1000
            if (seq - 1) % 8 == 0:
                prev, current = current, at
            if abs(current - at) > 1e-8:
                raise ValueError("non-atomic ACK group")
            values = timings(row, prev)
            values.update(credits.measure(row))
            totals.update(rows=1, started_before_ack=values["model_begin"] < values["ack"],
                          computed_before_ack=values["model_end"] < values["ack"],
                          proof_after_full=values["reread"] > row["durable_ms"],
                          proof_after_check=values["reread"] > values["checked"],
                          lag_ms=values["lag"], credit_late_ms=values["credit_late"],
                          predecessor_late_ms=values["predecessor_late"], after_ready_late_ms=values["after_ready_late"],
                          ingress_ms=values["ingress"], prior_ack_ms=values["prior_ack"],
                          concurrent_inference_ms=values["concurrent_inference"])
            if (seq - 1) // 8 * 16 + phase["offset_ms"] < 3000:
                cold.append(values)
            if abs(values["committed"] - target) < distance:
                distance = abs(values["committed"] - target)
                names = p4_capacity._OVERLAP_FLOW if "model_ready_ms" in row else p4_capacity._FLOW
                near = dict(lane=index, clocks_ms=values, sample=row,
                            spans_ms=dict(zip(names, p4_capacity._flow(row), strict=True)))
    if len(cold) != 12_000 or totals["rows"] != report["verified"]:
        raise ValueError("incomplete schedule")
    return dict(report_sha256=capacity["report_sha256"], ack_overlap=config.get("ack_overlap", False),
                totals=dict(totals), near_p95=near, planned_3s_rows=len(cold),
                planned_3s_p95_ms={k: _percentile([r[k] for r in cold], .95) for k in cold[0]},
                planned_3s_slow=sum(r["committed"] >= 100 for r in cold))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report", type=Path)
    print(json.dumps(review(parser.parse_args().report), allow_nan=False, indent=2))
