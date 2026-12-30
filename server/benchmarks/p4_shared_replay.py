"""Offline paired replay of a verified writer trace. Not a live P4 result."""
from __future__ import annotations

import argparse
from collections import Counter, deque
from contextlib import closing
from datetime import date, timedelta
from hashlib import sha256
from itertools import islice
import json
from math import isfinite
from pathlib import Path
from time import perf_counter as clock, sleep
from uuid import uuid4

import numpy as np

from app.services.replay import ReplayDataCatalog
from market_core.ingestion.assets import AssetRepository
from .p4_lane_process import archived_rows
from .p4_partitioned import QuotePlan
from .p4_realtime import input_digest
from .p4_shared_writer import Lane, Packet, SharedWriter
from .preview_commit import _infer
from .preview_stream import _encode, prepare
from .preview_vector import VectorPreview


def _source(catalog, config, path, info, n):
    day = date.fromisoformat(info["day"])
    run = info["run"]
    seed, base, engine = prepare(catalog, config, day, run)
    seed["partitions"] = list(range(7))
    plan = QuotePlan(base, info["planned"])
    history = catalog.input_version(day - timedelta(days=1))
    contract = sha256(_encode([seed, history, config["model"], config["alerts"]])).hexdigest()
    if (info["contract"] != contract or info["history"] != history or input_digest(plan) != info["input_sha256"]
            or info["sample_archive"]["file"] != run + ".samples.jsonl" or info["planned"] != info["verified"]):
        raise ValueError("source binding mismatch")
    lane = Lane(seed, contract, plan)
    # archived_rows hashes the entire file before yielding a single sample.
    samples = list(islice(archived_rows(path.parent, info), n))
    model = VectorPreview(engine, batch_limit=16)
    arrived, packets = {}, []
    chain = sha256(_encode(seed)).digest()
    while len(packets) < n:
        i = len(packets)
        first = samples[i]
        at, batch = first["writer_queued"], first["batch"]
        if not isfinite(at) or not 1 <= batch <= 16 or packets and at < packets[-1][0]:
            raise ValueError("invalid writer trace")
        group = []
        for quote in plan[i:min(i + batch, n)]:
            chain = sha256(chain + _encode(quote)).digest()
            group.append((quote, chain.hex(), 0))
        for (quote, *_), fact in zip(group, _infer(model, arrived, group)[0], strict=True):
            sample = samples[len(packets)]
            if (sample["writer_queued"] != at or sample["batch"] != batch
                    or not sample["checked"] <= at <= sample["durable"]):
                raise ValueError("inconsistent batch readiness")
            part, offset = sample["partition"], sample["offset"]
            fact.update(kafka_partition=part, kafka_offset=offset)
            # The archived timing stream has no Flink features. Reconstruct a
            # compatible window, with the actual Kafka position, for this test.
            fact["features"]["sample_count"] = int(fact["features"]["sample_count"])
            window = dict(quote, complete=False, partition=part, offset=offset, compute_ns=0,
                          features=fact["features"])
            del window["kind"]
            packets.append((at, Packet(run, quote["seq"], _encode(fact), _encode(window))))
    return lane, packets


def _quantiles(values):
    return dict(zip(("mean", "p50", "p95", "p99", "max"),
                    map(float, [np.mean(values), *np.percentile(values, (50, 95, 99, 100))]), strict=True))


def replay(path, lanes, timeline, cross):
    groups, waits, commits = [], [], []
    first = timeline[0][0]
    scheduled = {(p.run, p.seq): (at - first, p) for at, p in timeline}
    if len(scheduled) != len(timeline):
        raise ValueError("duplicate timeline")
    counters = Counter()
    options = dict(cross=cross, max_rows=32, max_bytes=256 * 1024)
    with closing(SharedWriter(path, lanes, create=True, **options)) as writer:
        lease = writer.acquire()
        planned = {lane.run: deque() for lane in lanes}
        for at, packet in timeline:
            planned[packet.run].append((at - first, packet))
        backpressure = 0
        pending = 0
        start = clock()
        renewed = start
        while len(waits) < len(timeline):
            now = clock()
            if now - renewed >= 5:
                lease = writer.renew(lease)
                renewed = now
            if not pending:
                remaining = min(queue[0][0] for queue in planned.values() if queue) - (now - start)
                if remaining > 0:
                    sleep(remaining)  # Idle writer waits only for the next arrival.
                    continue
            cutoff = clock() - start
            for queue in planned.values():
                while queue and queue[0][0] <= cutoff:
                    try:
                        if not writer.offer(lease, queue[0][1]):
                            raise ValueError("duplicate replay")
                    except BufferError:
                        backpressure += 1
                        break
                    queue.popleft()
                    pending += 1
            group = writer.flush(lease)
            done = clock() - start
            if group is None:
                raise ValueError("missing prefix")
            commits.append(group.commit_ms)
            groups.append(dict(ready=group.ready, bytes=group.size, lanes=len(group.receipts),
                               rows=sum(map(len, group.receipts.values())), commit_ms=group.commit_ms,
                               finished_s=done, first={k: rows[0][0] for k, rows in group.receipts.items()}))
            for run, receipts in group.receipts.items():
                for proof in receipts:
                    counters[run] += 1
                    delay = done - scheduled[(run, proof[0])][0]
                    if delay < 0 or proof[0] != counters[run]:
                        raise ValueError("unexpected delivery order")
                    waits.append(delay * 1000)
                    pending -= 1
        elapsed = clock() - start
        writer.release(lease)
    with path.with_suffix(".jsonl").open("xb") as stream:
        for group in groups:
            stream.write(_encode(group) + b"\n")
    with closing(SharedWriter(path, lanes, create=False, **options)) as check:
        lease = check.acquire()
        restored = {}
        for run, (cursor, digest) in check.state.items():
            if cursor.seq != counters[run]:
                raise ValueError("missing durable rows")
            for seq, raw in check.db.execute("SELECT seq,payload FROM facts WHERE run=?", (run,)):
                if raw != scheduled[run, seq][1].payload:
                    raise ValueError("wrong persisted payload")
            restored[run] = dict(rows=cursor.seq, digest=digest.hex(), positions=cursor.positions)
        check.release(lease)
    return dict(name=path.stem, **options, elapsed_s=elapsed, restored=restored,
                rows=len(waits), groups=len(groups), commits_per_s=len(groups) / elapsed,
                backpressure_lane_turns=backpressure,
                cross_groups=sum(g["lanes"] > 1 for g in groups),
                ready_rows=_quantiles([g["ready"] for g in groups]),
                group_rows=_quantiles([g["rows"] for g in groups]), commit_ms=_quantiles(commits),
                commit_ms_per_row=sum(commits) / len(waits), ready_to_receipt_ms=_quantiles(waits))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report", type=Path)
    parser.add_argument("--data", type=Path, default=Path("competition-data"))
    parser.add_argument("--rows", type=int, default=2048, choices=range(32, 4097), metavar="32..4096")
    args = parser.parse_args()
    server = Path(__file__).resolve().parents[1]
    root = server / "data" / ("shared-writer-" + uuid4().hex)
    root.mkdir()
    print(root, flush=True)
    raw = args.report.read_bytes()
    source = json.loads(raw)
    if (source["complete"] is not True or source["error_rate"] or not source["config"]["direct_delivery"]
            or source["config"]["merge_ms"] or source["config"]["restore"] or len(source["lanes"]) != 8):
        raise ValueError("expected complete eight-lane zero-wait writer trace")
    report = dict(complete=False, p4_closed=False, scope="offline-reconstructed-windows",
                  source_report_sha256=sha256(raw).hexdigest(), rows_per_lane=args.rows, runs=[])
    try:
        config = json.loads((server / "config.example.json").read_bytes())
        repo = AssetRepository(args.data)
        catalog = ReplayDataCatalog([repo.load(m) for m in repo.catalog()])
        lanes, timeline = [], []
        for info in source["lanes"]:
            lane, packets = _source(catalog, config, args.report, info, args.rows)
            lanes.append(lane)
            timeline.extend(packets)
            print("prepared", lane.run, len(packets), flush=True)
        timeline.sort(key=lambda p: p[0])
        report["scheduled_span_s"] = timeline[-1][0] - timeline[0][0]
        for i, cross in enumerate((False, True, True, False)):
            path = root / f"{i}-{'cross' if cross else 'single'}.sqlite"
            result = replay(path, lanes, timeline, cross)
            report["runs"].append(result)
            if report["runs"][0]["restored"] != result["restored"]:
                raise ValueError("replay digests differ")
            print(path.name, result["groups"], result["ready_to_receipt_ms"], flush=True)
        report["complete"] = True
    finally:
        with (root / "report.json").open("x", encoding="utf-8") as stream:
            json.dump(report, stream, indent=2, allow_nan=False)


if __name__ == "__main__":
    main()
