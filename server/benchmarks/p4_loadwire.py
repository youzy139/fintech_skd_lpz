"""Isolated Nginx WebSocket ingress calibration. No broker, model, Journal or P4 claim."""
from __future__ import annotations

import argparse
import asyncio
from dataclasses import asdict
from datetime import date, datetime, timezone
from hashlib import sha256
import json
import multiprocessing as mp
import os
from pathlib import Path
import re
from time import perf_counter_ns, process_time, sleep
from uuid import uuid4

from .p4_gateway import gateway, lane_url, require_entry
from .p4_lane_barrier import make_barriers
from .p4_lane_process import _join
from .p4_loadgen import BIN, SECOND, Schedule, _summarize, _write
from .p4_partitioned import QuotePlan
from .preview_stream import _encode, prepare


def _container():
    if (not Path("/.dockerenv").is_file() or not Path("/results").is_dir()
            or not Path("/data/competition").is_dir() or not Path("/app/server/config.example.json").is_file()
            or not re.fullmatch("[0-9a-f]{40}", os.environ.get("MARKETLENS_GIT_REVISION", ""))):
        raise RuntimeError("requires the private P4 driver container")


def _url(index, run):
    if not re.fullmatch("[a-f0-9]{32}", run):
        raise ValueError("invalid wire run")
    return "ws" + lane_url("http://gateway:8080", index)[4:] + "/ingest/" + run


def _connect(index, run):
    _container()
    from websockets.asyncio.client import connect

    # A redirect must never turn a gateway error into a connection to another host.
    if not hasattr(connect, "process_redirect"):
        raise RuntimeError("unsupported WebSocket redirect policy")

    class Direct(connect):
        def process_redirect(self, exc):
            return exc

    return Direct(_url(index, run), proxy=None, compression=None, max_queue=2, max_size=1024,
                  open_timeout=10, close_timeout=3)


def _validate(cfg, frame):
    if (cfg.workers > 8 or len(cfg.lengths()) != 1 or type(frame) is not int or not 1 <= frame <= 64
            or (min(frame, cfg.quota) - 1) * 1000 >= cfg.quota * cfg.max_lag_ms):
        raise ValueError("expected up to eight single-run lanes and 1..64 rows within the lag budget")


def _due(cfg, index, row):
    return ((row * cfg.workers + index) * SECOND + cfg.rate - 1) // cfg.rate


def _frames(cfg, frame):
    # Never roll an unfilled tail into the next planned second.
    for second in range(cfg.seconds):
        stop = (second + 1) * cfg.quota
        for start in range(second * cfg.quota, stop, frame):
            yield start, min(stop, start + frame)


def _payload(plan, first, end):
    return b"".join(_encode(q) + b"\n" for q in plan[first:end])


class Meter:
    """One hash per planned second. Actual counts use receipt time, including drain."""
    def __init__(self, cfg, index, stream):
        self.cfg, self.index, self.stream = cfg, index, stream
        self.digest = sha256()
        self.data = dict(generated=0, frames=0, bytes=0, actual=[0] * (cfg.seconds + 1),
                         lag_hist=[0] * (cfg.max_lag_ms * 1_000_000 // BIN + 1), max_lag_ns=0)

    def add(self, payload, first, end, now):
        cfg, row = self.cfg, self.data
        elapsed = now - row["origin_ns"]
        if (first != row["generated"] or not first < end <= first + 64
                or elapsed < _due(cfg, self.index, end - 1) or now < row.get("last_ns", 0)):
            raise ValueError("unexpected frame cursor or clock")
        self.digest.update(payload)
        row.setdefault("first_ns", now)
        row.update(last_ns=now, frames=row["frames"] + 1, generated=end, bytes=row["bytes"] + len(payload))
        row["actual"][min(cfg.seconds, elapsed // SECOND)] += end - first
        # Every row is charged the oldest row's lateness, including frame formation.
        lag = elapsed - _due(cfg, self.index, first)
        row["max_lag_ns"] = max(row["max_lag_ns"], lag)
        hist = row["lag_hist"]
        hist[min(lag // BIN, len(hist) - 1)] += end - first
        if end % cfg.quota == 0:
            self.stream.write(_encode(dict(second=end // cfg.quota - 1, rows=cfg.quota,
                                           sha256=self.digest.hexdigest(), last_ns=now)) + b"\n")
            self.stream.flush()
            self.digest = sha256()
        if lag >= cfg.max_lag_ms * 1_000_000:
            raise TimeoutError("wire schedule debt exceeded")


class _Sink:
    def __init__(self, plan, cfg, frame, meter):
        self.plan, self.cfg, self.frame, self.meter = plan, cfg, frame, meter
        self.end, self.timeout = len(plan), cfg.seconds + 90
        self.ingress_failed, self.failure = asyncio.Event(), None

    async def ingest(self, socket):
        for first, end in _frames(self.cfg, self.frame):
            raw = await socket.receive_bytes()
            # Regenerate independently from the fixed plan; no sender bytes are shared.
            if raw != _payload(self.plan, first, end):
                raise ValueError("wire frame differs from its canonical quote sequence")
            self.meter.add(raw, first, end, perf_counter_ns())


async def _exchange(cfg, frame, index, run, base, barrier, sent, received):
    _container()
    barrier.bind(index)
    plan = QuotePlan([dict(q, run_id=run) for q in base], cfg.quota * cfg.seconds)
    sink = _Sink(plan, cfg, frame, received)
    streams = {run: sink}
    async with asyncio.timeout(cfg.seconds + 90), gateway({}, streams, port=8100 + index):
        async with _connect(index, run) as socket:
            require_entry(socket.response.headers, str(index))
            origin = round(await barrier.start_time(perf_counter_ns() / SECOND) * SECOND)
            sent.data["origin_ns"] = received.data["origin_ns"] = origin
            for first, end in _frames(cfg, frame):
                due = origin + _due(cfg, index, end - 1)
                await asyncio.sleep(max(0, due - perf_counter_ns()) / SECOND)
                while (remaining := due - perf_counter_ns()) > 0:
                    await asyncio.sleep(remaining / SECOND)
                if barrier.aborted or sink.ingress_failed.is_set():
                    raise InterruptedError("wire lane aborted") from sink.failure
                payload = _payload(plan, first, end)
                await socket.send(payload)
                sent.add(payload, first, end, perf_counter_ns())
            if (json.loads(await socket.recv()) != {"acknowledged": len(plan)} or streams
                    or sink.failure or received.data["generated"] != len(plan)):
                raise ValueError("missing local receipt")


def _worker(root, cfg, frame, index, run, base, barrier):
    lane = dict(index=index, pid=os.getpid(), run=run, port=8100 + index, complete=False)
    try:
        with (root / f"{index}.sent.jsonl").open("xb") as tx, (root / f"{index}.received.jsonl").open("xb") as rx:
            sent, received = Meter(cfg, index, tx), Meter(cfg, index, rx)
            lane.update(sent=sent.data, received=received.data)
            cpu = process_time()
            asyncio.run(_exchange(cfg, frame, index, run, base, barrier, sent, received))
            lane.update(active_cpu_s=process_time() - cpu, complete=True)
    except BaseException as exc:
        barrier.abort()
        lane["error"] = type(exc).__name__
        raise
    finally:
        lane["cpu_s"] = process_time()
        _write(root / f"{index}.json", lane)


def _verify(root, cfg, frame, lane):
    frames = cfg.seconds * ((cfg.quota + frame - 1) // frame)
    if (lane["sent"]["bytes"] != lane["received"]["bytes"] or lane["sent"]["frames"] != frames
            or lane["received"]["frames"] != frames or lane["sent"]["origin_ns"] != lane["received"]["origin_ns"]):
        raise ValueError("wire totals mismatch")
    witnesses = []
    for side in ("sent", "received"):
        path = root / f"{lane['index']}.{side}.jsonl"
        digest = sha256()
        segments = []
        last = lane[side]["first_ns"]
        with path.open("rb") as stream:
            for second in range(cfg.seconds):
                raw = stream.readline(1025)
                item = json.loads(raw)
                if (len(raw) > 1024 or raw != _encode(item) + b"\n" or item["second"] != second
                        or item["rows"] != cfg.quota or item["last_ns"] < last
                        or not re.fullmatch("[a-f0-9]{64}", item["sha256"])):
                    raise ValueError("invalid wire segment")
                digest.update(raw)
                last = item["last_ns"]
                segments.append(item["sha256"])
            if stream.read(1) or last != lane[side]["last_ns"]:
                raise ValueError("unexpected wire tail")
        lane[side]["trace_sha256"] = digest.hexdigest()
        witnesses.append(segments)
    if witnesses[0] != witnesses[1]:
        raise ValueError("wire segment digests differ")


def _summary(cfg, lanes, side):
    stats = _summarize(cfg, [{**lane[side], **{k: lane[k] for k in (
        "index", "pid", "exitcode", "complete", "active_cpu_s")}} for lane in lanes])
    stats["over_100k"] = stats.pop("encoder_over_100k")
    stats["rows"] = stats.pop("generated")
    stats["rows_per_second"] = stats.pop("generated_per_second")
    stats.pop("active_cpu_s")
    return stats


def _panel():
    from app.services.replay import ReplayDataCatalog
    from market_core.ingestion.assets import AssetRepository
    repo = AssetRepository(Path("/data/competition"))
    config = json.loads(Path("/app/server/config.example.json").read_bytes())
    catalog = ReplayDataCatalog([repo.load(m) for m in repo.catalog()])
    return prepare(catalog, config, date(2020, 4, 16), "0" * 32)[1]


def run(cfg, frame):
    _container()
    _validate(cfg, frame)
    root = Path("/results") / uuid4().hex
    root.mkdir(exist_ok=False)
    print(root, flush=True)
    start = perf_counter_ns()
    lanes, children = [], []
    runs = [uuid4().hex for _ in range(cfg.workers)]
    report = dict(scope="isolated Nginx WS + canonical receiver only; no Kafka, Flink or model",
                  p4_closed=False, complete=False, started=datetime.now(timezone.utc).isoformat(),
                  config=asdict(cfg), frame=frame, runs=runs, lanes=lanes, revision=os.environ["MARKETLENS_GIT_REVISION"],
                  source_sha256=sha256(Path(__file__).read_bytes()).hexdigest())
    try:
        base = _panel()
        report.update(day=base[0]["day"], daily_assets=len(base), panel_sha256=sha256(_encode(base)).hexdigest())
        if cfg.quota * cfg.seconds < len(base):
            raise ValueError("wire plan shorter than panel")
        ctx = mp.get_context("spawn")
        barrier, _ = make_barriers(ctx, cfg.workers)
        try:
            for i, run_id in enumerate(runs):
                child = ctx.Process(target=_worker, args=(root, cfg, frame, i, run_id, base, barrier))
                child.start()
                children.append(child)
            deadline = start + (cfg.seconds + 120) * SECOND
            while any(c.is_alive() for c in children):
                if (barrier.aborted or any(c.exitcode not in (None, 0) for c in children)
                        or perf_counter_ns() > deadline):
                    barrier.abort()
                    break
                sleep(.05)
        finally:
            if any(c.is_alive() for c in children):
                barrier.abort()
            _join(children, barrier, grace=10)
            for i, child in enumerate(children):
                lane = dict(index=i, pid=child.pid, exitcode=child.exitcode, run=runs[i], port=8100 + i,
                            unknown_counts=True)
                lanes.append(lane)
                child.close()
                path = root / f"{i}.json"
                if path.is_file():
                    child_report = json.loads(path.read_bytes())
                    if any(child_report[k] != lane[k] for k in ("index", "pid", "run", "port")):
                        raise ValueError("unexpected wire identity")
                    lane.update(child_report, unknown_counts=not child_report["complete"])
        if barrier.aborted or any(r["unknown_counts"] for r in lanes):
            raise RuntimeError("incomplete wire run")
        for lane in lanes:
            _verify(root, cfg, frame, lane)
        report.update(sent=_summary(cfg, lanes, "sent"), received=_summary(cfg, lanes, "received"),
                      active_cpu_s=sum(lane["active_cpu_s"] for lane in lanes),
                      startup_s=(lanes[0]["sent"]["origin_ns"] - start) / SECOND, complete=True)
        return report
    except BaseException as exc:
        report["error"] = type(exc).__name__
        raise
    finally:
        report["wall_s"] = (perf_counter_ns() - start) / SECOND
        _write(root / "report.json", report)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for key, default in asdict(Schedule()).items():
        parser.add_argument("--" + key.replace("_", "-"), type=int, default=default)
    parser.add_argument("--frame", type=int, default=64)
    args = vars(parser.parse_args())
    frame = args.pop("frame")
    report = run(Schedule(**args), frame)
    print(json.dumps({k: v for k, v in report.items() if k != "lanes"}, allow_nan=False))


if __name__ == "__main__":
    main()
