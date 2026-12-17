"""Independent, ordered persistence of as-of quote facts in the isolated preview job."""
from __future__ import annotations

import argparse
import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from hashlib import sha256
import json
from pathlib import Path
from time import perf_counter as monotonic, process_time
from uuid import uuid4

from aiokafka import TopicPartition

from app.services.replay import ReplayDataCatalog
from app.services.replay_feed import _same
from market_core.domain.replay import AssetObservation, ReplayDayInput
from market_core.ingestion.assets import AssetRepository
from .preview_batch import BatchPreview
from .adaptive_batch import ALLOWED_BATCH_SIZES, DEFAULT_MAX_WAIT_MS, AdaptiveBatchPolicy, adaptive_group
from .preview_journal import Journal
from .preview_stream import _encode, _measure, _validate, prepare
from .realtime_features import distribution, verify_features


# The real-time model path intentionally keeps a small upper bound. Larger
# batches were useful for offline exploration, but increase tail wait and
# memory pressure under a live burst.
LIMITS = ALLOWED_BATCH_SIZES
METRICS = ("ack_ms", "source_ms", "preview_ms", "queue_ms", "batch_wait_ms", "compute_ms", "checked_ms",
           "writer_wait_ms", "storage_ms", "durable_ms", "out_ms")


def _append(arrived, q):
    day = date.fromisoformat(q["day"])
    arrived[q["code"]] = AssetObservation(q["code"], day, q["value"])
    return ReplayDayInput(day, tuple(arrived.values()))


def _infer(model, arrived, group):
    begin = monotonic()
    snapshots = [_append(arrived, item) for item, _, _ in group]
    results = model.preview_many(snapshots)
    facts = []
    for (item, digest, _), snapshot, result in zip(group, snapshots, results, strict=True):
        if (not result.state or result.state["trained_through"] >= item["day"]
                or result.observed_assets != tuple(sorted(o.code for o in snapshot.observations))):
            raise ValueError("invalid result horizon or coverage")
        facts.append(dict(run_id=item["run_id"], day=item["day"], seq=item["seq"], code=item["code"],
                          revision=item["revision"], value=item["value"], features=result.features,
                          state=result.state, alerts=list(result.alerts), input_offset=item["seq"], source_digest=digest))
    return facts, begin, monotonic()


def _commit(store, facts):
    begin = monotonic()
    if store.commit(facts) != len(facts):
        raise ValueError("unexpected duplicate on first publication")
    return begin, monotonic()


def _verify_prefix(original, seed, quotes, facts):
    """Independent scalar replay off the timed path, including after takeover."""
    arrived = {}
    digest = sha256(_encode(seed)).digest()
    for q, fact in zip(quotes, facts, strict=True):
        digest = sha256(digest + _encode(q)).digest()
        if (fact["source_digest"] != digest.hex() or fact["input_offset"] != q["seq"]
                or any(fact[k] != q[k] for k in ("run_id", "day", "seq", "code", "revision", "value"))):
            raise ValueError("persisted quote differs from the source")
        expected = original.preview(_append(arrived, q))
        verify_features(fact["features"], expected.features)
        if not _same(fact["state"], expected.state) or not _same(fact["alerts"], list(expected.alerts)):
            raise ValueError("persisted decision differs from scalar replay")
    return arrived, digest


class IndependentCommit:
    def __init__(self, path: Path, contract: str, limit: int, *, mode="shared", max_wait_ms=DEFAULT_MAX_WAIT_MS):
        if limit not in LIMITS:
            raise ValueError("invalid microbatch limit")
        self.path, self.contract, self.limit = path, contract, limit
        self.policy = AdaptiveBatchPolicy(limit, max_wait_ms)
        self.separate = mode != "shared"
        self.ahead = mode == "ahead"
        self.source = None

    async def __call__(self, producer, consumer, topics, seed, quotes, engine, report, *, previous=()):
        loop = asyncio.get_running_loop()
        with ThreadPoolExecutor(max_workers=1) as writer:
            def open_store(create):
                return Journal(self.path, seed["run_id"], self.contract, create=create)

            journal = await loop.run_in_executor(writer, open_store, not previous)
            try:
                persisted = await loop.run_in_executor(writer, journal.read)
                arrived, digest = _verify_prefix(engine, seed, previous, persisted)
                target = await self._stream(producer, consumer, topics, seed, quotes, engine, report,
                                            arrived, digest, writer, journal, bool(previous))
            finally:
                await loop.run_in_executor(writer, journal.close)
            check = await loop.run_in_executor(writer, open_store, False)
            try:
                rows = await loop.run_in_executor(writer, check.read)
                _verify_prefix(engine, seed, [*previous, *quotes], rows)
                if await loop.run_in_executor(writer, check.commit, rows):
                    raise ValueError("duplicate replay changed the journal")
                report["verified"] = len(rows)
                report["result_digest"] = sha256(_encode([
                    [r[k] for k in ("day", "seq", "code", "features", "state", "alerts")] for r in rows
                ])).hexdigest()
            finally:
                await loop.run_in_executor(writer, check.close)
        return target

    async def _stream(self, producer, consumer, topics, seed, quotes, engine, report, arrived, digest,
                      writer, journal, resumed):
        loop = asyncio.get_running_loop()
        rows = report["samples"] = [dict(seq=q["seq"], code=q["code"]) for q in quotes]
        pending = asyncio.Queue(maxsize=32)
        predictions = asyncio.Queue(maxsize=4)
        windows = asyncio.Queue(maxsize=32)
        writes = asyncio.Queue(maxsize=2)
        ready = [asyncio.Event() for _ in quotes]
        proof = [None] * len(quotes)
        times = {}
        copies = {"preview": [], "out": []}
        model = BatchPreview(engine)
        messages = quotes if resumed else [seed, *quotes]

        async def send():
            for message in messages:
                seq = message["seq"]
                raw = _encode(message)
                times[seq] = monotonic()
                ack = await producer.send_and_wait(topics["in"], raw, partition=0)
                if ack.partition != 0 or ack.offset != seq:
                    raise ValueError("unexpected source position")
                if seq:
                    rows[seq - quotes[0]["seq"]]["ack_ms"] = (monotonic() - times[seq]) * 1000

        async def read_source():
            chain = digest
            for message in messages:
                reader = self.source if self.source is not None else consumer
                record = await reader.getone(TopicPartition(topics["in"], 0))
                seq = message["seq"]
                if record.offset != seq or record.value != _encode(message):
                    raise ValueError("source replay mismatch")
                if seq:
                    chain = sha256(chain + record.value).digest()
                    index = seq - quotes[0]["seq"]
                    proof[index] = chain.hex()
                    rows[index]["source_ms"] = (monotonic() - times[seq]) * 1000
                    ready[index].set()
                    if self.ahead:
                        await pending.put((message, monotonic()))

        async def capture(kind):
            part = TopicPartition(topics[kind], 0)
            for q, row in zip(quotes, rows, strict=True):
                record = await consumer.getone(part)
                received = monotonic()
                item = _validate(record.value, q)
                row[kind + "_ms"] = (received - times[q["seq"]]) * 1000
                copies[kind].append(record.value)
                if kind == "preview":
                    row["flink_ms"] = item["compute_ns"] / 1e6
                    await windows.put(item)
                    if not self.ahead:
                        await pending.put((item, received))

        async def calculate():
            n = 0
            while n < len(rows):
                chunk, batch_wait_ms, strategy = await adaptive_group(
                    pending, ready, n, len(rows), self.policy,
                )
                group = [(item, proof[n + i], when) for i, (item, when) in enumerate(chunk)]
                facts, begin, end = await asyncio.to_thread(_infer, model, arrived, group)
                for row, (item, _, received) in zip(rows[n:n + len(group)], group, strict=True):
                    row.update(batch=len(group), queue_ms=(begin - received) * 1000,
                               batch_wait_ms=batch_wait_ms, batch_strategy=strategy,
                               compute_ms=(end - begin) * 1000)
                await predictions.put((n, facts, end))
                n += len(group)
            await predictions.put(None)

        async def reconcile():
            while (prediction := await predictions.get()) is not None:
                n, facts, computed = prediction
                for fact in facts:
                    item = await windows.get()
                    if item["seq"] != fact["seq"]:
                        raise ValueError("preview sequence mismatch")
                    verify_features(item["features"], fact["features"])
                    fact["features"] = item["features"]
                checked = monotonic()
                for row in rows[n:n + len(facts)]:
                    row.update(join_ms=(checked - computed) * 1000,
                               checked_ms=(checked - times[row["seq"]]) * 1000)
                await writes.put((n, facts, checked))
            await writes.put(None)

        async def persist():
            while (job := await writes.get()) is not None:
                n, facts, checked = job
                begin, end = await loop.run_in_executor(writer, _commit, journal, facts)
                for row in rows[n:n + len(facts)]:
                    row.update(writer_wait_ms=(begin - checked) * 1000, storage_ms=(end - begin) * 1000,
                               durable_ms=(end - times[row["seq"]]) * 1000)

        async with asyncio.timeout(90), asyncio.TaskGroup() as tasks:
            for coro in (read_source(), capture("preview"), capture("out"), calculate(), reconcile(), persist(), send()):
                tasks.create_task(coro)
        if copies["preview"] != copies["out"]:
            raise ValueError("transactional comparison failed")
        report.update(matched=len(rows), fallback=model.fallback_count,
                      durable_before_out=sum(row["durable_ms"] < row["out_ms"] for row in rows))
        return quotes[-1]["seq"] + 1


async def run(day, limit, restore, mode, max_wait_ms=DEFAULT_MAX_WAIT_MS):
    import resource

    policy = AdaptiveBatchPolicy(limit, max_wait_ms)
    run_id = uuid4().hex
    output = Path("/results") / ("commit-" + run_id)
    output.mkdir(exist_ok=False)
    start = process_time()
    report = dict(complete=False, run_id=run_id, day=day.isoformat(), limit=limit, restore=restore, mode=mode,
                  adaptive_batch=dict(max_batch_size=limit, max_wait_ms=policy.max_wait_ms,
                                      short_queue_strategy="direct", burst_strategy="burst"),
                  started=datetime.now(timezone.utc).isoformat())
    print(output, flush=True)
    try:
        config = json.loads(Path("/app/server/config.example.json").read_text(encoding="utf-8"))
        repo = AssetRepository(Path("/data/competition"))
        catalog = ReplayDataCatalog([repo.load(m) for m in repo.catalog()])
        seed, quotes, engine = prepare(catalog, config, day, run_id)
        version = catalog.input_version(day - timedelta(days=1))
        report["contract"] = sha256(_encode(["preview-v1", seed, version, config["model"], config["alerts"]])).hexdigest()
        report["input_version"] = version
        exchange = IndependentCommit(Path("/journal") / (run_id + ".sqlite"), report["contract"], limit,
                                     mode=mode, max_wait_ms=policy.max_wait_ms)
        await _measure(seed, quotes, engine, report, exchange=exchange)
        report["timings"] = {key: distribution([row[key] for row in report["samples"]]) for key in METRICS}
        report["complete"] = True
    except BaseException as exc:
        report["error"] = type(exc).__name__
        raise
    finally:
        report.update(cpu_seconds=process_time() - start, peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
        with (output / "report.json").open("x", encoding="utf-8") as stream:
            json.dump(report, stream, indent=2, allow_nan=False)
        print(json.dumps({k: v for k, v in report.items() if k not in ("samples", "phases")}), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--day", type=date.fromisoformat, required=True)
    parser.add_argument("--limit", type=int, choices=LIMITS, required=True)
    parser.add_argument("--max-wait-ms", type=float, default=DEFAULT_MAX_WAIT_MS,
                        help="Burst collection budget from oldest enqueue, zero to drain immediately")
    parser.add_argument("--restore", action="store_true")
    parser.add_argument("--mode", choices=("shared", "split", "ahead"), default="shared")
    args = parser.parse_args()
    asyncio.run(run(args.day, args.limit, args.restore, args.mode, args.max_wait_ms))
