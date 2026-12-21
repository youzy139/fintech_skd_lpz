import asyncio
from contextlib import asynccontextmanager
from hashlib import sha256
import json
from time import perf_counter
from types import SimpleNamespace

import pytest

from benchmarks import p4_ack_overlap, p4_ack_review, p4_capacity, p4_gateway, p4_source_ready
from benchmarks.p4_ack_overlap import PendingInputs
from benchmarks.p4_kafka_batch import _prepare, send_batch
from benchmarks.p4_model_inbox import ModelInbox
from benchmarks.p4_realtime import deploy_phase, options
from benchmarks.p4_stream_ladder import _ack_receipts, _source_groups
from benchmarks.preview_stream import _encode
from test_p4_kafka_batch import SEED, QUOTES, initialized


FLAGS = ("--storage stream --isolation process --journal worker --audit process --model pipe --source-commit wake "
         "--incremental-audit --vector --business-commit --direct-delivery --split-delivery --audit-cache "
         "--audit-delta --source-pipeline --source-batch 8 --kafka-batch 8 --limit 16 --merge-rows 16 "
         "--max-wait-ms 0 --ack-overlap").split()


def harness(client, n=8):
    plan = QUOTES[:n]
    args = options(FLAGS + ["--restore"])
    rows = [dict(sent=perf_counter(), seq=i + 1) for i in range(n)]
    service = SimpleNamespace(contract="c" * 64)
    stream = p4_gateway.Stream(client, service, None, None, plan, rows, 0, n,
                               ({}, sha256(_encode(SEED)).digest()), None, args)
    frames = iter(map(_encode, plan))

    async def receive_bytes():
        return next(frames)

    return stream, SimpleNamespace(receive_bytes=receive_bytes)


@pytest.mark.parametrize("extra", [["--kafka-inflight", "2"], ["--warmup"], ["--source-clock"],
                                   ["--provisional"], ["--deploy-pairs"], ["--merge-rows", "32"],
                                   ["--source-batch", "1"], ["--seal-pipeline"], ["--trace-join"]])
def test_no_concurrent_experiments(extra):
    assert not options([]).ack_overlap
    with pytest.raises(SystemExit):
        options(FLAGS + ["--stagger", "--prime", *extra])


async def before_ack(client, stream, socket):
    task = asyncio.create_task(stream.ingest(socket))
    async with asyncio.timeout(3):
        futures = [await client.producer.pending.get() for _ in stream.quotes]
    facts = []
    for quote, (_, ack) in zip(stream.quotes, futures, strict=True):
        ((actual, digest), _) = stream.pending.get_nowait()
        assert actual == quote and _encode(actual) == ack.value
        facts.append(dict(run_id=actual["run_id"], seq=actual["seq"], source_digest=digest, features={}))
    assert not client.positions
    return task, futures, facts


def test_real_join_gates_on_last_ack_but_not_source_reread(monkeypatch):
    async def run():
        client = await initialized()
        stream, socket = harness(client)
        task, futures, facts = await before_ack(client, stream, socket)
        stream.windows = asyncio.Queue()
        monkeypatch.setattr(p4_gateway, "verify_features", lambda a, b: None)
        for quote, (_, ack) in zip(stream.quotes, futures, strict=True):
            msg = dict(quote, partition=ack.partition, offset=ack.offset, features={"sample_count": 1},
                       complete=False, compute_ns=1)
            del msg["kind"]
            stream.windows.put_nowait(_encode(msg))
        stream.predictions.put_nowait((0, facts, perf_counter()))
        stream.predictions.put_nowait(None)
        join = asyncio.create_task(stream.check_batches())
        for future, ack in reversed(futures[1:]):
            future.set_result(ack)
        await asyncio.sleep(0)
        assert not join.done() and stream.verified.empty() and not client.positions
        futures[0][0].set_result(futures[0][1])
        await task
        await join
        assert stream.verified.get_nowait()[1] == facts and stream.verified.get_nowait() is None
        assert stream.overlap.checked == 8 and stream.overlap.proved == 0
        with pytest.raises(ValueError, match="incomplete"):
            stream.overlap.seal(8, stream.digest)
        client.queues = {}
        for part in client.inputs:
            queue = client.queues[part] = asyncio.Queue()
            for record in client.producer.log[part.partition]:
                queue.put_nowait(record)
        await stream.source()
        assert stream.pending.empty()
        proof = stream.overlap.seal(8, stream.digest)
        assert proof["source_digest"] == facts[-1]["source_digest"] and proof["peak"] == 8
        assert all(row["ack_ms"] < (row["checked"] - row["sent"]) * 1000 < row["source_ms"]
                   for row in stream.samples)

    asyncio.run(run())


@pytest.mark.parametrize("fault", ["broker", "offset", "cancelled"])
def test_ambiguous_send_poisoned_no_application_resend(fault):
    async def run():
        client = await initialized()
        stream, socket = harness(client)
        task, futures, facts = await before_ack(client, stream, socket)
        join = asyncio.create_task(stream.overlap.join(0, facts))
        for future, ack in futures[:-1]:
            future.set_result(ack)
        last, ack = futures[-1]
        if fault == "broker":
            last.set_exception(OSError())
        elif fault == "offset":
            ack.offset += 1
            last.set_result(ack)
        else:
            last.cancel()
        with pytest.raises((OSError, RuntimeError, ValueError)):
            await task
        with pytest.raises(RuntimeError, match="aborted"):
            await join
        assert not client.positions and not stream.overlap.tickets and stream.verified.empty()
        with pytest.raises(RuntimeError, match="failed"):
            await send_batch(client, stream.quotes)
        assert sum(map(len, client.producer.log.values())) == 7 + 8

    asyncio.run(run())


@pytest.mark.parametrize("block", ["inbox", "producer", "ack", "proof_queue"])
def test_exchange_abort_reaps_ingress_before_spool_closes(block):
    async def run():
        client = await initialized()
        stream, socket = harness(client)
        stalled = asyncio.Event()

        async def wait_forever(*args, **kwargs):
            stalled.set()
            await asyncio.Future()

        if block == "inbox":
            stream.pending.put_group = wait_forever
        elif block == "producer":
            client.producer.send = wait_forever
        elif block == "proof_queue":
            stream.acknowledged.put = wait_forever
        async with asyncio.timeout(2):
            handler = asyncio.create_task(stream.ingest(socket))
            if block in ("ack", "proof_queue"):
                receipts = [await client.producer.pending.get() for _ in stream.quotes]
                if block == "proof_queue":
                    for future, result in receipts:
                        future.set_result(result)
            if block != "ack":
                await stalled.wait()
            await stream._stop_ingress()
            assert stream._ingress_task.cancelled()
            with pytest.raises(asyncio.CancelledError):
                await handler
            await stream._stop_ingress()
            assert stream.overlap.failed and not stream.overlap.tickets and stream.verified.empty()
            if block != "proof_queue":
                assert not client.positions and client._batch_state == "failed"
            if block == "ack":
                assert all(f.cancelled() for f, _ in receipts)
            with pytest.raises(RuntimeError, match="closed"):
                await stream.ingest(socket)

    asyncio.run(run())


def test_source_chain_must_match_lane_receipt_and_persisted_tail(tmp_path):
    path = tmp_path / "report.json"
    child = tmp_path / ("a" * 32 + ".lane.json")
    stage = dict(ack_overlap=dict(source_digest="b" * 64), journal_source_digest="b" * 64)
    lane = dict(run="a" * 32, lane_worker=dict(pid=22), phases=[stage])
    receipt = dict(complete=True, pid=22, lanes=[lane])
    child.write_text(json.dumps(receipt))
    _ack_receipts(path, lane)
    stage["ack_overlap"]["source_digest"] = "c" * 64
    with pytest.raises(ValueError, match="lane receipt"):
        _ack_receipts(path, lane)
    child.write_text(json.dumps(receipt))
    with pytest.raises(ValueError, match="Journal source"):
        _ack_receipts(path, lane)


def test_backpressure_waits_for_both_cursors_and_rejects_duplicate_or_wrong_source():
    async def run():
        client = await initialized()
        records = _prepare(client, QUOTES[:2], 1, client.targets)
        p = PendingInputs(client.run, "c", 0, b"", capacity=1)
        inbox = ModelInbox()
        samples = [dict(sent=0.), dict(sent=0.)]
        with pytest.raises(ValueError):
            await p.offer(records, inbox, samples)
        await p.offer(records[:1], inbox, samples)
        with pytest.raises(ValueError):
            p.matched(0, 1)
        with pytest.raises(ValueError):
            p.confirm(0, 1, {1: (-1, -1)})
        pos = records[0][1:3]
        p.confirm(0, 1, {1: pos})
        with pytest.raises(ValueError):
            p.confirm(0, 1, {1: pos})
        with pytest.raises(ValueError):
            await p.join(0, [dict(run_id=client.run, seq=1, source_digest="wrong")])
        task = asyncio.create_task(p.offer(records[1:], inbox, samples))
        await asyncio.sleep(0)
        assert not task.done()
        with pytest.raises(ValueError):
            p.prove(1, pos, b"tampered", p.digest)
        p.prove(1, pos, records[0][-1], p.digest)
        assert not task.done()
        p.matched(0, 1)
        await asyncio.wait_for(task, 1)
        assert p.peak == 1
        with pytest.raises(ValueError):
            p.prove(1, pos, records[0][-1], p.digest)
        p.abort()
        with pytest.raises(RuntimeError):
            await p.watchdog(2)

    asyncio.run(run())


def test_expired_prediction_cannot_resume_or_be_published(monkeypatch):
    async def run():
        client = await initialized()
        p = PendingInputs(client.run, "c", 0, b"", ttl=.01)
        records = _prepare(client, QUOTES[:1], 1, client.targets)
        await p.offer(records, ModelInbox(), [dict(sent=0.)])
        with pytest.raises(TimeoutError):
            await p.watchdog(1)
        monkeypatch.setattr(p4_ack_overlap, "clock", lambda: p.tickets[1].expires)
        with pytest.raises(TimeoutError):
            p.confirm(0, 1, {1: records[0][1:3]})

    asyncio.run(run())


def test_receipt_retries_do_not_repeat_speculation_and_wrong_source_blocks_seal():
    async def run():
        client = await initialized()
        stream, socket = harness(client)
        attempts = []
        original = client.producer.send

        async def send(topic, raw, **kwargs):
            # Only the producer owns the retry. One physical append and one
            # delivery future are visible to the caller for this identity.
            for attempt in range(2):
                attempts.append((raw, attempt))
                if attempt:
                    return await original(topic, raw, **kwargs)
                await asyncio.sleep(0)

        client.producer.send = send
        task, futures, facts = await before_ack(client, stream, socket)
        for future, ack in futures:
            future.set_result(ack)
        await task
        assert len(attempts) == 16 and [raw for raw, n in attempts if n] == list(map(_encode, stream.quotes))
        await stream.overlap.join(0, facts)
        stream.overlap.matched(0, 8)
        assert stream.pending.empty() and len(client.positions) == stream.overlap.offered == 8
        client.queues = {}
        for part in client.inputs:
            queue = client.queues[part] = asyncio.Queue()
            for record in client.producer.log[part.partition]:
                if record.offset:
                    record.value += b" "
                queue.put_nowait(record)
        with pytest.raises(ValueError, match="Kafka input audit failed"):
            await stream.source()
        with pytest.raises(ValueError, match="incomplete"):
            stream.overlap.seal(8, stream.digest)

    asyncio.run(run())


def test_parallel_clocks_allow_late_proof_and_reject_early_ack_or_forged_check():
    row = dict(seq=1, sent=0., ingress_ms=5., prior_ack_overlap_ms=3., model_ready_ms=6.,
               source_put_ms=1., queue_ms=3., model_ms=9., response_ms=1., ack_ms=23., preview_ms=25.,
               checked=.027, join_ms=12., verified_wait_ms=3., journal_queue_ms=1., journal_ms=4.,
               source_take_ms=24., source_verify_ms=30., source_fetch_ms=29., source_ms=55.,
               committed_ms=41., durable=.035, durable_ms=35., visible=.040, input_to_visible_ms=40., batch=1)
    phase = dict(source_pipeline=True, source_groups=1, source_peak=1, ack_overlap=dict(ttl_s=30))
    assert list(_source_groups([row], phase, 8)) == [row]
    spans = dict(zip(p4_capacity._OVERLAP_FLOW, p4_capacity._flow(row), strict=True))
    assert sum(spans.values()) == pytest.approx(41)
    assert spans["remaining_ack"] == 4 and spans["remaining_preview"] == 2
    for update in [dict(checked=.022), dict(model_ready_ms=4), dict(ack_ms=6), dict(prior_ack_overlap_ms=6)]:
        with pytest.raises(ValueError):
            list(_source_groups([dict(row, **update)], phase, 8))
    row.update(committed_ms=41., admission_ms=1., schedule_lag_ms=7.)
    timing = p4_ack_review.timings(row, .003)
    assert timing["concurrent_inference"] == 9 and timing["ingress_after_prior"] == 2
    assert timing["sender_late"] == 6 and timing["planned"] == 48
    with pytest.raises(ValueError):
        p4_ack_review.timings(row, .004)


def test_late_send_counts_prior_credit_even_when_acquire_is_immediate():
    credits = p4_ack_review.SendCredits()
    for i in range(128):
        first = credits.measure(dict(sent=1 + i / 1000, schedule_lag_ms=0., ordered_commit_ms=100.))
        assert not any(first.values())
    # Due at 1.08, credit 1 available at 1.10, predecessor sent at
    # 1.127, current sent at 1.130. No waiting inside acquire() itself.
    late = credits.measure(dict(sent=1.13, schedule_lag_ms=50., ordered_commit_ms=100., admission_ms=0.))
    assert late == pytest.approx(dict(credit_late=20., predecessor_late=27., after_ready_late=3.))
    with pytest.raises(ValueError, match="ordered credit"):
        credits.measure(dict(sent=1.14, schedule_lag_ms=60., ordered_commit_ms=3.))
    credits = p4_ack_review.SendCredits()
    for _ in range(128):
        credits.measure(dict(sent=1.14, schedule_lag_ms=0., ordered_commit_ms=100.))
    with pytest.raises(ValueError, match="ordered credit"):
        credits.measure(dict(sent=1.20, schedule_lag_ms=120., ordered_commit_ms=100.))


def test_paired_deployment_awaits_running_before_next_pair(monkeypatch):
    async def run():
        seen = set()
        barrier = asyncio.Barrier(8)
        args = SimpleNamespace(deploy_pairs=True, runs=8)

        @asynccontextmanager
        async def enter(stage, previous):
            assert all(i in seen for i in range(stage["lane"] // 2 * 2))
            yield

        async def running(client, proof):
            await asyncio.sleep(0)
            seen.add(client.lane)

        async def lane(i):
            client = SimpleNamespace(lane=i, phase=enter)
            async with deploy_phase(client, {"lane": i}, None, args, barrier, i):
                await barrier.wait()
                assert len(seen) == 8

        monkeypatch.setattr(p4_source_ready, "running_tasks", running)
        async with asyncio.timeout(2):
            await asyncio.gather(*(lane(i) for i in reversed(range(8))))

    asyncio.run(run())
