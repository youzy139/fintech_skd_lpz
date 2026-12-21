import asyncio
from time import perf_counter
from types import SimpleNamespace

import pytest

from benchmarks.p4_gateway import Stream
from benchmarks.p4_kafka_batch import send_batch
from benchmarks.p4_receive_buffer import receive_batches
from benchmarks.preview_stream import _encode
from test_p4_kafka_batch import QUOTES, initialized, snapshot


class Frames:
    def __init__(self, start):
        self.cursor = start

    async def receive_bytes(self):
        frame = _encode(QUOTES[self.cursor])
        self.cursor += 1
        return frame


def harness(client, *, buffered=True, start=0, end=24, inflight=1, speculate=False):
    args = SimpleNamespace(business_commit=True, receive_buffer=buffered, kafka_inflight=inflight,
                           kafka_batch=8, burst=8, seconds=1, stagger=False, ack_overlap=speculate)
    rows = [dict(sent=perf_counter(), seq=i + 1) for i in range(end)]
    stream = Stream(client, None, None, None, QUOTES, rows, start, end, ({}, b""), None, args)
    return stream, Frames(start)


CLOCKS = ("ingress_ms", "batch_ready_ms", "batch_taken_ms", "produce_ms", "produce_queued_ms",
          "receipt_ms", "last_receipt_ms", "ack_ms", "ack_dispatched_ms")


@pytest.mark.parametrize("buffered", [False, True])
def test_bound_single_send_and_group_clocks_across_physical_duplicate(buffered):
    async def run():
        client, serial = await initialized(), await initialized()
        async with asyncio.timeout(3):
            for start, end in [(0, 15), (15, 35)]:
                stream, frames = harness(client, buffered=buffered, start=start, end=end)
                task = asyncio.create_task(stream.ingest(frames))
                previous_ack = 0.
                while start < end:
                    stop = min(end, (start // 8 + 1) * 8)
                    pending = [await client.producer.pending.get() for _ in range(start, stop)]
                    for future, meta in reversed(pending[1:]):
                        future.set_result(meta)
                    await asyncio.sleep(0)
                    # Even with an always-readable socket, do not recv a
                    # third batch or enqueue the second one at the broker.
                    assert frames.cursor == (min(end, stop + 8) if buffered else stop)
                    assert client.producer.pending.empty() and stream.pending.empty()
                    assert snapshot(client) == snapshot(serial)
                    assert stream.acknowledged.empty()
                    with pytest.raises(RuntimeError, match="in progress"):
                        await client.offer(QUOTES[0])
                    pending[0][0].set_result(pending[0][1])
                    assert [await stream.acknowledged.get() for _ in pending] == list(range(start, stop))
                    for quote in QUOTES[start:stop]:
                        await serial.offer(quote)
                    assert snapshot(client) == snapshot(serial)
                    rows = stream.samples[start:stop]
                    last = max(row["sent"] + row["receipt_ms"] / 1000 for row in rows)
                    ack = rows[0]["sent"] + rows[0]["ack_ms"] / 1000
                    assert rows[0]["receipt_ms"] == rows[0]["last_receipt_ms"]
                    for row in rows:
                        assert row["frame_bytes"] == len(_encode(QUOTES[row["seq"] - 1]))
                        values = [row[key] for key in CLOCKS]
                        assert min(values) >= 0 and values == sorted(values)
                        assert row["last_receipt_ms"] == pytest.approx((last - row["sent"]) * 1000, abs=1e-5)
                        assert row["ack_ms"] == pytest.approx((ack - row["sent"]) * 1000, abs=1e-5)
                        prior = max(0., (previous_ack - row["sent"]) * 1000)
                        assert row["prior_ack_overlap_ms"] == pytest.approx(min(prior, row["ingress_ms"]), abs=1e-5)
                        if previous_ack:
                            assert (row["batch_ready_ms"] < prior) is buffered
                            assert row["batch_taken_ms"] >= prior
                    previous_ack = ack
                    start = stop
                await task
                if end == 15:
                    for lane in (serial, client):
                        await lane.send(QUOTES[0], lane.positions[1][0])
            for lane in (serial, client):
                await lane.seal({}, None)
            assert client.producer.log == serial.producer.log
            assert snapshot(client) == snapshot(serial)

    asyncio.run(run())


@pytest.mark.parametrize("fault", ["bad_offset", "broken", "cancelled", "reader", "reader_cancel", "socket"])
def test_failure_poisoning_cancels_sibling_and_never_sends_lookahead(fault):
    async def run():
        client = await initialized()
        stream, frames = harness(client)
        before = snapshot(client)
        gate = asyncio.Event()
        waiting = asyncio.Event()
        receive = frames.receive_bytes

        async def blocked_receive():
            if frames.cursor == 8:
                waiting.set()
                await gate.wait()
                if fault == "reader":
                    return _encode(QUOTES[9])
                if fault == "reader_cancel":
                    raise asyncio.CancelledError
                raise ConnectionError
            return await receive()

        frames.receive_bytes = blocked_receive
        async with asyncio.timeout(3):
            task = asyncio.create_task(stream.ingest(frames))
            pending = [await client.producer.pending.get() for _ in range(8)]
            await waiting.wait()
            future, ack = pending[0]
            if fault == "bad_offset":
                ack.offset += 1
                for f, meta in pending:
                    f.set_result(meta)
            elif fault == "broken":
                future.set_exception(OSError())
            elif fault == "cancelled":
                future.cancel()
            else:
                gate.set()
            with pytest.raises(ExceptionGroup) as result:
                await task
            expected = dict(bad_offset=ValueError, broken=OSError, cancelled=RuntimeError,
                            reader=ValueError, reader_cancel=RuntimeError, socket=ConnectionError)
            assert result.value.subgroup(expected[fault])
            assert all(f.done() for f, _ in pending)
            assert snapshot(client) == before and client.producer.pending.empty()
            assert stream.acknowledged.empty() and stream.pending.empty()
            with pytest.raises(RuntimeError, match="failed"):
                await send_batch(client, QUOTES[:8])
            with pytest.raises(RuntimeError, match="closed"):
                await stream.ingest(frames)

    asyncio.run(run())


@pytest.mark.parametrize("block", ["ack", "dispatch"])
def test_exchange_abort_reaps_reader_and_producer_while_full(block):
    async def run():
        client = await initialized()
        stream, frames = harness(client)
        stream.acknowledged = asyncio.Queue(1)
        async with asyncio.timeout(3):
            task = asyncio.create_task(stream.ingest(frames))
            pending = [await client.producer.pending.get() for _ in range(8)]
            if block == "dispatch":
                for future, meta in pending:
                    future.set_result(meta)
                assert await stream.acknowledged.get() == 0
            await asyncio.sleep(0)
            assert frames.cursor == 16 and client.producer.pending.empty()
            await stream._stop_ingress()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert stream._ingress_task.cancelled()
            assert all(f.done() for f, _ in pending) and client._batch_state == "failed"
            assert len(client.positions) == (8 if block == "dispatch" else 0)
            assert frames.cursor == 16 and client.producer.pending.empty()

    asyncio.run(run())


def test_timeout_and_invalid_options_are_fail_closed():
    async def run():
        client = await initialized()
        for options in (dict(inflight=2), dict(speculate=True), dict(buffered=1)):
            with pytest.raises(ValueError, match="without speculation"):
                harness(client, **options)
        stream, frames = harness(client)
        with pytest.raises(ExceptionGroup) as caught:
            await receive_batches(client, stream.batches(frames), stream.acknowledge, stream.samples,
                                  buffered=True, timeout_s=.03)
        assert caught.value.subgroup(TimeoutError)
        assert client._batch_state == "failed" and not client.positions
        assert stream.acknowledged.empty() and frames.cursor == 16

    asyncio.run(run())


def test_already_completed_futures_still_have_delivery_clocks():
    async def run():
        client = await initialized()
        stream, frames = harness(client)
        send = client.producer.send

        async def eager(*args, **kwargs):
            future = await send(*args, **kwargs)
            _, meta = client.producer.pending.get_nowait()
            future.set_result(meta)
            return future

        client.producer.send = eager
        async with asyncio.timeout(3):
            await stream.ingest(frames)
            assert len(client.positions) == 24
            assert all(row["receipt_ms"] <= row["last_receipt_ms"] <= row["ack_ms"] for row in stream.samples)

    asyncio.run(run())
