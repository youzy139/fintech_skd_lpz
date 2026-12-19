from __future__ import annotations

import asyncio
from threading import Event

import pytest

from benchmarks.p4_commit_process import authority
from benchmarks.p4_decision import _receipt, check_delivery
from benchmarks.p4_direct_delivery import Provisional, checked_tail
from benchmarks.p4_realtime import writer
from benchmarks.preview_result_service import InvalidCursor, final_digest
from test_p4_decision import CONTRACT, evidence


def test_direct_delivery_requires_acknowledged_reader(tmp_path):
    with pytest.raises(ValueError, match="separate reader"):
        with authority(tmp_path / "ledger", CONTRACT, {}, [], create=True, start=0, end=0,
                       duplicate_at=None, lane=None, stage={}, direct_delivery=True):
            pytest.fail("invalid writer context")
    with pytest.raises(ValueError, match="require direct delivery"):
        with authority(tmp_path / "ledger", CONTRACT, {}, [], create=True, start=0, end=0,
                       duplicate_at=None, lane=None, stage={}, provisional=True):
            pytest.fail("provisional delivery without direct writer")


def test_every_receipt_field_bound_to_canonical_payload():
    seed, _, facts, _ = evidence()
    facts = facts[:2]
    run = seed["run_id"]
    proofs = [_receipt(run, CONTRACT, fact, 1) for fact in facts]
    assert len(checked_tail(run, CONTRACT, 1, facts, proofs)) == 2
    with pytest.raises(ValueError, match="incomplete"):
        checked_tail(run, CONTRACT, 1, facts, proofs[:1])
    for i, value in enumerate((1, "0" * 64, True, -1, 77, bytes(32))):
        changed = list(proofs[1])
        changed[i] = value
        with pytest.raises(ValueError, match="invalid delivery receipt"):
            checked_tail(run, CONTRACT, 1, facts, [proofs[0], tuple(changed)])
    facts[1]["alerts"] = [{"date": "2020-01-01", "kind": "modified"}]
    with pytest.raises(ValueError, match="invalid delivery receipt"):
        checked_tail(run, CONTRACT, 1, facts, proofs)


def test_direct_waits_for_full_reply_and_uses_no_live_sqlite_query(tmp_path):
    async def run():
        seed, quotes, facts, windows = evidence()
        run = seed["run_id"]
        stage = {}
        decision = dict(seed=seed, plan=quotes, start=0, end=8, stage=stage, duplicate_at=None,
                        direct_delivery=True)
        async with writer(tmp_path / "ledger", run, CONTRACT, {}, True, worker=True, decision=decision,
                          split_delivery=True) as (service, lease):
            stored, unlock = Event(), Event()
            call = service._call

            def intercept(operation, *args):
                result = call(operation, *args)
                if operation == "decide":
                    stored.set()
                    assert unlock.wait(10)
                return result

            service._call = intercept
            with pytest.raises(RuntimeError, match="disabled"):
                service.provisional(facts)
            with pytest.raises(InvalidCursor):
                await anext(service.subscribe(kind="PROVISIONAL"))
            kinds = ("PREVIEW", "COMMITTED")
            streams = [service.subscribe(kind=kind, limit=2) for kind in kinds]
            pending = [asyncio.create_task(anext(stream)) for stream in streams]
            write = asyncio.create_task(service.lane.call(service.append_verified, lease.owner, lease.epoch,
                                                          facts, windows))
            try:
                assert await asyncio.to_thread(stored.wait, 5)
                assert len(service._waiters) == 2 and not any(task.done() for task in pending)
                for kind in kinds:
                    assert not (await service.lane.read(service.read, kind=kind)).items
            finally:
                unlock.set()
                added, started, durable = await write
            assert added == 8 and started <= durable
            durable_pages = [(await service.lane.read(service.read, kind=kind)).items for kind in kinds]

            def unexpected_read(*args, **kwargs):
                pytest.fail("live subscription queried SQLite")

            service._page = unexpected_read
            first = await asyncio.wait_for(asyncio.gather(*pending), 5)
            assert first == [page[0] for page in durable_pages]
            facts[0]["state"].clear()
            first[0]["payload"]["state"].clear()
            assert first[1] == durable_pages[1][0]
            for stream, page in zip(streams, durable_pages, strict=True):
                assert [await anext(stream) for _ in range(7)] == page[1:]
                await stream.aclose()
            resumed = service.subscribe(kind="COMMITTED")
            assert await anext(resumed) == durable_pages[1][0]
            await resumed.aclose()
            for bad in (dict(after=True), dict(after=-1), dict(after=9), dict(limit=0), dict(limit=101)):
                with pytest.raises(InvalidCursor):
                    await anext(service.subscribe(**bad))
            waiting = asyncio.create_task(anext(service.subscribe(after=8)))
            async with asyncio.timeout(2):
                while not service._waiters:
                    await asyncio.sleep(0)
            waiting.cancel()
            with pytest.raises(asyncio.CancelledError):
                await waiting
            assert not service._waiters
        assert stage["decision_worker"]["delivery_rows"] == dict(PREVIEW=8, COMMITTED=9, sqlite=0)

    asyncio.run(run())


def test_direct_eviction_restore_slow_subscriber_and_final_use_durable_prefix(tmp_path):
    async def run():
        seed, quotes, facts, windows = evidence(140)
        run = seed["run_id"]
        path = tmp_path / "ledger"
        for start, end in ((0, 136), (136, 140)):
            stage = {}
            decision = dict(seed=seed, plan=quotes, start=start, end=end, stage=stage, duplicate_at=None,
                            direct_delivery=True)
            async with writer(path, run, CONTRACT, {}, not start, worker=True, decision=decision,
                              split_delivery=True) as (service, lease):
                stream = service.subscribe(kind="COMMITTED", limit=1)
                items = []
                for i in range(start, end, 8):
                    await service.lane.call(service.append_verified, lease.owner, lease.epoch,
                                            facts[i:i + 8], windows[i:i + 8])
                    if i == 0:
                        items.append(await anext(stream))
                assert len(service._direct.rows) == min(128, end - start)
                if start:
                    assert lease.epoch == 2
                    await service.lane.call(service.finalize, lease.owner, lease.epoch,
                                            final_digest(facts), count=end)
                    final = [item async for item in service.subscribe(kind="FINAL")]
                    assert len(final) == 1 and final[0]["payload"] == facts[-1]
                items.extend([await anext(stream) for _ in range(end - len(items))])
                if start:
                    with pytest.raises(StopAsyncIteration):
                        await anext(stream)
                await stream.aclose()
                assert [item["payload"] for item in items] == facts[:end]
                for seq, item in enumerate(items, 1):
                    check_delivery(item, run, CONTRACT, seq)
                    assert item["commit_epoch"] == 1 + (seq > 136)
                assert stage["decision_worker"]["delivery_rows"]["sqlite"] == (136 if start else 7)
    asyncio.run(run())


def test_wrong_writer_receipt_blocks_entire_live_group(tmp_path):
    async def run():
        seed, quotes, facts, windows = evidence()
        decision = dict(seed=seed, plan=quotes, start=0, end=8, stage={}, duplicate_at=None,
                        direct_delivery=True)
        async with writer(tmp_path / "ledger", seed["run_id"], CONTRACT, {}, True, worker=True,
                          decision=decision, split_delivery=True) as (service, lease):
            call = service._call

            def corrupt(operation, *args):
                result = call(operation, *args)
                if operation == "decide":
                    result[-1][-1] = result[-1][0]
                return result

            service._call = corrupt
            with pytest.raises(ValueError, match="invalid delivery receipt"):
                await service.lane.call(service.append_verified, lease.owner, lease.epoch, facts, windows)
            assert not service._direct.rows and service._published == (0, False)
            for kind in ("PREVIEW", "COMMITTED"):
                assert not (await service.lane.read(service.read, kind=kind)).items
    asyncio.run(run())


def test_provisional_stream_is_explicitly_non_durable_and_live_only(tmp_path):
    async def run():
        seed, quotes, facts, windows = evidence()
        decision = dict(seed=seed, plan=quotes, start=0, end=8, stage={}, duplicate_at=None,
                        direct_delivery=True, provisional=True)
        async with writer(tmp_path / "ledger", seed["run_id"], CONTRACT, {}, True, worker=True,
                          decision=decision, split_delivery=True) as (service, lease):
            with pytest.raises(InvalidCursor):
                await anext(service.subscribe(kind="PROVISIONAL", after=1))
            service.provisional(facts[:4])
            stream = service.subscribe(kind="PROVISIONAL")
            with pytest.raises(ValueError, match="declared input"):
                service.provisional([facts[0]])
            for kind in ("PREVIEW", "COMMITTED"):
                assert not (await service.lane.read(service.read, kind=kind)).items
            with pytest.raises(InvalidCursor):
                await service.lane.read(service.read, kind="PROVISIONAL")
            for seq in range(1, 5):
                assert await anext(stream) == dict(kind="PROVISIONAL", run_id=seed["run_id"], contract=CONTRACT,
                                                   epoch=lease.epoch, durable=False, source_seq=seq, seq=seq,
                                                   payload=facts[seq - 1])
            with pytest.raises(InvalidCursor):
                await anext(service.subscribe(kind="PROVISIONAL"))
            pending = asyncio.create_task(anext(stream))
            async with asyncio.timeout(2):
                while service._early._waiter is None:
                    await asyncio.sleep(0)
            service.provisional(facts[4:])
            assert (await pending)["seq"] == 5
            assert [item["seq"] async for item in stream] == [6, 7, 8]
            with pytest.raises(InvalidCursor):
                await anext(service.subscribe(kind="PROVISIONAL"))
            assert service._published == (0, False)
            await service.lane.call(service.append_verified, lease.owner, lease.epoch, facts, windows)
            assert service._published == (8, False)
            assert decision["stage"]["decision_worker"]["provisional"] is True
    asyncio.run(run())


def test_provisional_bounds_order_restore_disconnect_and_cancellation():
    async def run():
        seed, quotes, facts, _ = evidence(136)
        early = Provisional(seed["run_id"], CONTRACT, 2, quotes, 4, 136)
        with pytest.raises(InvalidCursor):
            await anext(early.subscribe(0, 64))
        for key, value in (("day", "2024-01-01"), ("code", "X-INVALID"), ("value", -8),
                           ("revision", False), ("seq", 7), ("run_id", "0" * 32)):
            with pytest.raises(ValueError):
                early.put([facts[4], {**facts[5], key: value}])
            assert not early._rows and early.sent == 4
        early.put(facts[4:132])
        with pytest.raises(asyncio.QueueFull):
            early.put(facts[132:])
        assert len(early._rows) == 128 and early.sent == 132
        stream = early.subscribe(4, 64)
        first = await anext(stream)
        assert first["seq"] == 5 and first["epoch"] == 2
        await stream.aclose()
        assert not early._rows
        with pytest.raises(RuntimeError):
            early.put(facts[132:])
        for cancel in (True, False):
            live = Provisional(seed["run_id"], CONTRACT, 2, quotes, 4, 136)
            reader = asyncio.create_task(anext(live.subscribe(4, 64)))
            async with asyncio.timeout(2):
                while live._waiter is None:
                    await asyncio.sleep(0)
            if cancel:
                reader.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await reader
            else:
                await asyncio.to_thread(live.close)
                with pytest.raises(StopAsyncIteration):
                    await reader
            assert live._closed and not live._rows and live._waiter is None
    asyncio.run(run())
