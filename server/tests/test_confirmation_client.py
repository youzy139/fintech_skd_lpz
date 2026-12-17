from __future__ import annotations

import asyncio
from hashlib import sha256
from types import SimpleNamespace

import pytest

from server.benchmarks.confirmation_client import ConfirmationClient, ReceiptBook


RUN = "run-a"
DAY = "2024-03-04"
VALUE = b'{"day":"2024-03-04","count":2}'
OFFSET = 17


def test_existing_plan_cannot_be_overwritten_or_hidden_by_cleanup(tmp_path):
    async def scenario():
        plan = tmp_path / "runs.json"
        plan.write_text("original", encoding="utf-8")
        client = ConfirmationClient(tmp_path, [], {}, None)
        try:
            with pytest.raises(FileExistsError):
                await client.start()
        finally:
            await client.close()
        assert plan.read_text(encoding="utf-8") == "original"
    asyncio.run(scenario())


@pytest.mark.parametrize("fault,replay,duplicates", [("before", 5, 5), ("after", 6, 5)])
def test_replayed_receipt_restores_only_the_missing_ack(fault, replay, duplicates):
    async def scenario():
        days = [f"2024-03-0{i}" for i in range(1, 6)]
        book = ReceiptBook({RUN: days})
        for day in days:
            book.receive(receipt(kind="candidate", day=day), replayed=False)
        for day in days:
            book.receive(receipt(kind="candidate", day=day), replayed=True)
        missing = asyncio.create_task(confirm(book, day=days[0]))
        await asyncio.sleep(0)
        assert not missing.done()
        book.receive(receipt(day=days[0]), replayed=fault == "after")
        await asyncio.wait_for(missing, 1)
        assert (book.replays, book.duplicates) == (replay, duplicates)
        assert len(book.items) == 6
    asyncio.run(scenario())


def receipt(**changes):
    return {
        "run": RUN,
        "day": DAY,
        "kind": "out",
        "offset": OFFSET,
        "digest": sha256(VALUE).hexdigest(),
        "conflict": False,
        **changes,
    }


def confirm(book, run=RUN, day=DAY, *, offset=OFFSET, value=VALUE):
    return book.confirm(run, day, SimpleNamespace(offset=offset, value=value))


def test_replayed_output_is_sufficient_without_candidate_and_duplicate_is_idempotent():
    async def scenario():
        book = ReceiptBook({RUN: [DAY]})
        book.receive(receipt(), replayed=True)
        book.receive(receipt(), replayed=False)
        await asyncio.wait_for(confirm(book), timeout=1)

    asyncio.run(scenario())


def test_candidate_cannot_release_a_waiter_before_output_arrives():
    async def scenario():
        book = ReceiptBook({RUN: [DAY]})
        pending = asyncio.create_task(confirm(book))
        await asyncio.sleep(0)
        book.receive(receipt(kind="candidate"), replayed=False)
        await asyncio.sleep(0)
        assert not pending.done()
        book.receive(receipt(), replayed=False)
        await asyncio.wait_for(pending, timeout=1)

    asyncio.run(scenario())


def test_output_for_another_registered_run_or_day_does_not_confirm_this_message():
    async def scenario():
        book = ReceiptBook({RUN: [DAY, "2024-03-05"], "run-b": [DAY]})
        book.receive(receipt(run="run-b"), replayed=False)
        book.receive(receipt(day="2024-03-05"), replayed=True)
        pending = asyncio.create_task(confirm(book))
        await asyncio.sleep(0)
        assert not pending.done()
        book.receive(receipt(), replayed=False)
        await asyncio.wait_for(pending, timeout=1)

    asyncio.run(scenario())


@pytest.mark.parametrize("change", [{"offset": OFFSET + 1}, {"digest": sha256(VALUE + b" ").hexdigest()}])
def test_rejects_a_conflicting_duplicate(change):
    async def scenario():
        book = ReceiptBook({RUN: [DAY]})
        book.receive(receipt(), replayed=True)
        with pytest.raises(ValueError):
            book.receive(receipt(**change), replayed=False)

    asyncio.run(scenario())


@pytest.mark.parametrize(("offset", "value"), [(OFFSET + 1, VALUE), (OFFSET, VALUE + b" ")])
def test_confirmation_requires_exact_offset_and_raw_payload_digest(offset, value):
    async def scenario():
        book = ReceiptBook({RUN: [DAY]})
        book.receive(receipt(), replayed=False)
        with pytest.raises(ValueError):
            await asyncio.wait_for(confirm(book, offset=offset, value=value), timeout=1)

    asyncio.run(scenario())


@pytest.mark.parametrize(("run", "day"), [("unknown", DAY), (RUN, "2024-03-07")])
def test_rejects_unregistered_run_or_day(run, day):
    async def scenario():
        book = ReceiptBook({RUN: [DAY]})
        with pytest.raises(ValueError):
            book.receive(receipt(run=run, day=day), replayed=True)
        with pytest.raises(ValueError):
            await asyncio.wait_for(confirm(book, run, day), timeout=1)

    asyncio.run(scenario())


def test_cancelling_a_waiter_does_not_invalidate_later_confirmation():
    async def scenario():
        book = ReceiptBook({RUN: [DAY]})
        pending = asyncio.create_task(confirm(book))
        await asyncio.sleep(0)
        pending.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(pending, timeout=1)
        book.receive(receipt(), replayed=False)
        await asyncio.wait_for(confirm(book), timeout=1)

    asyncio.run(scenario())
