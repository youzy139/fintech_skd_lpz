from __future__ import annotations

import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from aiokafka import TopicPartition

from server.benchmarks import confirmation_worker as worker


FIRST, SECOND = "a" * 32, "b" * 32
RUNS = {FIRST: ["1970-01-01"], SECOND: ["1970-01-01"]}
OUT = TopicPartition(f"marketlens.resident.{FIRST}.out", 0)
CANDIDATE = TopicPartition(f"marketlens.resident.{FIRST}.candidate", 0)
VALUE = json.dumps(dict(run_id=FIRST, session_id="rt-resident-v1", event_time="1970-01-01",
                        window_start=0, window_end=86400000)).encode()


def broker(stop, batches, start=0, end=9):
    async def fetch(timeout_ms):
        stop.set()
        return batches

    return SimpleNamespace(assign=Mock(), seek=Mock(), getmany=AsyncMock(side_effect=fetch),
                           beginning_offsets=AsyncMock(side_effect=lambda parts: dict.fromkeys(parts, start)),
                           end_offsets=AsyncMock(side_effect=lambda parts: dict.fromkeys(parts, end)))


def test_replays_durable_receipts_then_ready_then_reads_actual_offset(tmp_path, capsys):
    ledger = worker.Ledger(tmp_path / "ledger.sqlite", RUNS)
    try:
        receipt = ledger.record(FIRST, "candidate", 2, VALUE)
        stop = asyncio.Event()
        consumer = broker(stop, {OUT: [SimpleNamespace(offset=4, value=VALUE)]})
        asyncio.run(worker.consume(consumer, ledger, RUNS, stop, None))
        positions = dict(call.args for call in consumer.seek.call_args_list)
        assert len(positions) == len(consumer.assign.call_args.args[0]) == 4
        assert positions[CANDIDATE] == 3 and positions[OUT] == 0
        assert ledger.position(FIRST, "out") == 5
        assert [json.loads(line) for line in capsys.readouterr().out.splitlines()] == [
            {"receipt": receipt, "replayed": True}, {"ready": True},
            {"receipt": ledger.receipts()[1], "replayed": False}]
    finally:
        ledger.close()


@pytest.mark.parametrize("cursor,low,high", [(0, 1, 9), (8, 1, 7)])
def test_retained_range_guard_stops_before_ready(cursor, low, high, capsys):
    stop = asyncio.Event()
    consumer = broker(stop, {}, start=low, end=high)
    with pytest.raises(ValueError, match="retained"):
        asyncio.run(worker.consume(consumer, SimpleNamespace(position=lambda *_: cursor), RUNS, stop, None))
    assert capsys.readouterr().out == ""
    consumer.getmany.assert_not_awaited()


@pytest.mark.parametrize("boundary,code,durable", [("before", 81, False), ("after", 82, True)])
def test_only_first_official_record_crashes_and_never_emits_early_ack(tmp_path, monkeypatch, capsys,
                                                                      boundary, code, durable):
    class SimulatedCrash(Exception):
        pass

    def crash(status):
        assert status == code
        raise SimulatedCrash()

    monkeypatch.setattr(worker.os, "_exit", crash)
    path = tmp_path / "ledger.sqlite"
    ledger = worker.Ledger(path, RUNS)
    stop = asyncio.Event()
    messages = [SimpleNamespace(offset=0, value=VALUE)]
    consumer = broker(stop, {CANDIDATE: messages, OUT: messages})
    try:
        with pytest.raises(SimulatedCrash):
            asyncio.run(worker.consume(consumer, ledger, RUNS, stop, boundary))
    finally:
        ledger.close()
    ledger = worker.Ledger(path, RUNS)
    try:
        emitted = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
        assert emitted == [{"ready": True}, {"receipt": ledger.receipts()[0], "replayed": False}]
        assert ledger.position(FIRST, "candidate") == 1
        assert ledger.position(FIRST, "out") == int(durable)
    finally:
        ledger.close()


def test_does_not_exit_after_replaying_32_records():
    stop = asyncio.Event()
    consumer = broker(stop, {})
    ledger = SimpleNamespace(position=lambda *_: 0, receipts=lambda: [{}] * 32)
    asyncio.run(worker.consume(consumer, ledger, RUNS, stop, None))
    consumer.getmany.assert_awaited_once()


def test_no_ledger_outside_isolated_directory(tmp_path):
    with pytest.raises(ValueError, match="isolated"):
        worker.load_runs(tmp_path)
