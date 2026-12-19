from __future__ import annotations

import asyncio
from hashlib import sha256
from itertools import permutations
import json
from types import SimpleNamespace

import pytest

from benchmarks import p4_gateway
from benchmarks.p4_capacity import analyze
from benchmarks.p4_decision import _receipt
from benchmarks.p4_realtime import options
from benchmarks.p4_samples import read_samples
from benchmarks.p4_stream_ladder import _delivery_clocks
from benchmarks.preview_stream import _encode
from test_p4_commit_metrics import business
from test_p4_decision import CONTRACT


FLAGS = ("--storage stream --isolation process --model pipe --audit process --journal worker "
         "--business-commit --split-delivery").split()


def test_optional_subscriptions_require_full_writer_and_separate_lane():
    assert not options(FLAGS).direct_delivery and not options(FLAGS).provisional
    for flags in [FLAGS + ["--provisional"], FLAGS[:-1] + ["--direct-delivery"]]:
        with pytest.raises(SystemExit):
            options(flags)


def harness():
    run = "7" * 32
    args = options(FLAGS + ["--direct-delivery", "--provisional"])
    samples = [dict(seq=1, batch=1, sent=0., checked=.001, durable=.002, schedule_lag_ms=0., journal_ms=1.)]
    spool = SimpleNamespace(visible=[], decisions=[], preview=[b"fact"], verify_outputs=lambda: None)
    stream = p4_gateway.Stream(SimpleNamespace(run=run), SimpleNamespace(contract=CONTRACT),
                               SimpleNamespace(epoch=2), None, [], samples, 0, 1, ({}, b""), None, args,
                               spool=spool)
    fact = dict(seq=1, run_id=run, kafka_partition=2, kafka_offset=1)
    proof = _receipt(run, CONTRACT, fact, 2)
    base = dict(run_id=run, contract=CONTRACT, seq=1, source_seq=1, payload=fact)
    messages = dict(PROVISIONAL=dict(base, kind="PROVISIONAL", epoch=2, durable=False),
                    PREVIEW=dict(base, kind="PREVIEW"),
                    COMMITTED=dict(base, kind="COMMITTED", event_id=proof[1], commit_epoch=2,
                                   receipt=proof[-1].hex()))
    return stream, messages


def socket(message):
    async def recv():
        return _encode(message)
    return SimpleNamespace(recv=recv)


@pytest.mark.parametrize("order", list(permutations(("PROVISIONAL", "PREVIEW", "COMMITTED"))))
def test_out_of_order_wires_do_not_release_capacity_or_credit_audit_early(order, monkeypatch):
    async def run():
        s, messages = harness()
        audit = []
        s.online_audit = SimpleNamespace(advance=audit.append)
        ticks = iter([.004, .005, .006, .007])
        monkeypatch.setattr(p4_gateway, "clock", lambda: next(ticks))
        await s.admission.acquire()
        receive = dict(PROVISIONAL=s.receive_provisional, PREVIEW=s.receive, COMMITTED=s.receive_decisions)
        for index, kind in enumerate(order):
            await receive[kind](socket(messages[kind]))
            assert s.released == int(index == 2)
            assert audit == ([1] if "PREVIEW" in order[:index + 1] else [])
        s.finish_samples()
        row = s.samples[0]
        assert not s.unpaired and row["ordered_commit_ms"] == 7
        assert row["committed_ms"] == 4 + order.index("COMMITTED")
        assert row["provisional_ms"] == 4 + order.index("PROVISIONAL")
        worker = dict(direct_delivery=True, provisional=True)
        _delivery_clocks(row, worker, 8)
        for change in (dict(ordered_commit_ms=1), dict(provisional_ms=2),
                       dict(provisional_at=0.), dict(checked=1.)):
            with pytest.raises(ValueError):
                _delivery_clocks(dict(row, **change), worker, 8)

    asyncio.run(run())


@pytest.mark.parametrize("change", [dict(epoch=1), dict(epoch=True), dict(durable=True),
                                    dict(seq=2), dict(kind="PREVIEW"), dict(payload=dict(seq=1))])
def test_wrong_live_payload_or_epoch_cannot_be_released(change):
    async def run():
        s, messages = harness()
        await s.receive(socket(messages["PREVIEW"]))
        await s.receive_decisions(socket(messages["COMMITTED"]))
        with pytest.raises(ValueError):
            await s.receive_provisional(socket(dict(messages["PROVISIONAL"], **change)))
        assert s.released == 0

    asyncio.run(run())


def test_archive_keeps_raw_and_ordered_latency_independent(tmp_path):
    report, path = business(tmp_path / "direct")
    report["config"].update(split_delivery=True, direct_delivery=True, provisional=True)
    for lane in report["lanes"]:
        worker = lane["phases"][0]["decision_worker"]
        worker.update(split_delivery=True, direct_delivery=True, provisional=True,
                      delivery_rows=dict(PREVIEW=484, COMMITTED=484, sqlite=0))
        archive = lane["sample_archive"]
        source = path.parent / archive["file"]
        data = bytearray()
        for row in read_samples(source):
            row.update(checked=row["sent"] + .002, provisional_at=row["sent"] + .004,
                       provisional_ms=4, ordered_commit_ms=104)
            data.extend(_encode(row) + b"\n")
        source.write_bytes(data)
        archive["sha256"] = sha256(data).hexdigest()
    path.write_text(json.dumps(report), encoding="utf-8")
    result = analyze(path)
    assert result["business_committed"]["p95_ms"] == 51
    assert result["provisional"]["worst_lane_p95_ms"] == 4
    assert result["ordered_commit"]["p95_ms"] == 104
    assert not result["ordered_commit"]["latency_ok"]
    worker["delivery_rows"]["PREVIEW"] -= 1
    path.write_text(json.dumps(report), encoding="utf-8")
    assert analyze(path)["status"] == "incomplete"
