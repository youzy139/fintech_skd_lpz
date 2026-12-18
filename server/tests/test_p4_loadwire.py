from __future__ import annotations

import asyncio
from io import BytesIO
import json

import pytest

from benchmarks import p4_loadwire as wire


def plan(size):
    base = [dict(run_id="a" * 32, day="2020-04-16", kind="quote", seq=1, code="SYNTH",
                 schema_version=1, revision=1, value=100.0)]
    return wire.QuotePlan(base, size)


@pytest.mark.parametrize("index", [-1, 8, True, "1"])
def test_wire_forbids_unregistered_lanes(index):
    with pytest.raises(ValueError):
        wire._url(index, "a" * 32)


@pytest.mark.parametrize("run", ["", "0" * 31, "F" * 32, "0" * 32 + "?lane=0", "../bad"])
def test_wire_run_is_not_a_url_or_path(run):
    with pytest.raises(ValueError):
        wire._url(0, run)


def test_wire_requires_container_before_any_connection(monkeypatch):
    monkeypatch.delenv("MARKETLENS_GIT_REVISION", raising=False)
    with pytest.raises(RuntimeError, match="private"):
        wire._connect(0, "a" * 32)
    assert wire._url(7, "a" * 32) == "ws://gateway:8080/lane/7/ingest/" + "a" * 32


@pytest.mark.parametrize("cfg,frame", [(wire.Schedule(), 65), (wire.Schedule(), 0),
                                       (wire.Schedule(workers=16), 32), (wire.Schedule(seconds=120), 16),
                                       (wire.Schedule(rate=800), 64)])
def test_wire_rejects_oversized_frames_runs_and_waits(cfg, frame):
    with pytest.raises(ValueError):
        wire._validate(cfg, frame)


def test_frame_does_not_cross_second_or_move_first_deadline():
    cfg = wire.Schedule(260, 2, 2, 1000)
    wire._validate(cfg, 64)
    assert list(wire._frames(cfg, 64)) == [(0, 64), (64, 128), (128, 130), (130, 194), (194, 258), (258, 260)]
    assert wire._due(cfg, 0, 0) == 0
    assert wire._due(cfg, 1, 130) == wire.SECOND + wire._due(cfg, 1, 0)


class FakeSocket:
    def __init__(self, frames):
        self.frames = iter(frames)

    async def receive_bytes(self):
        return next(self.frames)


@pytest.mark.parametrize("fault", ["different_run", "reorder", "truncate", "duplicate"])
def test_sink_rejects_changed_or_missing_records(fault):
    cfg = wire.Schedule(400, 1, 1, 1000)
    quotes = plan(400)
    meter = wire.Meter(cfg, 0, BytesIO())
    sink = wire._Sink(quotes, cfg, 8, meter)
    frame = wire._payload(quotes, 0, 8)
    first, second, *rest = frame.splitlines(keepends=True)
    broken = dict(different_run=frame.replace(b"a" * 32, b"b" * 32),
                  reorder=second + first + b"".join(rest), truncate=frame[:-1],
                  duplicate=second + second + b"".join(rest))
    with pytest.raises(ValueError, match="canonical"):
        asyncio.run(sink.ingest(FakeSocket([broken[fault]])))
    assert meter.data["generated"] == 0


def test_sender_receiver_proofs_tail_debt_and_rejected_truncation(tmp_path, monkeypatch):
    cfg = wire.Schedule(200, 2, 1, 1000)
    quotes = plan(400)
    frames = list(wire._frames(cfg, 64))
    payloads = [wire._payload(quotes, first, end) for first, end in frames]
    lane = dict(index=0, pid=5, exitcode=0, complete=True, active_cpu_s=1)
    with (tmp_path / "0.sent.jsonl").open("xb") as tx, (tmp_path / "0.received.jsonl").open("xb") as rx:
        sent, received = wire.Meter(cfg, 0, tx), wire.Meter(cfg, 0, rx)
        sent.data["origin_ns"] = received.data["origin_ns"] = 0
        lane.update(sent=sent.data, received=received.data)
        ticks = [wire._due(cfg, 0, end - 1) for _, end in frames]
        for payload, (first, end), tick in zip(payloads, frames, ticks, strict=True):
            sent.add(payload, first, end, tick)
        arrivals = iter(t + 10_000_000 for t in ticks)
        monkeypatch.setattr(wire, "perf_counter_ns", lambda: next(arrivals))
        asyncio.run(wire._Sink(quotes, cfg, 64, received).ingest(FakeSocket(payloads)))
    wire._verify(tmp_path, cfg, 64, lane)
    assert wire._summary(cfg, [lane], "sent")["rows_per_second"] == [200, 200]
    result = wire._summary(cfg, [lane], "received")
    assert result["rows_per_second"] == [192, 200]
    assert result["deadline_debt"] == [8, 8] and result["after_window"] == 8
    assert result["rate_with_drain"] < 200 and not result["over_100k"]
    path = tmp_path / "0.received.jsonl"
    lines = path.read_bytes().splitlines(keepends=True)
    changed = json.loads(lines[0])
    changed["sha256"] = "0" * 64
    path.write_bytes(wire._encode(changed) + b"\n" + lines[1])
    with pytest.raises(ValueError, match="digests"):
        wire._verify(tmp_path, cfg, 64, lane)
    path.write_bytes(lines[0])
    with pytest.raises(ValueError):
        wire._verify(tmp_path, cfg, 64, lane)


def test_lag_violation_keeps_observed_partial_counts():
    meter = wire.Meter(wire.Schedule(), 0, BytesIO())
    meter.data["origin_ns"] = 100
    with pytest.raises(TimeoutError):
        meter.add(b"frame", 0, 64, 100 + 100_000_000)
    assert meter.data["generated"] == 64 and meter.data["lag_hist"][-1] == 64
