from __future__ import annotations

import asyncio
from hashlib import sha256
from types import SimpleNamespace

import pytest

from benchmarks import p4_gateway, p4_realtime
from benchmarks.p4_partitioned import QuotePlan, workload
from benchmarks.p4_realtime import archive_samples, input_digest, options
from benchmarks.p4_samples import SampleStore
from benchmarks.preview_stream import _encode
from test_p4_realtime import QUOTE, RUN


def test_lazy_workload_digest_and_legacy_slices():
    original = [QUOTE, dict(QUOTE, code="B")]
    planned = QuotePlan(original, 42)
    expected = list(workload(original, 42))
    assert list(planned) == expected and list(planned[1:17]) == expected[1:17]
    assert planned[-1]["value"] == original[-1]["value"]
    assert input_digest(planned) == sha256(_encode(
        [{k: v for k, v in row.items() if k != "run_id"} for row in expected])).hexdigest()
    assert QuotePlan(original, 110000)[100003]["seq"] == 100004


@pytest.mark.parametrize("params", [
    ["--merge-ms", "1"], ["--merge-rows", "7"], ["--merge-rows", "65"],
    ["--merge-rows", "8", "--merge-ms", "nan"], ["--kafka-batch", "0"],
    ["--kafka-batch", "33"], ["--restore", "--stagger"],
    ["--kafka-inflight", "2"], ["--kafka-batch", "8", "--kafka-inflight", "3"],
    ["--storage", "stream", "--interval-ms", "1", "--burst", "64"],
])
def test_invalid_pipeline_options(params):
    with pytest.raises(SystemExit):
        options(params)


def test_defaults_and_stream_per_run_bound():
    a = options([])
    assert a.kafka_inflight == 1
    assert (a.storage, a.kafka_batch, a.merge_rows, a.merge_ms, a.stagger) == ("memory", 1, 0, 0, False)
    assert options(["--runs", "8", "--storage", "stream", "--interval-ms", "20"]).runs == 8


def stream(args, n, *, lane=0, start=0):
    samples = [dict(sent=0.0, seq=i + 1) for i in range(n)]
    return p4_gateway.Stream(SimpleNamespace(run=RUN), None, None, None,
                             QuotePlan([QUOTE], n), samples, start, n, ({}, b""), None, args, lane=lane)


def test_group_never_crosses_a_burst_or_advances_without_all_acks(monkeypatch):
    async def run():
        s = stream(options(["--burst", "5", "--kafka-batch", "3"]), 13)
        calls = []
        source = iter(s.quotes)

        async def receive():
            return _encode(next(source))

        async def send(client, batch):
            assert s.acknowledged.qsize() == batch[0]["seq"] - 1
            calls.append([q["seq"] for q in batch])
            if len(calls) == 4:
                raise ValueError("batch failed")

        monkeypatch.setattr(p4_gateway, "send_batch", send)
        with pytest.raises(ValueError, match="batch failed"):
            await s.ingest(SimpleNamespace(receive_bytes=receive))
        assert calls == [[1, 2, 3], [4, 5], [6, 7, 8], [9, 10]]
        assert [s.acknowledged.get_nowait() for _ in range(8)] == list(range(8))
        assert all("ack_ms" not in row for row in s.samples[8:])

    asyncio.run(run())


def test_offsets_and_admission_are_included_in_the_right_clocks(monkeypatch):
    async def run():
        s = stream(options(["--interval-ms", "200", "--runs", "8", "--stagger"]), 16, lane=7)
        now, stamps = [100.0], []

        async def sleep(dt):
            now[0] += dt

        async def send(raw):
            stamps.append(now[0])

        async def recv():
            return '{"acknowledged":16}'

        monkeypatch.setattr(p4_gateway, "clock", lambda: now[0])
        monkeypatch.setattr(p4_gateway.asyncio, "sleep", sleep)
        await s.send(SimpleNamespace(send=send, recv=recv), asyncio.Barrier(1))
        assert stamps == pytest.approx([100.175] * 8 + [100.375] * 8)
        assert not any(row["schedule_lag_ms"] for row in s.samples)
        assert stream(options([]), 1).offset_ms == 0

    asyncio.run(run())


def test_gateway_failure_interrupts_full_admission_without_waiting_for_socket(monkeypatch):
    from contextlib import asynccontextmanager
    from io import StringIO

    async def run():
        s = stream(options([]), 129)
        for _ in range(128):
            await s.admission.acquire()
        blocked = asyncio.Event()

        async def idle(*args):
            await asyncio.Event().wait()

        async def receive(socket):
            await blocked.wait()
            s.failure = OSError("broker failure")
            s.ingress_failed.set()
            await idle()

        async def acquire():
            blocked.set()
            await idle()

        @asynccontextmanager
        async def connect(*args):
            yield object()

        monkeypatch.setattr(p4_gateway, "connect", connect)
        monkeypatch.setattr(s.admission, "acquire", acquire)
        for name in ("infer", "check_batches", "capture", "source"):
            monkeypatch.setattr(s, name, idle)
        monkeypatch.setattr(s, "receive", receive)
        async with asyncio.timeout(2):
            with pytest.raises(OSError, match="broker failure") as caught:
                await s.exchange("unused", asyncio.Barrier(1), {}, StringIO())
        assert isinstance(caught.value.__cause__, ExceptionGroup)
        assert caught.value.__cause__.subgroup(RuntimeError) is not None
        assert s.sent == s.received == 0

    asyncio.run(run())


def test_shared_epoch_counts_late_wakeup_against_first_plan(monkeypatch):
    async def run():
        args = options(["--isolation", "process", "--model", "pipe", "--journal", "worker",
                        "--audit", "process", "--storage", "stream", "--stagger", "--interval-ms", "32",
                        "--runs", "8"])
        s = stream(args, 8, lane=1)
        now = [100.]

        async def start_time(arrived):
            assert arrived == 100.
            now[0] += .011
            return 100.002

        async def send(raw):
            pass

        async def recv():
            return '{"acknowledged":8}'

        monkeypatch.setattr(p4_gateway, "clock", lambda: now[0])
        await s.send(SimpleNamespace(send=send, recv=recv), SimpleNamespace(start_time=start_time))
        assert s.send_epoch == 100.002
        assert all(row["schedule_lag_ms"] == pytest.approx(5) for row in s.samples)

    asyncio.run(run())


def test_merged_commit_tracks_original_compute_and_one_durable_clock(monkeypatch):
    async def run():
        s = stream(options(["--merge-rows", "16"]), 9)
        s.lease = SimpleNamespace(owner="one", epoch=2)

        async def timed(fn, owner, epoch, facts):
            assert (owner, epoch) == ("one", 2)
            assert [r["seq"] for r in facts] == list(range(1, 10))
            return 9, 11.0, 12.0

        s.service = SimpleNamespace(lane=SimpleNamespace(timed=timed), append_preview=object())
        facts = [dict(seq=i + 1) for i in range(9)]
        for row in s.samples:
            row["checked"] = 9.5
        for batch in [(0, facts[:8], 7.0), (8, facts[8:], 9.0), None]:
            s.verified.put_nowait(batch)
        times = iter([10., 13.])
        monkeypatch.setattr(p4_gateway, "clock", lambda: next(times))
        await s.commit()
        assert (s.commits, s.merged_commits, s.max_commit) == (1, 1, 9)
        assert s.samples[0]["join_ms"] == 3000 and s.samples[-1]["join_ms"] == 1000
        assert all(x["durable"] == 12 and x["commit_rows"] == 9 for x in s.samples)

    asyncio.run(run())


def test_archives_keep_partial_samples_and_fail_closed_on_invalid_completion(tmp_path):
    samples = SampleStore(2)
    samples[0].update(sent=1.0, visible=1.1)
    report = dict(lanes=[dict(run=RUN, samples=samples)], complete=True)
    sent, seen, errors = archive_samples(tmp_path, report)
    assert sent == seen == len(errors) == 1 and not report["complete"]
    path = tmp_path / f"{RUN}.samples.jsonl"
    assert len(path.read_text().splitlines()) == 2
    assert "samples" not in report["lanes"][0]


def test_segmented_audit_requires_final_snapshot_exhaustion_and_checks_ws(monkeypatch):
    rows = [dict(seq=i, kafka_offset=i, kafka_partition=0, day=QUOTE["day"], code="A",
                 features={}, state={}, alerts=[]) for i in range(1, 104)]
    exhausted = []

    def scan():
        yield from rows
        exhausted.append(True)

    journal = SimpleNamespace(iter_verified=scan)
    service = SimpleNamespace(journal=journal, contract="test")
    spool = SimpleNamespace(positions={r["seq"]: (0, r["seq"]) for r in rows},
                            visible=[sha256(_encode(r)).digest() for r in rows])
    pages = []

    def page(base, run, kind, after):
        pages.append(after)
        items = [dict(kind=kind, run_id=run, contract="test", seq=r["seq"], source_seq=r["seq"], payload=r)
                 for r in rows[after:after + 100]]
        return dict(items=items, next_cursor=after + len(items), done=after + len(items) == len(rows))

    def compare(reference, seed, quotes, facts):
        assert all(a == b for a, b in zip(quotes, facts, strict=True))

    monkeypatch.setattr(p4_realtime, "page", page)
    monkeypatch.setattr(p4_realtime, "_verify_prefix", compare)
    args = ("gateway", service, spool, None, {"run_id": RUN}, rows, len(rows), {})
    digest, business, last = p4_realtime.audit_stream(*args)
    assert exhausted == [True] and pages == [0, 100] and last == rows[-1]
    assert digest == p4_realtime.final_digest(rows)
    assert business == p4_realtime.final_digest(
        {k: v for k, v in r.items() if not k.startswith("kafka_")} for r in rows)
    spool.visible[-1] = b"wrong"
    with pytest.raises(ValueError, match="WebSocket"):
        p4_realtime.audit_stream(*args)

    with pytest.raises(InterruptedError, match="cancelled"):
        p4_realtime.audit_stream(*args, cancelled=SimpleNamespace(is_set=lambda: True))


def test_disk_full_cannot_turn_partial_evidence_into_an_empty_success(tmp_path, monkeypatch):
    samples = SampleStore(2)
    samples[0]["sent"] = 1

    def disk_full(*args):
        raise OSError("out of space")

    monkeypatch.setattr(samples, "rows", disk_full)
    report = dict(lanes=[dict(run=RUN, samples=samples)], complete=True)
    _, _, failures = archive_samples(tmp_path, report)
    assert len(failures) == 2 and not report["complete"]
    assert report["lanes"][0]["unknown_counts"] and "samples" not in report["lanes"][0]


def test_delayed_sample_check_preserves_transaction_boundary():
    s = stream(options([]), 2)
    for row in s.samples:
        row.update(durable=1.0, visible=1.25, schedule_lag_ms=5, input_to_visible_ms=300)
    s.spool = SimpleNamespace(preview=[b"one"], verify_outputs=lambda: None)
    with pytest.raises(ValueError, match="missing spooled output"):
        s.finish_samples()
    s.spool.preview.append(b"two")
    s.finish_samples()
    assert [(r["websocket_ms"], r["planned_to_visible_ms"]) for r in s.samples] == [(250, 305)] * 2
