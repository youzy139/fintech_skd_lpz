from __future__ import annotations

import asyncio
from io import StringIO
import json
from types import SimpleNamespace

import pytest

from benchmarks.p4_cpu_cold import _joined
from benchmarks.p4_gateway import ReadyPrefix, Stream
from benchmarks.p4_join_trace import HEADERS, _batch, _events, _producer, _times
from benchmarks.p4_partitioned import Partitioned
from benchmarks.p4_realtime import options


def test_ordered_prefix_bound_gap_duplicate_timeout_and_restore():
    async def exercise():
        ready = ReadyPrefix(15, 3)
        ready.arrive(16, b"second")
        with pytest.raises(ValueError, match="duplicate"):
            ready.arrive(16, b"other")
        with pytest.raises(ValueError, match="outside"):
            ready.arrive(18, b"overflow")
        with pytest.raises(ValueError, match="noncontiguous"):
            await ready.take(16, 1)
        task = asyncio.create_task(ready.take(15, 3))
        asyncio.get_running_loop().call_soon(ready.arrive, 15, b"first")
        assert await task == [b"first", b"second"]
        assert ready.cursor == 17 and not ready.slots
        with pytest.raises(ValueError, match="outside"):
            ready.arrive(15, b"replayed")
        with pytest.raises(TimeoutError, match="seq 18"):
            await ready.take(17, 1, timeout=0)
        assert ready.cursor == 17

    asyncio.run(exercise())


@pytest.mark.parametrize("corrupt", [True, False])
def test_ready_prefix_verifies_before_release_and_does_not_await_slow_tail(corrupt):
    async def exercise():
        target = Stream.__new__(Stream)
        target.config = SimpleNamespace(merge_rows=16)
        target.trace_join, target.provisional = True, False
        target.end = 3
        target.client = SimpleNamespace(positions={i: (2, i) for i in range(1, 4)})
        target.quotes = [dict(seq=i, code="X") for i in range(1, 4)]
        target.samples = [{}, {}, {}]
        target.prefix = ReadyPrefix(0)
        target.predictions, target.verified = asyncio.Queue(4), asyncio.Queue(4)
        facts = [dict(seq=i, features={"sample_count": i}) for i in range(1, 4)]
        target.predictions.put_nowait((0, facts, 1.))
        target.predictions.put_nowait(None)

        def arrive(seq):
            value = dict(seq=seq, code="X", compute_ns=10, complete=False, partition=2, offset=seq,
                         features={"sample_count": seq + int(corrupt and seq == 3)})
            target.prefix.arrive(seq - 1, json.dumps(value).encode())

        arrive(1)
        arrive(2)
        async with asyncio.timeout(2):
            task = asyncio.create_task(target.check_batches())
            first, group, computed = await target.verified.get()
            assert first == 0 and [r["seq"] for r in group] == [1, 2] and computed == 1.
            assert all(r["ready_rows"] == 2 and r["matched_at"] <= r["checked"] for r in target.samples[:2])
            assert not target.samples[2] and not task.done()
            arrive(3)
            if corrupt:
                with pytest.raises(ValueError, match="mismatch"):
                    await task
                assert target.verified.empty() and "checked" not in target.samples[2]
            else:
                await task
                assert target.verified.get_nowait() == (2, [facts[-1]], 1.)
                assert target.verified.get_nowait() is None

    asyncio.run(exercise())


def test_only_preview_is_stamped_on_getmany_return():
    async def exercise():
        client = Partitioned.__new__(Partitioned)
        client.inputs, client.outputs = [], ["preview", "out"]
        client.trace_join, client.source_consumer = True, None
        values = [{"preview": [b"a", b"b"], "out": [b"transaction"]}]

        async def getmany(**kwargs):
            if values:
                return values.pop()
            await asyncio.Future()

        client.consumer = SimpleNamespace(getmany=getmany)
        async with asyncio.timeout(2), client.fetching("drain"):
            first, poll = await client.next_record("preview")
            assert first == b"a" and poll > 0
            assert await client.next_record("preview") == (b"b", poll)
            assert await client.next_record("out") == b"transaction"

    asyncio.run(exercise())


def _rows(split):
    result = []
    for i in range(2):
        checked = 1.06 if split and not i else 1.11
        result.append(dict(seq=i + 1, partition=3, offset=i + 1, preview_partition=0,
                           preview_offset=i, sent=1., source_ms=15., queue_ms=5., model_ms=20.,
                           preview_ms=30. + 70 * i, response_ms=10., checked=checked, durable=1.12,
                           join_ms=(checked - 1.04) * 1000 + 1, verified_wait_ms=1., committed_ms=130.,
                           batch=2, ready_rows=1 if split else 2, model_end_at=1.04, model_return_at=1.05,
                           preview_poll_at=1.029 + 0.07 * i, preview_received_at=1.03 + 0.07 * i,
                           preview_ready_at=1.031 + 0.07 * i, matched_at=1.055 + .05 * i,
                           preview_wall_ns=2_030_000_000 + i * 70_000_000))
    return result


def test_model_batch_and_prefix_clocks_are_not_interchangeable():
    info, values = _batch(_rows(False), "run", True, False)
    assert info["ready_at_end"] == 1 and info["missing_seq"] == [2] and info["last_partition"] == 3
    assert values[0][5] == pytest.approx(51.)
    rows = _rows(True)
    info, values = _batch(rows, "run", True, True)
    assert info["verification_groups"] == [1, 1]
    assert values[0][3:6] == (0., 0., 0.)
    assert [w for _, w, _ in _joined(rows, ready_prefix=True)] == pytest.approx([0., 50.])
    with pytest.raises(ValueError):
        list(_joined(rows))
    rows[0]["ready_rows"] = 3
    with pytest.raises(ValueError):
        _batch(rows, "run", True, True)


def test_producer_ack_can_follow_poll_without_hiding_signed_interval():
    row = _rows(False)[0]
    t1 = (1, 3, 1, 1_010_000_000, 2_010_000_000)
    ack = (1, 0, 0, 1_012_000_000, 1_033_000_000, 2_012_000_000, 2_033_000_000)
    assert _times(row, t1, ack)[:7] == pytest.approx([10., 2., 21., -4., 17., 1., 1.])
    for changes in ({"offset": 2}, {"preview_offset": 1}, {"preview_poll_at": .5}, {"matched_at": 1.12}):
        with pytest.raises(ValueError):
            _times(dict(row, **changes), t1, ack)


def test_restored_csv_checks_all_epochs_and_rejects_unacknowledged_or_duplicate(tmp_path):
    run = "a" * 32
    for seq in (2, 1):
        (tmp_path / f"ready-{run}-{seq}.csv").write_text(
            HEADERS["ready"] + f"\n{run},{seq},2,1,11,22\n")
    assert [r[0] for r in _producer(tmp_path, run, "ready", 2)] == [1, 2]
    with pytest.raises(ValueError, match="trailing"):
        list(_producer(tmp_path, run, "ready", 1))
    with pytest.raises(ValueError, match="missing"):
        list(_producer(tmp_path, run, "ready", 3))
    failed = StringIO(HEADERS["ack"] + f"\n{run},1,0,0,10,20,30,40,failed\n")
    with pytest.raises(ValueError, match="failed"):
        list(_events(failed, run, "ack"))
    duplicate = StringIO(HEADERS["ready"] + "\n" + f"{run},1,1,1,11,22\n" * 2)
    with pytest.raises(ValueError, match="sequence"):
        list(_events(duplicate, run, "ready"))


@pytest.mark.parametrize("flags", [["--ready-prefix"], ["--trace-join"]])
def test_join_experiments_require_isolated_pipeline(flags):
    with pytest.raises(SystemExit):
        options(flags)
    assert not options([]).trace_join and not options([]).ready_prefix
