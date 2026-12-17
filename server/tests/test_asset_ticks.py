import asyncio
from types import SimpleNamespace

from aiokafka import TopicPartition
import pytest

from server.benchmarks.asset_ticks import combine, point, template, verify_point
from server.benchmarks.realtime_features import check_drained, finish_job, workload


def test_cycle_reset_and_nonpositive_prices():
    rows, codes = template([workload(i, 4) for i in range(10)])
    assert len(rows) == 39 and len(codes) == 4
    assert rows[21][3] is None and rows[25][3] is None
    last = {}
    for cycle in range(2):
        for i, (code, stamp, value, ret, _) in enumerate(rows):
            event = point("r", cycle, i, code, stamp, value)
            event.update(log_return=ret, sample_count=int(ret is not None))
            assert verify_point(event, "r", rows, 78, last) == cycle * 39 + i


@pytest.mark.parametrize("change", [dict(run_id="other"), dict(value=0.1), dict(sample_count=1),
                                    dict(log_return=0.0), dict(event_id="r:0:9")])
def test_rejects_modified_or_unsent_observations(change):
    rows, _ = template([workload(i, 3) for i in range(2)])
    event = point("r", 0, 0, *rows[0][:3])
    event.update(log_return=None, sample_count=0)
    with pytest.raises(ValueError):
        verify_point({**event, **change}, "r", rows, 1, {})


def test_rejects_missing_predecessor_and_duplicate():
    rows, _ = template([workload(i, 3) for i in range(2)])
    last = {}
    first = dict(point("r", 0, 0, *rows[0][:3]), sample_count=0, log_return=None)
    later = dict(point("r", 0, 3, *rows[3][:3]), sample_count=1, log_return=rows[3][3])
    with pytest.raises(ValueError, match="reordered"):
        verify_point(later, "r", rows, 6, last)
    verify_point(first.copy(), "r", rows, 6, last)
    with pytest.raises(ValueError, match="duplicate"):
        verify_point(first, "r", rows, 6, last)


def test_independent_workers_cover_the_input_and_preserve_asset_order():
    batches = [workload(i, 32) for i in range(10)]
    all_rows, mapping = template(batches, 4)
    ids = set()
    for worker in range(2):
        rows, codes = template(batches, 4, worker, 2)
        assert set(codes.values()) == {worker, worker + 2}
        assert [r[:4] for r in rows] == [r[:4] for r in all_rows if mapping[r[0]] % 2 == worker]
        last = {}
        for cycle in range(2):
            for index, (code, stamp, price, ret, _) in enumerate(rows):
                event = dict(point("run", cycle, index, code, stamp, price),
                             log_return=ret, sample_count=int(ret is not None))
                ids.add(event["event_id"])
                if cycle and not index:
                    with pytest.raises(ValueError, match="reordered"):
                        verify_point(event.copy(), "run", rows, len(rows) * 2, {})
                verify_point(event, "run", rows, len(rows) * 2, last)
    assert len(ids) == len(all_rows) * 2


def test_parallel_rate_includes_stagger_and_drain_and_pools_raw_samples():
    def result(p, start, samples):
        return dict(start_s=start, send_s=60, elapsed_s=65, controls=1, verified=len(samples),
                    sent=len(samples), targets={p: len(samples) + 1}, positions={p: 9}), samples

    a, b = result(0, 10, [1, 2, 3]), result(1, 12, [100])
    summary, targets, positions = combine([a, b], 2)
    assert summary["committed_per_s"] == 4 / 67
    assert summary["overlap_s"] == 58 and summary["committed_ms"]["p50"] == 2.5
    assert targets == {0: 4, 1: 2} and positions == {0: 9, 1: 9}
    with pytest.raises(ValueError, match="overlapping"):
        combine([a, a], 2)
    with pytest.raises(ValueError, match="missing"):
        combine([a], 2)


def test_check_drained_detects_extra_output_on_second_partition():
    parts = [TopicPartition("out", i) for i in range(2)]

    class Reader:
        async def end_offsets(self, partitions):
            return dict.fromkeys(partitions, 9)

        async def getmany(self, timeout_ms):
            return {parts[1]: [object()]}

    with pytest.raises(ValueError, match="extra"):
        asyncio.run(check_drained(Reader(), parts))


def test_final_barrier_waits_for_all_partitions(monkeypatch):
    calls = []

    class Manager:
        async def ensure_running(self, job):
            calls.append("running")

        async def final_checkpoint(self, job):
            calls.append("checkpoint")

    class Admin:
        async def list_consumer_group_offsets(self, group):
            calls.append(group)
            return {TopicPartition("in", p): SimpleNamespace(offset=n)
                    for p, n in enumerate([10, len(calls)])}

    async def sleep(delay):
        assert delay > 0

    monkeypatch.setattr(asyncio, "sleep", sleep)
    stages = {}
    asyncio.run(finish_job(Manager(), "job", Admin(), "r", "in", {0: 10, 1: 4}, stages))
    assert calls == ["running", "checkpoint", "marketlens-flink-r", "marketlens-flink-r"]
    assert stages["input_committed"] == {0: 10, 1: 4}
