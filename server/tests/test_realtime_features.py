import asyncio
from datetime import date
from types import SimpleNamespace

import pytest
from aiokafka import TopicPartition

from market_core.domain.events import MarketDayEvent
from server.benchmarks.realtime_features import (
    BenchmarkJob, SESSION, burst_plan, check_drained, competition_days, finish_job, reference, run_bursts, verify_features,
    eligible_counts, verify_window, window_delays, workload,
)


def test_only_explicit_feature_job_changes_arguments():
    manager = BenchmarkJob(dict(rest_url="http://unused", output_topic="output", late_topic="late",
                                checkpoint_interval_ms=5000, checkpoint_dir="checkpoints", features=False))
    kafka = dict(topic="input", bootstrap_servers="kafka")
    baseline = manager._program_args(SESSION, "run", kafka)
    assert "5000" in baseline and "--benchmarkFeatures" not in baseline
    manager.settings["features"] = True
    assert manager._program_args(SESSION, "run", kafka) == baseline + ["--benchmarkFeatures", "true"]
    manager.settings.update(features=False, full_features=True)
    assert manager._program_args(SESSION, "run", kafka) == baseline + ["--benchmarkFullFeatures", "true"]


@pytest.mark.parametrize("args", [(8, 1, 6, True), (15, 2, 6, False), (16, 2, 1, True), (100, 0, 6, False)])
def test_rejects_invalid_burst_schedule(args):
    with pytest.raises(ValueError):
        burst_plan(*args)


def test_resident_hints_skip_open_windows_and_keep_final_target(monkeypatch):
    plan = burst_plan(25, 3, 6.5, True)
    assert plan == [(0, 8, 0), (8, 16, 6.5), (16, 25, 13)]
    calls = []
    records = []
    counts = iter([5, 12, 24])

    async def sleep(delay):
        assert delay >= 0

    async def produce(begin, end):
        calls.append((begin, end))
        return end + (end == 25)

    class Manager:
        async def ensure_running(self, job):
            assert job == "resident"

        async def request_output_checkpoint(self, job):
            calls.append(job)

    monkeypatch.setattr(asyncio, "sleep", sleep)
    eligible = eligible_counts([workload(i, 4) for i in range(25)], plan)
    result = asyncio.run(run_bursts(plan, eligible, produce, Manager(), "resident", lambda: next(counts), True, records))
    assert result == 26
    assert calls == [(0, 8), (8, 16), "resident", (16, 25), "resident"]
    assert [row["eligible"] for row in records] == [5, 13, 25]


def test_event_time_gaps_and_trailing_control_use_the_first_qualifying_send():
    batches = [workload(i, 3) for i in (0, 1, 4, 5)]
    assert eligible_counts(batches, [(0, 3, 0), (3, 4, 6)]) == [2, 4]
    wait, visible = window_delays(batches, [0, 1, 4, 5], 6, [5, 5, 7, 7])
    assert wait["max"] == 4000 and visible["max"] == 1000
    with pytest.raises(ValueError, match="before"):
        window_delays(batches, [0, 1, 4, 5], 6, [3, 5, 7, 7])


def test_six_columns_use_only_available_history_and_preserve_nulls():
    import math

    batches = [workload(i, 4) for i in range(100)]
    rows, complete = reference(batches, six_columns=True)
    assert complete == 40
    assert math.isnan(rows[18]["trend"]) and math.isfinite(rows[19]["trend"])
    assert math.isnan(rows[19]["correlation"]) and math.isfinite(rows[20]["correlation"])
    assert math.isnan(rows[59]["momentum"]) and math.isfinite(rows[60]["momentum"])
    prefix, _ = reference(batches[:61], six_columns=True)
    assert prefix[-1] == rows[60]
    for key in ("trend", "momentum", "correlation"):
        with pytest.raises(ValueError, match=key):
            verify_features({**rows[60], key: rows[60][key] + 1e-9}, rows[60])


def test_reference_matches_model_and_excludes_invalid_pairs():
    rows, complete = reference([workload(i, 4) for i in range(100)])
    assert complete == 20
    assert [rows[i]["sample_count"] for i in (0, 1, 5, 6, 8, 9, 10)] == [0, 4, 3, 3, 3, 3, 4]
    verify_features({"market_return": None, "sample_count": 0, "volatility": None}, rows[0])
    for key, bad in (("market_return", None), ("sample_count", -1), ("volatility", float("nan"))):
        with pytest.raises(ValueError):
            verify_features({**rows[20], key: bad}, rows[20])


def test_window_rejects_wrong_run_modified_values_and_wrong_bounds():
    event = MarketDayEvent.from_batch(SESSION, "r", workload(0, 3)).to_dict()
    start = (date(2000, 1, 1) - date(1970, 1, 1)).days * 86400000
    result = dict(event, window_start=start, window_end=start + 86400000, asset_count=3, input_records=3)
    verify_window(result, event)
    for change in (dict(run_id="other"), dict(window_end=start), dict(payload={"observations": []})):
        with pytest.raises(ValueError):
            verify_window({**result, **change}, event)


def test_final_checkpoint_and_offset_barrier_include_control():
    calls = []

    class Manager:
        async def ensure_running(self, job):
            calls.append("running")

        async def final_checkpoint(self, job):
            calls.append("checkpoint")

    class Admin:
        async def list_consumer_group_offsets(self, group):
            calls.append(group)
            return {TopicPartition("source", 0): SimpleNamespace(offset=len(calls))}

    stages = {}
    asyncio.run(finish_job(Manager(), "j", Admin(), "r", "source", 4, stages))
    assert calls == ["running", "checkpoint", "marketlens-flink-r", "marketlens-flink-r"]
    assert stages["input_committed"] == stages["input_target"] == 4


def test_drain_rejects_extra_committed_messages():
    class Consumer:
        async def end_offsets(self, partitions):
            return {partitions[0]: 2}

        async def getmany(self, timeout_ms):
            return {"output": ["unexpected"]}

    with pytest.raises(ValueError, match="extra"):
        asyncio.run(check_drained(Consumer(), ["output"]))


def test_real_input_filters_yields_and_aligns_by_price_dates(tmp_path):
    root = tmp_path / "目标资产价格变量"
    root.mkdir()
    (root / "代码对照.csv").write_text(
        "状态,名称,大类,Wind代码,字段,交易日历,起始,结束,条数\n"
        "ok,price,test,C,close,all,2020-01-01,2020-01-03,2\n"
        "ok,rate,test,R,yield,all,2020-01-02,2020-01-02,1\n", encoding="utf8")
    (root / "price.csv").write_text("date,close\n2020-01-01,5\n2020-01-03,-13.1\n", encoding="utf8")
    (root / "rate.csv").write_text("date,yield\n2020-01-02,2\n", encoding="utf8")
    batches = competition_days(tmp_path, date(2020, 1, 2), 1)
    assert batches[0].event_date == date(2020, 1, 3)
    assert [(o.code, o.value) for o in batches[0].observations] == [("C", -13.1)]
    with pytest.raises(ValueError, match="not enough"):
        competition_days(tmp_path, date(2020, 1, 2), 2)
