from __future__ import annotations

import asyncio
from hashlib import sha256
import json
import math
from time import monotonic
from types import SimpleNamespace

from aiokafka import TopicPartition
from aiokafka.errors import GroupCoordinatorNotAvailableError
import pytest

from server.benchmarks.feature_visible import (
    Lane,
    _encode,
    encode_quote,
    finish_feature_job,
    produce_lane,
    parse_workload,
    quote,
    readback,
    redis_channel,
    redis_key,
    redis_prefix,
    seed,
    summarize,
    validate_payload,
    resolve_workload,
)


def test_synthetic_contract_has_bounded_revisions_and_sixty_prior_days():
    run = "a" * 32
    header = seed(run, 39)
    assert len(header["history"]) == 60
    assert len(header["codes"]) == 39
    assert all(row["date"] < header["day"] for row in header["history"])
    first, last = quote(run, 1, 39), quote(run, 78, 39)
    assert first["revision"] == 1 and last["revision"] == 2
    assert first["code"] == "ASSET000" and last["code"] == "ASSET038"
    assert quote(run, 1009, 39)["value"] == -13.1
    assert redis_channel(run) == redis_prefix(run) + ":events"
    assert redis_key(run, b"payload") == redis_prefix(run) + ":" + sha256(b"payload").hexdigest()
    for assets in (1, 3, 39):
        for seq in range(1, 2000):
            assert encode_quote(run, seq, assets) == _encode(quote(run, seq, assets))


def test_validate_payload_checks_identity_features_and_duplicate_order():
    lane = Lane(0, 3, 1)
    item = quote(lane.run, 1, 3)
    item.pop("kind")
    features = dict.fromkeys(("market_return", "volatility", "momentum", "trend", "correlation"))
    features["sample_count"] = 1
    item.update(features=features, compute_ns=100)
    raw = json.dumps(item, separators=(",", ":")).encode()
    validate_payload(lane, 1, raw)
    assert lane.keys[1] == redis_key(lane.run, raw)
    assert lane.compute_ns[1] == 100
    lane.received_at[1] = 1.0
    lane.received_count = 1
    with pytest.raises(ValueError, match="duplicate"):
        validate_payload(lane, 1, raw)


def test_validate_payload_rejects_non_finite_and_changed_source():
    lane = Lane(0, 3, 1)
    item = quote(lane.run, 1, 3)
    item.pop("kind")
    item.update(features=dict(market_return=math.nan, volatility=None, momentum=None,
                              trend=None, correlation=None, sample_count=1), compute_ns=100)
    with pytest.raises(ValueError, match="non-finite"):
        validate_payload(lane, 1, json.dumps(item).encode())
    item["features"]["market_return"] = 0.0
    item["value"] += 1
    with pytest.raises(ValueError, match="source payload"):
        validate_payload(lane, 1, json.dumps(item).encode())


def test_readback_verifies_every_key_and_content():
    async def run():
        lane = Lane(0, 3, 1)
        raw = json.dumps({"seq": 1}, separators=(",", ":")).encode()
        key = redis_key(lane.run, raw)
        lane.keys[1] = key

        class FakeRedis:
            async def mget(self, keys):
                assert keys == [key]
                return [raw]

        result = await readback(FakeRedis(), [lane])
        assert result["records"] == 1
        assert result["elapsed_ms"] >= 0

    asyncio.run(run())


def test_summary_separates_steady_rate_latency_and_backlog():
    lane = Lane(0, 3, 200)
    start = 100.0
    for seq in range(1, 201):
        lane.sent_at[seq] = start + (seq - 1) / 10
        lane.ack_at[seq] = lane.sent_at[seq] + 0.001
        lane.received_at[seq] = lane.sent_at[seq] + 0.02
        lane.compute_ns[seq] = 1000
        lane.keys[seq] = "key"
        lane.schedule_lag_ms.append(0.0)
    result = summarize([lane], start, 20)
    assert result["records"] == 200
    assert result["offered_per_s"] == pytest.approx(200 / 19.9)
    assert result["feature_visible_per_s"] == pytest.approx(200 / 19.92)
    assert result["input_to_feature_visible_ms"]["p95"] == pytest.approx(20)
    assert result["steady"]["feature_visible_per_s"] == pytest.approx(10)
    assert result["steady"]["backlog_at_start"] == 0
    assert result["steady"]["backlog_at_end"] == 0
    assert result["steady"]["backlog_change"] == 0
    assert result["steady"]["remaining_records_after_window"] == 0
    assert result["reference_targets"] == {
        "throughput_over_100k": False, "p95_under_100ms": True, "backlog_not_growing": True,
    }


def test_workload_profiles_select_separate_throughput_and_latency_targets():
    throughput = parse_workload(["--profile", "throughput"])
    assert (throughput.lanes, throughput.seconds, throughput.rate_per_lane, throughput.redis_batch) == (8, 20, 13000, 256)
    assert throughput.lanes * throughput.rate_per_lane == 104_000
    latency = parse_workload(["--profile", "latency"])
    assert (latency.lanes, latency.seconds, latency.rate_per_lane, latency.redis_batch) == (8, 20, 5000, 256)
    assert latency.lanes * latency.rate_per_lane == 40_000
    default = parse_workload([])
    assert (default.profile, default.lanes, default.rate_per_lane, default.redis_batch) == ("custom", 8, 12500, 256)
    assert resolve_workload("latency", rate_per_lane=6000)["rate_per_lane"] == 6000
    assert resolve_workload("throughput", assets=3)["assets"] == 3
    with pytest.raises(SystemExit) as error:
        parse_workload(["--profile", "unknown"])
    assert error.value.code == 2


def test_microburst_does_not_publish_before_its_shared_deadline():
    async def run():
        lane = Lane(0, 3, 32)

        class FakeProducer:
            async def send(self, topic, payload, partition):
                item = json.loads(payload)
                future = asyncio.get_running_loop().create_future()
                future.set_result(SimpleNamespace(partition=0, offset=item["seq"]))
                return future

        await produce_lane(lane, FakeProducer(), monotonic() - 0.1, 10000)
        assert len(lane.schedule_lag_ms) == 32
        assert min(lane.schedule_lag_ms) >= 0

    asyncio.run(run())


def test_final_offset_poll_retries_transient_coordinator_initialization():
    async def run():
        lane = Lane(0, 3, 2)
        lane.job = "job"

        class FakeManager:
            async def ensure_running(self, job):
                assert job == "job"

            async def final_checkpoint(self, job):
                assert job == "job"

        class FakeAdmin:
            def __init__(self):
                self.calls = 0

            async def list_consumer_group_offsets(self, group):
                self.calls += 1
                if self.calls <= 2:
                    raise GroupCoordinatorNotAvailableError("initializing")
                return {TopicPartition(lane.topic, 0): SimpleNamespace(offset=3)}

        lane.manager = FakeManager()
        stage = {}
        await finish_feature_job(lane, FakeAdmin(), stage)
        assert stage["coordinator_retries"] == 2
        assert stage["input_committed"] == 3
        assert stage["input_target"] == 3

    asyncio.run(run())
