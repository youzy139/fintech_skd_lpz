"""Bounded model bursts must keep the original result and confirmation contracts."""
from __future__ import annotations

import asyncio
from hashlib import sha256
import json
from time import perf_counter

import pytest

from benchmarks.adaptive_batch import AdaptiveBatchPolicy, P4BatchPolicy, adaptive_group, validate_p4_policy
from benchmarks.p4_ladder import step, summarize
from benchmarks.p4_merge import merged
from benchmarks.p4_model_inbox import ModelInbox
from benchmarks.p4_realtime import options
from benchmarks.p4_samples import SampleStore, read_samples, streaming_summary
from benchmarks.p4_stream_ladder import _source_groups
from benchmarks.preview_commit import _verify_prefix
from benchmarks.preview_model_process import _validate, resident
from benchmarks.preview_stream import _encode
from test_p4_commit_metrics import business
from test_preview_model_process import RUN, example


CONFIG = dict(isolation="process", source_pipeline=True, vector=True, business_commit=True,
              merge_rows=32, limit=32, max_wait_ms=1)


@pytest.mark.parametrize("change", [
    dict(limit=64), dict(limit=True), dict(limit=16.), dict(limit=12), dict(merge_rows=16),
    dict(merge_rows=65), dict(merge_rows=32.), dict(max_wait_ms=11), dict(max_wait_ms=float("nan")),
    dict(vector=False), dict(isolation="shared"), dict(source_pipeline=False), dict(business_commit=False),
])
def test_wider_model_batches_require_compatible_lanes_and_whole_group_commits(change):
    assert validate_p4_policy({}) == P4BatchPolicy(8, 0)
    with pytest.raises(ValueError):
        AdaptiveBatchPolicy(16)
    with pytest.raises(ValueError):
        validate_p4_policy(dict(CONFIG, **change))


@pytest.mark.parametrize("limit", [16, 32])
def test_drain_ready_prefix_without_restarting_the_head_deadline(limit):
    args = options(("--source-pipeline --source-batch 8 --business-commit --vector --isolation process "
                    "--storage stream --model pipe --audit process --journal worker --merge-rows 32 "
                    f"--limit {limit} --max-wait-ms 1").split())

    async def check():
        inbox = ModelInbox()
        policy = validate_p4_policy(vars(args))
        assert policy == P4BatchPolicy(limit, 1)
        await inbox.put_group([(0, perf_counter())])
        assert (await adaptive_group(inbox, None, 0, 99, policy))[1:] == (0, "direct")
        await inbox.put_group([(i, perf_counter()) for i in range(1, 33)])
        for first in range(1, 33, limit):
            group, wait, mode = await adaptive_group(inbox, None, first, 99, policy)
            assert [i for i, _ in group] == list(range(first, first + limit))
            assert wait == 0 and mode == "burst"
        await inbox.put_group([(33, perf_counter() - 1), (34, perf_counter())])
        group, wait, mode = await adaptive_group(inbox, None, 33, 99, policy)
        assert len(group) == 2 and wait == 0 and mode == "burst"
        assert inbox.empty()

    asyncio.run(check())


def test_merge_preserves_whole_rpcs_and_refuses_a_too_small_writer():
    async def check():
        queue = asyncio.Queue()
        batches = [(0, [{}] * 16, 1.), (16, [{}] * 8, 2.), (24, [{}] * 32, 3.)]
        for item in [*batches, None]:
            queue.put_nowait(item)
        with pytest.raises(ValueError, match="batch limit"):
            await anext(merged(queue, 16, 0, batch_limit=32))
        assert [g async for g in merged(queue, 32, 0, batch_limit=32)] == [batches[:2], batches[2:]]

    asyncio.run(check())


def _revisions(seed, initial):
    digest = sha256(_encode(seed)).digest()
    items = []
    for i in range(48):
        revision, pos = divmod(i, len(initial))
        q = initial[pos][0]
        quote = dict(q, seq=i + 1, revision=revision + 1, value=q["value"] + revision / 32)
        digest = sha256(digest + _encode(quote)).digest()
        items.append((quote, digest.hex(), 0.))
    return items


@pytest.mark.parametrize("mode", ["pipe", "shm"])
def test_wide_worker_matches_each_scalar_revision_and_recovers_from_a_different_batch_cut(mode):
    engine, seed, initial = example()
    items = _revisions(seed, initial)
    quotes = [q for q, _, _ in items]
    with pytest.raises(ValueError):
        _validate(items[:16], RUN, seed["day"], 1)
    with pytest.raises(ValueError):
        _validate(items[:33], RUN, seed["day"], 1, 32)

    async def check():
        stage = {}
        async with resident(mode, engine, {}, RUN, 1, stage, vector=True, batch_limit=32) as worker:
            first, _, _ = await worker.infer(items[:32])
            last, _, _ = await worker.infer(items[32:])
        assert stage["model_worker"]["batch_limit"] == 32
        assert stage["model_worker"]["batches"] == 2
        assert stage["model_worker"]["exitcode"] == 0
        _verify_prefix(engine, seed, quotes, first + last)
        prefix, _ = _verify_prefix(engine, seed, quotes[:16], first[:16])
        async with resident(mode, engine, prefix, RUN, 17, {}, vector=True, batch_limit=16) as restored:
            replayed, _, _ = await restored.infer(items[16:32])
            tail, _, _ = await restored.infer(items[32:])
        assert _encode(replayed + tail) == _encode(first[16:] + last)

    asyncio.run(check())


def test_archive_verifies_batch_count_per_lease_and_enforces_its_own_limit(tmp_path):
    stages = ("input_to_visible_ms",)
    path = tmp_path / "wide.jsonl"
    with SampleStore(32, capacity=3) as store:
        for i, row in enumerate(store):
            row.update(sent=i, visible=i + .02, durable=i + .01, input_to_visible_ms=20, batch=16)
        store.archive(path, stages, batch_limit=16)
    assert streaming_summary([read_samples(path)], stages, batch_limit=16)["batch_sizes"] == {16: 32}
    with pytest.raises(ValueError, match="batch size"):
        streaming_summary([read_samples(path)], stages)
    worker = dict(batch_limit=16, batches=2)
    phase = dict(model_worker=worker)
    assert len(list(_source_groups(read_samples(path), phase, 1, 16))) == 32
    for cut in (15, 16, 17):
        with pytest.raises(ValueError, match="request"):
            list(_source_groups(read_samples(path, stop=cut), phase, 1, 16))
    worker["batches"] = 1
    assert len(list(_source_groups(read_samples(path, stop=16), phase, 1, 16))) == 16


def test_only_same_input_and_matching_worker_proofs_can_compare_limits(tmp_path):
    def build(name, limit, wait):
        report, path = business(tmp_path / name, vector=True)
        report["config"].update(CONFIG, fetch="drain", source_batch=8)
        report["config"].update(limit=limit, max_wait_ms=wait)
        for lane in report["lanes"]:
            phase, = lane["phases"]
            phase.update(source_groups=484, source_peak=1, source_pipeline=True, split_fetch=True)
            phase["model_worker"]["batch_limit"] = limit
            archive = lane["sample_archive"]
            raw_path = path.parent / archive["file"]
            data = bytearray()
            for row in read_samples(raw_path):
                row.update(source_take_ms=0., source_verify_ms=0., source_fetch_ms=0., source_put_ms=0.)
                data.extend(json.dumps(row).encode() + b"\n")
            raw_path.write_bytes(data)
            archive["sha256"] = sha256(data).hexdigest()
        path.write_text(json.dumps(report), encoding="utf-8")
        return report, path

    _, control = build("base", 8, 0)
    report, candidate = build("wide", 16, 0)
    _, timed = build("deadline", 16, 1)
    result = summarize([control, candidate, timed])
    assert result["limit_compared_groups"] == result["max_wait_ms_compared_groups"] == 2
    assert not result["conflicts"]
    del report["lanes"][0]["phases"][0]["model_worker"]["batch_limit"]
    assert step(report, candidate)["status"] == "incomplete"
