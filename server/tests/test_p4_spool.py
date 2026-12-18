from __future__ import annotations

import asyncio
from contextlib import ExitStack
from hashlib import sha256
from types import SimpleNamespace

import pytest

from benchmarks import p4_spool
from benchmarks.p4_kafka_batch import send_batch
from benchmarks.p4_partitioned import Partitioned, workload
from benchmarks.p4_spool import Spool


def test_binary_audit_and_positions_survive_interleaved_reads_and_writes():
    with Spool([0, 1]) as spool:
        entries = [(None, b"seed"), (b"", b""), (b"t\x00k", b"a\n\xff\x00")]
        for offset, item in enumerate(entries):
            spool.audit[0].append(item)
            assert spool.audit[0][0] == entries[0]
            assert spool.audit[0][offset] == item
        assert list(spool.audit[0]) == entries and not spool.audit[1]
        with pytest.raises(IndexError):
            spool.audit[0][3]
        with pytest.raises(TypeError):
            spool.audit[0].append(("key", b"raw"))

        positions = spool.positions
        positions[1] = (0, 1)
        positions[2] = (0, 2)
        assert positions[1] == (0, 1)
        positions[3] = (1, 2**50)
        assert positions[3] == (1, 2**50) and positions[2] == (0, 2)
        for seq in [0, -1, True, 4]:
            with pytest.raises(KeyError):
                positions[seq]
        for seq, pair in [(1, (0, 2)), (5, (0, 5)), (4, (2, 1)), (4, (0, -1))]:
            with pytest.raises(ValueError):
                positions[seq] = pair
        assert len(positions) == 3


def test_real_client_batch_audit_and_restore_duplicate_use_distinct_physical_offsets():
    async def exercise():
        seed = dict(run_id="a" * 32, day="2020-04-16", partitions=[0, 1, 2], kind="seed")
        base = [dict(run_id=seed["run_id"], day=seed["day"], kind="quote", code="A", value=20)]
        quotes = list(workload(base, 5))
        lane = Partitioned(seed, 5)
        log = {p: [] for p in lane.parts}

        async def produce(topic, raw, *, key, partition):
            row = SimpleNamespace(topic=topic, offset=len(log[partition]), partition=partition, key=key, value=raw)
            log[partition].append(row)
            return row

        async def submit(*args, **kwargs):
            receipt = asyncio.get_running_loop().create_future()
            receipt.set_result(await produce(*args, **kwargs))
            return receipt

        async def read(part):
            return log[part.partition][lane.read[part.partition]]

        lane.producer = SimpleNamespace(send_and_wait=produce, send=submit)
        lane.consumer = SimpleNamespace(getone=read)
        with Spool(lane.parts) as spool:
            lane.positions, lane.audit = spool.positions, spool.audit
            await lane.initialize(seed)
            await send_batch(lane, quotes[:2])
            await lane.verify_source()
            p, offset = lane.positions[1]
            await lane.send(quotes[0], p)
            await send_batch(lane, quotes[2:])
            await lane.seal({}, None)
            await lane.verify_source()
            assert offset == 1 and lane.positions[3] == (p, 4)
            assert lane.counts[p] == len(lane.positions) == 5
            assert lane.read == lane.targets
            assert sorted(lane.read.values()) == [2, 2, 8]

    asyncio.run(exercise())


@pytest.mark.parametrize("left,right", [
    ([b"x"], []),
    ([], [b"extra"]),
    ([b"a", b"bc"], [b"ab", b"c"]),
    ([b"one", b"two"], [b"two", b"one"]),
    ([b"prefix", b"\xff"], [b"prefix", b"\xfe"]),
])
def test_outputs_require_identical_counts_order_boundaries_and_bytes(left, right):
    with Spool([0]) as spool:
        for raw in left:
            spool.preview.append(raw)
        for raw in right:
            spool.committed.append(raw)
        with pytest.raises(ValueError, match="differs"):
            spool.verify_outputs()


def test_thread_handoff_iteration_and_append_after_verification():
    async def exercise():
        with ExitStack() as stack:
            spool = stack.enter_context(Spool(range(7)))
            with pytest.raises(IndexError):
                spool.preview[-1]
            for n in range(2):
                for raw in (b"", b"\n", bytes([n]) * 131072, b"last"):
                    spool.preview.append(raw)
                    spool.committed.append(raw)
                    spool.visible.append(sha256(raw).digest())
                await asyncio.to_thread(spool.verify_outputs)
                assert len(spool.visible) == len(spool.preview) == 4 * (n + 1)
                assert spool.preview[-1] == b"last"
                assert all(sha256(item).digest() == digest
                           for item, digest in zip(spool.preview, spool.visible, strict=True))
                it = iter(spool.preview)
                assert next(it) == b""
                assert spool.preview[-1] == b"last"
                assert next(it) == b"\n"
            with pytest.raises(RuntimeError):
                stack.enter_context(spool)
        with pytest.raises(ValueError):
            spool.visible.append(b"closed")

    asyncio.run(exercise())


@pytest.mark.parametrize("failed_open", [True, False])
def test_all_temporary_files_closed_on_setup_or_body_error(monkeypatch, failed_open):
    opened = []
    original = p4_spool.TemporaryFile

    def create():
        if len(opened) == 3 and failed_open:
            raise OSError("file limit")
        opened.append(original())
        return opened[-1]

    monkeypatch.setattr(p4_spool, "TemporaryFile", create)
    with pytest.raises(OSError):
        with Spool([1, 2, 3]):
            raise OSError("aborted")
    assert opened and all(file.closed for file in opened)
