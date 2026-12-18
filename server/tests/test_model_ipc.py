from __future__ import annotations

import multiprocessing
import pickle
from zlib import crc32

import pytest

from benchmarks.model_ipc import BatchChannel, MAX_BATCH_BYTES, _HEADER, make_slot


CTX = multiprocessing.get_context("spawn")


def _worker(connection, slot):
    with connection:
        channel = BatchChannel(connection, slot)
        channel.send("ready")
        while (request := channel.recv()) is not None:
            channel.send(request)


@pytest.mark.parametrize("mode", ["pipe", "shm"])
def test_spawn_child_handshake_roundtrip_and_exact_size_limit(mode):
    slot = make_slot(CTX, mode)
    parent, child = CTX.Pipe(duplex=True)
    process = CTX.Process(target=_worker, args=(child, slot))
    with parent:
        with child:
            process.start()
        try:
            channel = BatchChannel(parent, slot)
            assert parent.poll(10) and channel.recv() == "ready"
            payload = bytes(MAX_BATCH_BYTES)
            overhead = len(pickle.dumps(payload, protocol=pickle.HIGHEST_PROTOCOL)) - len(payload)
            with pytest.raises(ValueError, match="exceeds"):
                channel.send(payload[:MAX_BATCH_BYTES - overhead + 1])
            for item in (payload[:-overhead], {"run": "测试", "rows": [(42, -13.1)]}, b"", False):
                assert channel.send(item) == len(pickle.dumps(item, protocol=pickle.HIGHEST_PROTOCOL))
                assert parent.poll(10) and channel.recv() == item
            channel.send(None)
            process.join(10)
            assert process.exitcode == 0
        finally:
            if process.is_alive():
                process.terminate()
                process.join(5)
            process.close()


@pytest.mark.parametrize("mode", ["pipe", "shm"])
def test_out_of_turn_write_and_replayed_notification_are_rejected(mode):
    slot = make_slot(CTX, mode)
    left, right = CTX.Pipe()
    with left, right:
        channel = BatchChannel(left, slot)
        channel.send("first")
        with pytest.raises(RuntimeError, match="turn"):
            channel.send("second")
        original = right.recv_bytes()
        right.send_bytes(original)
        with pytest.raises(ValueError, match="sequence"):
            channel.recv()
        with pytest.raises(RuntimeError):
            channel.send("cannot continue")


@pytest.mark.parametrize("mode", ["pipe", "shm"])
@pytest.mark.parametrize("size", [0, MAX_BATCH_BYTES + 1])
def test_bad_length_rejected_before_decoding(mode, size):
    left, right = CTX.Pipe()
    with left, right:
        channel = BatchChannel(left, make_slot(CTX, mode))
        right.send_bytes(_HEADER.pack(1, size, 0))
        with pytest.raises(ValueError, match="length"):
            channel.recv()


@pytest.mark.parametrize("mode", ["pipe", "shm"])
def test_truncated_or_overwritten_payload_and_short_notice(mode):
    slot = make_slot(CTX, mode)
    left, right = CTX.Pipe()
    with left, right:
        raw = pickle.dumps({"expected": 1})
        right.send_bytes(_HEADER.pack(1, len(raw), crc32(raw)) + (raw[:-1] if slot is None else b""))
        with pytest.raises(ValueError, match="damaged"):
            BatchChannel(left, slot).recv()
        right.send_bytes(b"short")
        with pytest.raises(ValueError, match="truncated"):
            BatchChannel(left, slot).recv()


def test_private_slots_modes_and_capacity():
    first, second = make_slot(CTX, "shm"), make_slot(CTX, "shm")
    first[0] = 8
    assert len(first) == 512 * 1024 and second[0] == 0
    assert make_slot(CTX, "pipe") is None
    with pytest.raises(ValueError):
        make_slot(CTX, "other")
    for wrong in (bytearray(8), bytes(MAX_BATCH_BYTES)):
        with pytest.raises(ValueError, match="writable"):
            BatchChannel(None, wrong)
