from hashlib import sha256
import json
import random
import tracemalloc

import pytest

from benchmarks.p4_realtime import STAGES, summary
from benchmarks.p4_samples import SampleStore, _sample_rows, read_samples, streaming_summary


def sample(i, origin=0):
    sent = origin + i * .125
    delay = (i % 9 + 1) * 20
    values = {k: ((i + 7) * (j + 1) % 313) / 7.89 for j, k in enumerate(STAGES)}
    values.update(seq=i + 1, sent=sent, durable=sent + .01, visible=sent + delay / 1000,
                  input_to_visible_ms=delay, batch=1 + i % 8, strategy="burst", partition=i % 7, offset=i // 7)
    return values


def test_mutable_rows_survive_late_transaction_and_eviction(tmp_path):
    originals = [sample(i) for i in range(101)]
    with SampleStore(len(originals), capacity=2) as store:
        first = store[0]
        assert first.get("visible") is None and first["seq"] == 1
        order = list(range(len(store)))
        random.Random(17).shuffle(order)
        for i in order:
            store[i].update({k: v for k, v in originals[i].items() if k not in ("transaction_ms", "websocket_ms")})
        for i in reversed(order):
            store[i]["transaction_ms"] = originals[i]["transaction_ms"]
        for row, expected in zip(store[:], originals, strict=True):
            row["websocket_ms"] = expected["websocket_ms"]
        assert first["transaction_ms"] == originals[0]["transaction_ms"]
        first["source_ms"] = originals[0]["source_ms"] = 1.125
        assert "durable" in first and len(first) == len(originals[0])
        assert dict(store[-1]) == originals[-1]
        assert dict(store[8:0:-1][1]) == originals[7]
        assert list(store.rows(1, 3)) == originals[1:3]
        assert list(store.rows()) == originals
        filename = tmp_path / "samples.jsonl"
        info = store.archive(filename, STAGES)
        assert info == dict(file=filename.name, sha256=sha256(filename.read_bytes()).hexdigest(),
                            rows=len(originals), sent=len(originals), visible=len(originals))
        with pytest.raises(FileExistsError):
            store.archive(filename, STAGES)
    assert list(read_samples(filename)) == originals
    assert list(read_samples(filename, 1, 4)) == originals[1:4]
    assert list(read_samples(filename, 100)) == originals[100:]
    assert streaming_summary([read_samples(filename)], STAGES) == summary([originals])


def test_incomplete_archives_preserve_gaps_and_unfinished_samples(tmp_path):
    with SampleStore(4, capacity=1) as store:
        store[0].update(sample(0))
        store[1]["sent"] = 5.
        store[3].update(sample(3))
        failed = tmp_path / "failed.jsonl"
        with pytest.raises(ValueError, match="sample 2"):
            store.archive(failed, STAGES)
        partial = tmp_path / "partial.jsonl"
        info = store.archive(partial, STAGES, complete=False)
        assert info["sent"] == 3 and info["visible"] == 2 and info["rows"] == 4
        assert list(read_samples(failed)) == list(read_samples(partial)) == [
            sample(0), dict(seq=2, sent=5.), dict(seq=3), sample(3)]
        with pytest.raises(ValueError, match="sample 2"):
            streaming_summary([store], STAGES)


@pytest.mark.parametrize("count", [1, 2, 4, 20, 51, 477, 520, 777])
def test_exact_percentiles_match_numpy_including_interpolation_and_overlap(count):
    left, right = [sample(i) for i in range(count)], [sample(i, .125) for i in range(count + 1)]
    right[-1]["transaction_ms"] = 9.000000000000153e6
    left[-1]["ack_ms"] = 1.0000000000000004e-9
    with SampleStore(count, capacity=3) as store:
        for sample_row, original in zip(store, left, strict=True):
            sample_row.update(original)
        assert streaming_summary([store], STAGES) == summary([left])
        assert streaming_summary([store, iter(right)], STAGES) == summary([left, right])
        assert streaming_summary([store, iter(right)], STAGES, True) == summary([left, right], True)


@pytest.mark.parametrize("bad", [{"sent": 4}, {"seq": 2}, {"durable": float("inf")}, {"batch": 9},
                                 {"feature_compute_ms": float("nan")}, {"transaction_ms": None}])
def test_missing_malformed_or_unordered_measurement_is_rejected(bad):
    with pytest.raises(ValueError):
        streaming_summary([[dict(sample(0), **bad)]], STAGES)


def test_empty_groups_and_missing_transaction_cannot_pass(tmp_path):
    for groups in ([], [iter(())], [[sample(0)], []]):
        with pytest.raises(ValueError, match="no full samples"):
            streaming_summary(groups, STAGES)
    with SampleStore(2, capacity=1) as store:
        store[1].update(sample(1))
        store[0].update(sample(0))
        del store[1]["transaction_ms"]
        with pytest.raises(ValueError, match="transaction_ms"):
            store.archive(tmp_path / "no-transaction.jsonl", STAGES)
        with pytest.raises(ValueError, match="transaction_ms"):
            streaming_summary([store], STAGES)


def test_sequence_guards_and_archive_reordering(tmp_path):
    for count, capacity in ((1, 0), (True, 10), (0, 8)):
        with pytest.raises(ValueError):
            SampleStore(count, capacity=capacity)
    with SampleStore(2) as store:
        with pytest.raises(IndexError):
            store[2]
        with pytest.raises(ValueError):
            store[0]["seq"] = 2
        with pytest.raises(ValueError):
            del store[1]["seq"]
    path = tmp_path / "sequence.jsonl"
    path.write_text(json.dumps(sample(1)) + "\n")
    with pytest.raises(ValueError, match="sequence"):
        list(read_samples(path))


def test_skipping_a_segment_still_bounds_corrupt_line_reads():
    class MissingNewline:
        def readline(self, size):
            assert size == 65537
            return b"x" * size

    with pytest.raises(ValueError, match="oversized"):
        list(_sample_rows(MissingNewline(), 100, 101))


def test_large_slice_and_aggregation_do_not_materialize_the_workload():
    # Tracemalloc covers Python allocations; the temporary SQLite page caches
    # and file-backed sorters are separately configured in _scratch().
    previous = tracemalloc.is_tracing()
    if not previous:
        tracemalloc.start()
    try:
        with SampleStore(8192, capacity=8) as store:
            before = tracemalloc.get_traced_memory()[0]
            tracemalloc.reset_peak()
            for i, row in enumerate(store[:]):
                row.update(sent=i, durable=i + .001, visible=i + .01, batch=1, input_to_visible_ms=10.)
            for i, row in enumerate(store[::-1]):
                row["transaction_ms"] = i
            stats = streaming_summary([store], ("input_to_visible_ms", "transaction_ms"))
            peak = tracemalloc.get_traced_memory()[1] - before
            assert stats["samples"] == len(store)
            assert stats["stages"]["transaction_ms"]["p95"] == .95 * (len(store) - 1)
            assert peak < 2 * 1024 * 1024
    finally:
        if not previous:
            tracemalloc.stop()
