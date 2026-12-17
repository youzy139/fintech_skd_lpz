"""Golden vectors for the proposed input protocol, independent of Kafka and Flink."""
from __future__ import annotations

from copy import deepcopy
from dataclasses import replace
from datetime import date

import pytest

from benchmarks.realtime_contract import BatchAssembly, BatchKey, Quote, Seal
from market_core.domain.replay import AssetObservation, ReplayDayInput


KEY = BatchKey("s", "r", "c", 4, date(2020, 4, 20))
A = Quote("A", 2, 102.5, 100)
D = Quote("D", 1, -13.1)
EMPTY = Seal(2, 0, "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", None)
SEAL_D = Seal(0, 1, "c126c27aae69ae3f822cddc662c0266205dba9609cc7bdaf9f8b8244da32d98d", 10)
SEAL_A = Seal(1, 3, "59fe29fc56d4b9100c4345398dba9910f1d925b9177d81b912f38d8ffb445dad", 8)
PARTITION_A = [
    (1, 1, A),
    (1, 3, Quote("A", 1, 101.0, 80)),
    (1, 5, Quote("A", 3, 107.0, 105)),
    (1, 8, A),
    (1, 9, SEAL_A),
]


def _batch():
    return BatchAssembly(KEY, ("D", "A", "B"), 3, max_records=3)


def _feed(batch, events):
    for p, offset, event in events:
        batch.append(KEY, p, offset, event, as_of_us=105)


def test_only_all_partitions_can_complete_even_with_holes_retries_and_empty_partition():
    batch = _batch()
    _feed(batch, PARTITION_A[:1])
    first = batch.snapshot()
    _feed(batch, PARTITION_A[1:2])
    assert batch.snapshot() == first
    _feed(batch, [(0, 10, D), (0, 12, SEAL_D), *PARTITION_A[2:]])
    assert first.observations == (AssetObservation("A", KEY.day, 102.5),)
    assert batch.assembled() is None
    _feed(batch, [(2, 44, EMPTY)])
    expected = ReplayDayInput(KEY.day, (AssetObservation("D", KEY.day, -13.1), AssetObservation("A", KEY.day, 107.0)))
    assert batch.assembled() == expected
    _feed(batch, [(2, 46, EMPTY)])
    assert batch.assembled() == expected

    # Rebuild from the original per-partition logs, with different interleaving.
    restored = _batch()
    _feed(restored, [(2, 44, EMPTY), (2, 46, EMPTY), *PARTITION_A, (0, 10, D), (0, 12, SEAL_D)])
    assert restored.assembled() == expected


def test_multibyte_codes_signed_zero_and_interleaved_revisions_after_a_snapshot():
    batch = BatchAssembly(KEY, ("A", "资产甲"), 3, max_records=3)
    _feed(batch, [(1, 0, Quote("资产甲", 1, -0.0)), (1, 2, A)])
    restored = deepcopy(batch)
    seal = Seal(1, 3, "11b598ab18bf17bdd2b3b782dc7726aaeba7222726b6541f05d2160de8f56faa", 6)
    _feed(restored, [
        (1, 4, Quote("资产甲", 1, -0.0)), (1, 6, Quote("资产甲", 2, 8.0)),
        (1, 7, seal), (0, 10, replace(EMPTY, partition=0)), (2, 0, EMPTY),
    ])
    assert batch.assembled() is None
    assert restored.assembled().observations == (
        AssetObservation("A", KEY.day, 102.5), AssetObservation("资产甲", KEY.day, 8.0),
    )


def test_seal_cannot_move_the_observation_cutoff_back_before_an_admitted_quote():
    batch = _batch()
    _feed(batch, [(1, 1, A)])
    with pytest.raises(ValueError, match="cutoff"):
        batch.append(KEY, 2, 2, EMPTY, as_of_us=99)
    with pytest.raises(ValueError, match="invalidated"):
        batch.snapshot()


@pytest.mark.parametrize("change", [
    {"session": "other"}, {"run": "other"}, {"contract": "other"},
    {"sequence": 5}, {"day": date(2020, 4, 21)},
])
def test_routing_rejects_cross_batch_input_before_mutation(change):
    batch = _batch()
    with pytest.raises(ValueError, match="wrong batch"):
        batch.append(replace(KEY, **change), 1, 123, A, as_of_us=105)
    _feed(batch, PARTITION_A[:1])
    assert batch.snapshot().observations == (AssetObservation("A", KEY.day, 102.5),)


@pytest.mark.parametrize(("events", "reason"), [
    ([(1, 1, A), (1, 2, replace(A, value=99.0))], "conflicting"),
    ([(1, 1, A), (1, 2, replace(A, source_us=99))], "conflicting"),
    ([(1, 1, A), (1, 1, A)], "offset"),
    ([(0, 0, A)], "misrouted"),
    ([(1, 0, replace(A, source_us=106))], "future"),
    ([(1, 0, replace(A, value=float("nan")))], "finite"),
    ([(1, 0, replace(A, revision=True))], "revision"),
    ([(1, 0, replace(A, code="other"))], "unknown"),
    ([(1, 0, SEAL_A)], "seal"),
    ([(0, 10, D), (0, 12, replace(SEAL_D, digest="0" * 64))], "seal"),
    ([(0, 10, D), (0, 12, replace(SEAL_D, last_offset=11))], "seal"),
    ([(0, 10, D), (0, 12, replace(SEAL_D, count=2))], "seal"),
    ([(2, 44, EMPTY), (2, 45, replace(EMPTY, partition=1))], "seal"),
    ([(0, 10, D), (0, 12, SEAL_D), (0, 13, D)], "after"),
    ([*PARTITION_A[:3], (1, 6, replace(A, revision=4))], "limit"),
])
def test_invalid_input_prevents_further_previews_or_completion(events, reason):
    batch = _batch()
    with pytest.raises(ValueError, match=reason):
        _feed(batch, events)
    for read in (batch.snapshot, batch.assembled):
        with pytest.raises(ValueError, match="invalidated"):
            read()
