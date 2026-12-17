import pytest

from benchmarks.delivery_diagnostics import summarize


def _row(day, offered, started, finished):
    return dict(run="one", day=day, offered_at=offered, admitted_at=offered, started_at=started,
                finished_at=finished, queued=1, oldest_ms=0, offer_wait_ms=0,
                queue_wait_ms=(started - offered) * 1000, outbox_read_ms=1, kafka_ack_ms=3,
                mark_ms=2, inbox_ms=3, commit_lock_ms=0.5, mark_lock_ms=0.4, inbox_lock_ms=0.3,
                direct_ms=25, committed_ms=20, storage_ms=4, applied_ms=35)


def test_rate_windows_count_each_batch_boundary_only_once():
    first = _row("a", 10, 11, 12)
    second = _row("b", 11, 12, 13)
    third = _row("c", 12, 13, 14)
    second.update(queued=2, oldest_ms=18)
    third.update(run="two", queued=3, oldest_ms=30, storage_ms=7, direct_ms=30, applied_ms=60)
    result = summarize([third, first, second])
    assert result["n"] == 3
    assert result["counts"]["pending_at_last_offer"] == 2
    assert result["counts"]["admitted_with_backlog"] == 2
    assert result["stages"]["oldest_ms"] == pytest.approx(dict(n=3, p50=18, p95=28.8, p99=29.76, max=30))
    assert result["stages"]["queued"]["max"] == 3
    assert result["stages"]["model_to_direct_ms"]["max"] == 17
    assert result["stages"]["model_to_applied_ms"]["max"] == 47
    assert result["stages"]["commit_to_applied_ms"]["max"] == 40
    rates = result["rates"]
    assert rates["production"] == dict(arrivals=3, completions=1, duration_ms=2000,
                                        arrivals_per_s=1.5, completions_per_s=0.5)
    assert rates["service"]["duration_ms"] == 3000 and rates["service"]["completions_per_s"] == 1
    assert rates["tail"]["completions"] == 2 and rates["tail"]["arrivals"] == 0
    assert rates["batch"]["duration_ms"] == 4000 and rates["batch"]["arrivals_per_s"] == 0.75


def test_synchronous_and_tied_clocks_have_no_fabricated_rate():
    row = _row("a", 1, 1, 1)
    row.update(queued=0, direct_ms=19.9)
    result = summarize([row])
    assert result["counts"]["synchronous"] == 1 and result["counts"]["pending_at_last_offer"] == 0
    assert result["counts"]["direct_before_commit_sample"] == 1
    assert result["stages"]["commit_to_direct_ms"]["p50"] == pytest.approx(-0.1)
    for window in result["rates"].values():
        assert window["arrivals_per_s"] is None and window["completions_per_s"] is None


@pytest.mark.parametrize("bad", [
    {"queued": -1}, {"queued": True}, {"queued": 1.5}, {"admitted_at": 0.9}, {"finished_at": 1.1},
    {"oldest_ms": None}, {"direct_ms": float("inf")}, {"offer_wait_ms": float("nan")},
    {"mark_lock_ms": -1}, {"storage_ms": 21}, {"applied_ms": 1}, {"day": ""},
])
def test_invalid_samples_fail_instead_of_filtering(bad):
    with pytest.raises(ValueError):
        summarize([{**_row("a", 1, 2, 3), **bad}])


def test_incomplete_or_duplicate_inputs_fail():
    row = _row("a", 1, 2, 3)
    del row["inbox_ms"]
    for rows in ([], [row], [_row("a", 1, 2, 3)] * 2):
        with pytest.raises(ValueError):
            summarize(rows)
