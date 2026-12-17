import json
from datetime import date, timedelta
from hashlib import sha256

import pytest

from server.benchmarks.compare_compute_ahead import compare, summarize


def write_run(path, ahead, restore, failure=None):
    path.mkdir()
    starts = ["2018-04-12", "2020-04-12"]
    lanes = [dict(first=start, run=start, days=16, late=1, input_target=19) for start in starts]
    jobs = [dict(phase=phase, savepoint=True, wait_ms=1, ready_ms=1, first_to_stop_ms=80, tail_batch_ms=2,
                 offsets={s: [19, 19] for s in starts})
            for phase in (["prefix", "suffix"] if restore else ["continuous"])]
    if failure == "offset":
        jobs[-1]["offsets"][starts[0]][1] = 18
    report = dict(complete=True, chain_windows=True, visibility="coordinated", compute_ahead=ahead,
                  restore=restore, lanes=lanes, jobs=jobs)
    (path / "report.json").write_text(json.dumps(report))
    events = []
    for start in starts:
        for i in range(16):
            day = str(date.fromisoformat(start) + timedelta(days=i))
            value = 0.5 if failure != "mismatch" or day != "2018-04-17" else 0.5000000000000001
            events.append(dict(run=start, day=day, result=value, digest=sha256(json.dumps(value).encode()).hexdigest(),
                               check=dict(status="matched", source="flink"), candidate="confirmed" if ahead else "off",
                               input_to_committed_ms=20, input_to_calculated_ms=10 if ahead else 21,
                               input_to_accepted_ms=21, read_to_accepted_ms=1))
    if failure == "day":
        events.pop()
    elif failure == "early":
        events[0]["input_to_accepted_ms"] = 12
    elif failure == "digest":
        events[0]["result"] = 1
    (path / "events.jsonl").write_text("\n".join(map(json.dumps, events)))
    return path


@pytest.mark.parametrize("failure", [None, "mismatch"])
def test_exact_comparison_keeps_metrics_even_with_one_bit_difference(tmp_path, failure):
    result = compare(write_run(tmp_path / "control", False, False), write_run(tmp_path / "candidate", True, False),
                     write_run(tmp_path / "restore", True, True, failure))
    assert result["complete"] is (failure is None)
    assert result["mismatched_days"] == (["2018-04-17"] if failure else [])
    assert result["ahead"]["calculated_before_read"] == 32
    assert result["restored"]["suffix_accepted_ms"]["p95"] == 21


@pytest.mark.parametrize("failure", ["offset", "early", "digest", "day"])
def test_reject_incomplete_evidence(tmp_path, failure):
    with pytest.raises(ValueError):
        summarize(write_run(tmp_path / "run", True, False, failure), True, False)
