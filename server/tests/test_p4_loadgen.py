from __future__ import annotations

from hashlib import sha256
from io import BytesIO
import json
from types import SimpleNamespace

import pytest

from benchmarks import p4_loadgen as gen
from benchmarks.p4_partitioned import QuotePlan
from benchmarks.preview_stream import _encode


def panel():
    return [dict(run_id="0" * 32, day="2020-04-16", kind="quote", seq=1, schema_version=1,
                 code="DEMO", revision=1, value=100.0)]


class Clock:
    def __init__(self, delay):
        self.now, self.delay = 0, delay

    def read(self):
        return self.now

    def sleep(self, seconds):
        self.now += round(seconds * gen.SECOND) + self.delay


def generate(cfg, index=0, *, delay=0, output=None, stats=None, aborted=False):
    clock = Clock(delay)
    output = output if output is not None else BytesIO()
    stats = stats if stats is not None else {}
    stats.update(pid=index + 10, index=index, active_cpu_s=.1, exitcode=0, complete=True)
    gen._generate(cfg, index, [QuotePlan(panel(), cfg.quota * cfg.seconds)], 0, output, stats,
                  SimpleNamespace(aborted=aborted), clock=clock.read, pause=clock.sleep)
    return stats, output.getvalue()


@pytest.mark.parametrize("settings", [dict(rate=0), dict(rate=100003), dict(workers=0), dict(rate=True),
                                      dict(seconds=301), dict(seconds=0), dict(max_lag_ms=0)])
def test_invalid_schedule(settings):
    with pytest.raises(ValueError):
        gen.Schedule(**settings)


def test_multiple_streams_remain_within_real_quote_limits():
    cfg = gen.Schedule(seconds=180)
    lengths = cfg.lengths()
    assert max(lengths) <= 999000
    assert sum(lengths) * cfg.workers == 18_720_000
    assert len(lengths) == 3 and max(lengths) - min(lengths) <= 1


def test_all_canonical_bytes_and_segment_boundaries(tmp_path):
    cfg = gen.Schedule(10, 3, 2)
    plan = QuotePlan(panel(), 15)
    stats, trace = generate(cfg, 1)
    assert stats["first_ns"] == 100_000_000 and stats["last_ns"] == 2_900_000_000
    assert stats["actual"] == [5, 5, 5, 0]
    for i, line in enumerate(trace.splitlines()):
        encoded = b"".join(_encode(raw) + b"\n" for raw in plan[5 * i:5 * i + 5])
        assert json.loads(line)["sha256"] == sha256(encoded).hexdigest()
    path = tmp_path / "trace"
    path.write_bytes(trace)
    assert gen._trace(path, cfg, stats) == sha256(trace).hexdigest()
    for raw in (trace[:-1], trace + trace, trace.replace(b'"rows":5', b'"rows":4')):
        path.write_bytes(raw)
        with pytest.raises(ValueError):
            gen._trace(path, cfg, stats)


def test_stall_never_resets_deadline_and_tail_is_excluded_from_window():
    cfg = gen.Schedule(100, 2, 1)
    lane, _ = generate(cfg, delay=20_000_000)
    result = gen._summarize(cfg, [lane])
    assert result["generated"] == 200
    assert result["rate_with_drain"] < 100
    assert result["rate_in_window"] < 100 and result["after_window"] == result["deadline_debt"][-1]
    assert lane["peak_due_unfinished"] == 3
    assert not result["encoder_over_100k"]


def test_overload_preserves_partial_segment_and_does_not_skip_due_events():
    cfg = gen.Schedule(100, 3, 1)
    output, stats = BytesIO(), {}
    with pytest.raises(TimeoutError):
        generate(cfg, delay=100_000_000, output=output, stats=stats)
    assert json.loads(output.getvalue())["rows"] == stats["generated"] == 2
    assert stats["peak_due_unfinished"] == 11 and stats["lag_hist"][-1] == 1
    with pytest.raises(InterruptedError):
        generate(cfg, aborted=True)


@pytest.mark.parametrize("change", [dict(pid=10), dict(index=0), dict(complete=False), dict(exitcode=1),
                                     dict(origin_ns=10), dict(generated=1), dict(max_lag_ns=100_000_000)])
def test_worker_and_histogram_proofs(change):
    cfg = gen.Schedule(80, 2, 2)
    lanes = [generate(cfg, i)[0] for i in range(2)]
    assert gen._summarize(cfg, lanes)["generated_per_second"] == [80, 80]
    lanes[1].update(change)
    with pytest.raises(ValueError):
        gen._summarize(cfg, lanes)


def test_real_spawn_is_offline_and_never_overwrites_archives(tmp_path):
    path = tmp_path / "new"
    cfg = gen.Schedule(200, 1, 2, 1000)
    report = gen.run(cfg, path, panel)
    assert report["complete"] and report["result"]["generated"] == 200
    assert report["p4_closed"] is False and not report["result"]["encoder_over_100k"]
    assert all(lane["exitcode"] == 0 and lane["trace_sha256"] for lane in report["lanes"])
    assert json.loads((path / "report.json").read_bytes()) == report
    with pytest.raises(FileExistsError):
        gen.run(cfg, path, panel)
