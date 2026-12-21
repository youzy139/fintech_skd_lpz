import asyncio
from types import SimpleNamespace

import pytest

from benchmarks import p4_gateway
from benchmarks.p4_first_checkpoint import reader_readiness
from benchmarks.p4_realtime import options
from test_p4_seal_checkpoint import LIVE


def test_both_topics_must_be_covered_at_initial_offsets(tmp_path):
    expected = {"business:0": 0, "diagnostic:0": 0}
    (tmp_path / "reader-0").write_text("100\nbusiness 0 0\n")
    (tmp_path / "reader-1").write_text("101\ndiag 0 0\n")
    with pytest.raises(ValueError, match="Unexpected"):
        reader_readiness(tmp_path, 2, expected)
    (tmp_path / "reader-1").write_text("101\n0 0\n")
    with pytest.raises(ValueError, match="Unexpected"):
        reader_readiness(tmp_path, 2, expected)
    (tmp_path / "reader-1").write_text("101\ndiagnostic 0 0\n")
    assert [row["offsets"] for row in reader_readiness(tmp_path, 2, expected)] == [
        {"business:0": 0}, {"diagnostic:0": 0}]


def test_probe_is_off_and_requires_the_existing_control_configuration(monkeypatch):
    monkeypatch.setenv("MARKETLENS_P4_STREAM_PROOF", "once")
    monkeypatch.setenv("MARKETLENS_P4_SEAL_CHECKPOINT", "1")
    monkeypatch.setenv("MARKETLENS_P4_AUDIT_MATH", "prefix")
    assert options(LIVE).diagnostic_probe is None
    ready = LIVE + "--checkpoint-startup ready --first-credit immediate".split()
    for mode in ("control", "probe"):
        assert options(ready + ["--diagnostic-probe", mode]).diagnostic_probe == mode
    with pytest.raises(SystemExit):
        options(ready + "--first-credit idle --diagnostic-probe probe".split())


def test_diagnostic_model_waits_for_all_source_rows():
    async def check():
        submissions = []

        async def infer(inputs):
            submissions.append(inputs)
            begin = p4_gateway.clock()
            return [object() for _ in inputs], begin, p4_gateway.clock()

        stream = SimpleNamespace(
            start=0, end=16, diagnostic=True, pending=asyncio.Queue(32), predictions=asyncio.Queue(4),
            config=SimpleNamespace(model="pipe"), model=SimpleNamespace(infer=infer), samples=[{} for _ in range(16)])
        work = asyncio.create_task(p4_gateway.Stream.infer(stream))
        for seq in range(1, 16):
            stream.pending.put_nowait(((dict(seq=seq), "proof"), p4_gateway.clock()))
        await asyncio.sleep(0)
        assert not submissions and not work.done()
        stream.pending.put_nowait(((dict(seq=16), "proof"), p4_gateway.clock()))
        await work
        assert len(submissions) == 1
        assert [quote["seq"] for quote, _, _ in submissions[0]] == list(range(1, 17))
        assert all(row["batch"] == 16 for row in stream.samples)

    asyncio.run(check())
