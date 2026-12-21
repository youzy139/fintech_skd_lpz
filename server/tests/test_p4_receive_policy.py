import pytest

from benchmarks.p4_realtime import options
from benchmarks.p4_receive_buffer import DeliveryClock


COMMON = ("--fetch drain --buffer-ms 5 --journal worker --model pipe --storage stream --kafka-batch 8 "
          "--audit process --isolation process --merge-rows 16 --merge-ms 0 --incremental-audit "
          "--audit-stride 1 --vector --business-commit --audit-cache --source-batch 8 --split-delivery "
          "--source-pipeline --audit-delta --limit 16 --max-wait-ms 0 --direct-delivery --source-commit wake").split()
LIVE = COMMON + "--stagger --runs 8 --interval-ms 16 --burst 8 --prime".split()


def test_only_one_gateway_change(monkeypatch):
    monkeypatch.setenv("MARKETLENS_P4_AUDIT_MATH", "prefix")
    monkeypatch.delenv("MARKETLENS_P4_RECEIVE_BUFFER", raising=False)
    assert not hasattr(options(LIVE), "receive_buffer")
    for mode in ("0", "1"):
        monkeypatch.setenv("MARKETLENS_P4_RECEIVE_BUFFER", mode)
        assert options(LIVE).receive_buffer is (mode == "1")
        assert options(COMMON + ["--restore"]).receive_buffer is (mode == "1")
        for change in ("--ack-overlap", "--kafka-inflight 2", "--merge-rows 32", "--limit 32",
                       "--deploy-pairs", "--warmup", "--seal-pipeline", "--runs 4", "--source-clock"):
            with pytest.raises(SystemExit):
                options(LIVE + change.split())
        with monkeypatch.context() as env:
            env.setenv("MARKETLENS_P4_STREAM_PROOF", "wal")
            with pytest.raises(SystemExit):
                options(LIVE)
    monkeypatch.setenv("MARKETLENS_P4_RECEIVE_BUFFER", "2")
    with pytest.raises(SystemExit):
        options(LIVE)


def test_delivery_timing_rejects_overwritten_credits():
    samples = [{} for _ in range(129)]
    timer = DeliveryClock(samples)
    timer.publish(1, 128)
    timer.sending(128)
    assert samples[127]["ws_begin_at"] >= samples[127]["published_at"]
    timer.publish(129, 129)
    with pytest.raises(ValueError):
        timer.sending(1)
    timer.sending(129)
    assert samples[128]["published_at"] >= samples[127]["ws_begin_at"]
