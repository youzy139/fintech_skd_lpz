import asyncio
from types import SimpleNamespace

import pytest

from benchmarks import p4_first_checkpoint as startup


def metadata():
    return [dict(topic="in", error_code=0, partitions=[
        dict(partition=0, error_code=0, leader=1, replicas=[1], isr=[1]),
        dict(partition=1, error_code=0, leader=1, replicas=[1], isr=[1]),
    ])]


def test_source_readiness_requires_exact_position_per_partition(tmp_path):
    expected = {0: 0, 1: 3}
    (tmp_path / "reader-0").write_text("100\n0 0\n")
    assert startup.reader_readiness(tmp_path, 2, expected) is None
    (tmp_path / "reader-1").write_text("101\n1 3\n")
    assert startup.reader_readiness(tmp_path, 2, expected) == [
        dict(subtask=0, ready_ms=100, offsets={0: 0}),
        dict(subtask=1, ready_ms=101, offsets={1: 3}),
    ]
    (tmp_path / "reader-1").write_text("101\n0 0\n")
    with pytest.raises(ValueError, match="duplicate"):
        startup.reader_readiness(tmp_path, 2, expected)
    (tmp_path / "reader-1").write_text("101\n1 2\n")
    with pytest.raises(ValueError, match="offset"):
        startup.reader_readiness(tmp_path, 2, expected)


@pytest.mark.parametrize("override", [
    {"leader": -1}, {"isr": []}, {"replicas": [1, 2]}, {"offline_replicas": [1]}, {"error_code": 5},
])
def test_kafka_readiness_validates_every_partition(override):
    topics = metadata()
    assert startup.healthy_topics(topics, {"in": 2})
    topics[0]["partitions"][1].update(override)
    assert not startup.healthy_topics(topics, {"in": 2})


def test_vertex_status_alone_is_insufficient():
    details = dict(state="RUNNING", timestamps={"RUNNING": 10}, vertices=[
        dict(id="sink", status="RUNNING", parallelism=2, tasks={"RUNNING": 1}),
    ])
    assert asyncio.run(startup._vertices(None, details)) is None
    details["timestamps"]["RESTARTING"] = 11
    with pytest.raises(RuntimeError, match="changed state"):
        asyncio.run(startup._vertices(None, details))


@pytest.mark.parametrize("fail", [False, True])
def test_gate_releases_after_cohort_and_rejects_early_checkpoint(monkeypatch, tmp_path, fail):
    monkeypatch.setattr(startup, "GATE", tmp_path)
    (tmp_path / "released").mkdir()
    stage = {}
    token = startup.prepare(stage, "ready")
    (tmp_path / token / "reader-0").write_text("100\n0 0\n")
    (tmp_path / token / "reader-1").write_text("101\n1 0\n")
    ticket = tmp_path / "released" / "test-job"
    proof = stage["first_checkpoint_deployment"]
    vertices = [dict(name="Sink: test", subtasks=[dict(timestamps={"RUNNING": 98})])]
    job = dict(state="RUNNING", timestamps={"RUNNING": 70}, vertices=[dict(name="Sink: test", status="RUNNING")])

    async def request(client, suffix=""):
        if suffix == "":
            return job
        if suffix == "/checkpoints/config":
            return {"interval": 5000, "tolerable_failed_checkpoints": 0}
        assert suffix == "/checkpoints"
        if not ticket.exists() and not fail:
            return dict(counts={"failed": 0}, history=[])
        return dict(counts={"failed": 0}, history=[dict(
            id=1, is_savepoint=False, status="COMPLETED", num_acknowledged_subtasks=1,
            trigger_timestamp=proof.get("release_ms", 0) + 1,
        )])

    async def describe(topics):
        result = metadata()
        for name in ("preview", "out"):
            result.append(dict(topic=name, error_code=0, partitions=result[0]["partitions"][:1]))
        assert set(topics) == {"in", "preview", "out"}
        return result

    async def tasks(client, details):
        return vertices

    async def rendezvous():
        assert proof["all_evidence_ms"] > 101
        assert not ticket.exists()

    monkeypatch.setattr(startup, "_rest", request)
    monkeypatch.setattr(startup, "_vertices", tasks)
    client = SimpleNamespace(job="test-job", parts=[0, 1], topics={k: k for k in ("in", "preview", "out")},
                             admin=SimpleNamespace(describe_topics=describe))
    run = startup.observe(client, stage, {0: 0, 1: 0}, SimpleNamespace(wait=rendezvous))
    if fail:
        with pytest.raises(RuntimeError, match="before deployment"):
            asyncio.run(run)
        assert not ticket.exists()
    else:
        asyncio.run(run)
        assert ticket.read_text() == token
        assert proof["first"]["status"] == "COMPLETED"
