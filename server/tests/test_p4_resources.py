import json
from types import SimpleNamespace

import pytest

from benchmarks import p4_resources as resources


PROJECT = "ml-rt4-sample"
ID = "deadbeef0001"


@pytest.mark.parametrize("raw,expected", [
    ("512MiB / 1.2GiB", 512), ("1.5GiB", 1536), ("1024KiB", 1),
    ("0B", 0), ("1048576 B", 1), ("1MB", 1e6 / 2**20), ("1000kB", 1e6 / 2**20),
])
def test_docker_units(raw, expected):
    assert resources.mib(raw) == pytest.approx(expected)


def test_project_filter_and_one_offs(monkeypatch):
    commands = []

    def docker(command, **options):
        commands.append(command)
        assert options["timeout"] > 0
        record = dict(ID=ID, Name=PROJECT + "-driver-run-abc", CPUPerc="123.11%", MemUsage="100MiB / 8GiB")
        return SimpleNamespace(returncode=0, stdout=ID if command[1] == "ps" else json.dumps(record))

    monkeypatch.setattr(resources.subprocess, "run", docker)
    for project in ("ml-live076-d16", "ml-rt4-", "ml-rt4-x --all", "ml-rt4-x\n"):
        with pytest.raises(ValueError):
            resources.sample(project)
    assert not commands
    result = resources.sample(PROJECT)
    assert len(commands) == 2
    assert "label=com.docker.compose.project=" + PROJECT in commands[0]
    assert commands[1][-1] == ID and "--no-stream" in commands[1]
    assert not result["errors"]
    assert result["containers"] == [dict(id=ID, name=PROJECT + "-driver-run-abc",
                                        cpu_percent=123.11, memory_mib=100)]


def test_failed_discovery_never_invokes_unfiltered_stats(monkeypatch):
    def docker(command, **kwargs):
        assert command[1] == "ps"
        return SimpleNamespace(returncode=1, stdout="", stderr="engine unavailable")

    monkeypatch.setattr(resources.subprocess, "run", docker)
    assert resources.sample(PROJECT)["errors"][0]["stderr"] == "engine unavailable"


def test_summary_is_offline_and_exclusive_creation(tmp_path, monkeypatch):
    def unexpected(*args, **kwargs):
        pytest.fail("Docker must not be called")

    monkeypatch.setattr(resources.subprocess, "run", unexpected)
    monkeypatch.setattr(resources, "DATA", tmp_path)
    path = tmp_path / "stats.jsonl"
    with path.open("x", encoding="utf-8") as stream:
        for i in range(4):
            item = dict(id=ID, name="driver", cpu_percent=i, memory_mib=i*10)
            row = dict(utc=f"2026-12-18T00:00:0{i}Z", project=PROJECT, containers=[item], errors=i == 2)
            print(json.dumps(row), file=stream)
    with pytest.raises(FileExistsError):
        resources.capture(PROJECT, path, 1)
    with pytest.raises(ValueError):
        resources.capture(PROJECT, tmp_path.parent / "outside.jsonl", 1)
    with pytest.raises(ValueError):
        resources.utc("2026-12-18T09:00:00")
    report = resources.summarize(path, resources.utc("2026-12-18T00:00:01Z"),
                                 resources.utc("2026-12-18T00:00:02+00:00"))
    assert report["samples"] == 2 and report["failed_samples"] == 1
    assert report["containers"][ID]["max_cpu_percent"] == 2
    assert report["containers"][ID]["mean_memory_mib"] == 15
