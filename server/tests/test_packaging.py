from __future__ import annotations

from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def test_docker_build_context_excludes_runtime_and_competition_data():
    patterns = {line.strip() for line in (ROOT / ".dockerignore").read_text(encoding="utf-8").splitlines()}
    assert {"server/data", "competition-data", "比赛要求"} <= patterns


def test_image_dockerfiles_do_not_copy_dataset_directories():
    for relative in ("server/Dockerfile", "web/Dockerfile", "flink/Dockerfile", "clickhouse/Dockerfile", "minio/Dockerfile"):
        dockerfile = ROOT / relative
        lines = dockerfile.read_text(encoding="utf-8").splitlines()
        copies = [line for line in lines if line.strip().upper().startswith(("COPY ", "ADD "))]
        assert not any("competition-data" in line or "server/data" in line or "比赛要求" in line for line in copies)


def test_compose_mounts_competition_data_read_only():
    compose = (ROOT / "docker-compose.yaml").read_text(encoding="utf-8")
    assert ":/data/competition:ro" in compose


def test_compose_prepares_research_copy_inside_a_separate_volume():
    compose = (ROOT / "docker-compose.yaml").read_text(encoding="utf-8")
    assert "prepare-research:" in compose
    assert "research-sources:/app/server/data/container-sources/research" in compose
    assert "research-sources:/data/competition/全球资金信息摘要/上科大版本摘要:ro" in compose
    assert "RESEARCH_PREPARED_ROOT:-./server/data/container-sources/research" in compose
    assert '"--prepared-source", "/data/research-prepared"' in compose
    assert '"--optional"' not in compose
    assert "prepare-research: {condition: service_completed_successfully}" in compose
    assert "CONTAINER_RESEARCH_ROOT" not in compose


def test_launch_scripts_prepare_research_on_host_before_compose():
    for relative in ("scripts/start.ps1", "scripts/start.sh"):
        script = (ROOT / relative).read_text(encoding="utf-8-sig")
        assert "prepare_research.py" in script
        assert "server/data/container-sources/research" in script or "server\\data\\container-sources\\research" in script
