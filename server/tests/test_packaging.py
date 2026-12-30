from __future__ import annotations

from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def test_docker_build_context_excludes_runtime_and_competition_data():
    patterns = {line.strip() for line in (ROOT / ".dockerignore").read_text(encoding="utf-8").splitlines()}
    assert {"server/data", "上科大数据合集", "比赛要求"} <= patterns


def test_image_dockerfiles_do_not_copy_dataset_directories():
    for relative in ("server/Dockerfile", "web/Dockerfile", "flink/Dockerfile", "clickhouse/Dockerfile", "minio/Dockerfile"):
        dockerfile = ROOT / relative
        lines = dockerfile.read_text(encoding="utf-8").splitlines()
        copies = [line for line in lines if line.strip().upper().startswith(("COPY ", "ADD "))]
        assert not any("上科大数据合集" in line or "server/data" in line or "比赛要求" in line for line in copies)


def test_compose_mounts_competition_data_read_only():
    compose = (ROOT / "docker-compose.yaml").read_text(encoding="utf-8")
    assert ":/data/competition:ro" in compose
