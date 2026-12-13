from __future__ import annotations

import argparse
import csv
import json
import os
import re
import tempfile
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from app.core.auth import AuthStore
from app.services.audit_archive import AuditArchiveManager
from app.services.catalog import CatalogStore
from app.services.object_archive import ObjectArchive, file_sha256
from market_core.domain.sources import SourceFile


class LifecycleAcceptanceError(ValueError):
    pass


def _rows(store: AuthStore) -> list[tuple]:
    with store.connect() as db:
        return [tuple(row) for row in db.execute(
            "SELECT id,occurred,actor,action,target,request_id,status FROM auth_audit ORDER BY id"
        ).fetchall()]


def _catalog_snapshot(catalog: CatalogStore, source_id: str) -> dict[str, list[tuple]]:
    tables = (
        "source_records",
        "source_daily_stats",
        "source_fields",
        "source_record_tags",
        "source_tag_stats",
        "source_content_versions",
    )
    return {
        table: catalog.connection.execute(
            f"SELECT * FROM {table} WHERE source_id = ? ORDER BY 1, 2, 3", (source_id,)
        ).fetchall()
        for table in tables
    }


class _FailedUpload:
    def __init__(self, archive: Any):
        self.bucket = archive.bucket

    def put_bytes(self, key: str, payload: bytes, content_type: str = "application/x-ndjson") -> None:
        raise OSError("isolated upload failure")


def _isolated_auth_store(path: Path) -> AuthStore:
    initial_password = os.environ.pop("AUTH_INITIAL_ADMIN_PASSWORD", None)
    try:
        return AuthStore(path)
    finally:
        if initial_password is not None:
            os.environ["AUTH_INITIAL_ADMIN_PASSWORD"] = initial_password


def run_lifecycle_drill(work_dir: Path, archive: Any) -> dict[str, Any]:
    work_dir.mkdir(parents=True, exist_ok=False)
    source_root = work_dir / "sources"
    source_root.mkdir()
    source_path = source_root / "social.csv"
    with source_path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerows([
            ["created_at_twitter", "text"],
            ["2024-01-01", "market one"],
            ["2024-01-02", "market two"],
            ["2024-01-03", "other three"],
        ])
    source = SourceFile.create(source_root, source_path, "social")
    raw_sha256 = file_sha256(source_path)

    catalog = CatalogStore(work_dir / "catalog.sqlite3")
    try:
        catalog.import_file(source)
        before = _catalog_snapshot(catalog, source.id)
        archived_source = archive.archive(source)
        archive.verify(source, archived_source)

        catalog.connection.execute("UPDATE source_daily_stats SET record_count = 999 WHERE source_id = ?", (source.id,))
        catalog.connection.execute("DELETE FROM source_fields WHERE source_id = ?", (source.id,))
        catalog.connection.commit()
        recomputed = catalog.rebuild_statistics()
        after = _catalog_snapshot(catalog, source.id)
    finally:
        catalog.close()

    store = _isolated_auth_store(work_dir / "auth.sqlite3")
    for index in range(250):
        store.record_event("lifecycle-drill", "replay_pause", f"session-{index}", 200)
    with store.connect() as db:
        db.execute("UPDATE auth_audit SET occurred = 1")
    original_audit = _rows(store)
    manager = AuditArchiveManager(store, archive, retention_days=1, online_min_records=100)
    failed_upload_preserved = False
    try:
        AuditArchiveManager(store, _FailedUpload(archive), retention_days=1, online_min_records=100).archive_expired()
    except OSError:
        failed_upload_preserved = len(_rows(store)) == 250 and store.audit_archives() == []
    if not failed_upload_preserved:
        raise LifecycleAcceptanceError("failed upload did not preserve all online audit records")

    archived = manager.archive_expired()
    identifier = archived["archive"]["id"]
    verified = manager.verify(identifier)
    archived_records = manager.records(identifier)["items"]
    online_audit = _rows(store)

    recovered = _isolated_auth_store(work_dir / "recovered.sqlite3")
    restored_rows = sorted([*archived_records, *online_audit], key=lambda row: row["id"] if isinstance(row, dict) else row[0])
    with recovered.connect() as db:
        db.executemany(
            "INSERT INTO auth_audit(id,occurred,actor,action,target,request_id,status) VALUES(?,?,?,?,?,?,?)",
            [tuple(row[name] for name in ("id", "occurred", "actor", "action", "target", "request_id", "status")) if isinstance(row, dict) else row for row in restored_rows],
        )
    recovered_audit = _rows(recovered)

    catalog = CatalogStore(work_dir / "catalog.sqlite3")
    try:
        derived_tables = (
            ("source_record_tags", "source_id"),
            ("source_tag_stats", "source_id"),
            ("source_daily_stats", "source_id"),
            ("source_fields", "source_id"),
            ("source_records", "source_id"),
            ("source_quality_audits", "source_id"),
            ("source_content_versions", "source_id"),
            ("import_batches", "source_id"),
            ("source_files", "id"),
        )
        for table, column in derived_tables:
            catalog.connection.execute(f"DELETE FROM {table} WHERE {column} = ?", (source.id,))
        catalog.connection.commit()
        remaining_derived = sum(
            catalog.connection.execute(f"SELECT count(*) FROM {table} WHERE {column} = ?", (source.id,)).fetchone()[0]
            for table, column in derived_tables
        )
    finally:
        catalog.close()

    checks = {
        "raw_archive_verified": archived_source["sha256"] == raw_sha256,
        "statistics_recomputed_exactly": before == after and recomputed == {"sources": 1, "records": 3},
        "failed_upload_preserved_online_audit": failed_upload_preserved,
        "retention_archived_expired_records": archived["archived"] == 150 and len(online_audit) == 100,
        "archive_verified": verified["verified"] and verified["record_count"] == 150,
        "archive_recovered_exactly": recovered_audit == original_audit and len(recovered_audit) == 250,
        "repeat_archive_is_noop": manager.archive_expired()["archived"] == 0,
        "derived_copy_deleted": remaining_derived == 0,
        "raw_copy_preserved_after_derived_delete": source_path.is_file() and file_sha256(source_path) == raw_sha256,
    }
    return {
        "schema": "lifecycle-acceptance-v1",
        "passed": all(checks.values()),
        "checks": checks,
        "scope": {
            "isolated_stores": True,
            "synthetic_source": True,
            "production_delete_executed": False,
            "competition_files_read_or_modified": False,
            "production_automatic_delete_enabled": False,
        },
        "bucket": archive.bucket,
        "source": {"id": source.id, "records": 3, "sha256": raw_sha256},
        "recompute": recomputed,
        "audit": {
            "before": len(original_audit),
            "archived": archived["archived"],
            "online_after": len(online_audit),
            "recovered": len(recovered_audit),
            "archive_id": identifier,
            "archive_sha256": archived["archive"]["sha256"],
        },
        "derived_rows_remaining": remaining_derived,
    }


def _output_path(value: str) -> Path:
    from app.core.config import SERVER_ROOT

    root = (SERVER_ROOT / "data" / "lifecycle-audits").resolve()
    output = Path(value).resolve()
    if not output.is_relative_to(root):
        raise LifecycleAcceptanceError("output must be inside server/data/lifecycle-audits")
    if output.exists():
        raise LifecycleAcceptanceError("output already exists; choose a new path")
    return output


def _write_new_report(output: Path, report: dict[str, Any]) -> None:
    output.parent.mkdir(parents=True, exist_ok=True)
    temporary: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=output.parent, delete=False) as handle:
            temporary = Path(handle.name)
            json.dump(report, handle, ensure_ascii=False, indent=2, allow_nan=False)
            handle.write("\n")
        os.link(temporary, output)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def main() -> int:
    from app.core.config import SERVER_ROOT, load_config
    from app.version import __version__

    parser = argparse.ArgumentParser(description="Isolated retention, archive, recompute, delete and recovery drill")
    parser.add_argument("--output", required=True, help="New JSON path under server/data/lifecycle-audits")
    arguments = parser.parse_args()
    try:
        output = _output_path(arguments.output)
    except LifecycleAcceptanceError as error:
        parser.error(str(error))
    config = load_config()
    if not config.minio.get("enabled", False):
        parser.error("lifecycle acceptance requires explicitly enabled MinIO")
    base = re.sub(r"[^a-z0-9.-]", "-", config.minio["bucket"].lower()).strip("-.") or "marketlens"
    bucket = f"{base[:40]}-lc-{uuid.uuid4().hex[:12]}"
    archive = ObjectArchive.from_config({**config.minio, "bucket": bucket})
    work_dir = output.parent / f"{output.stem}-work"
    started = time.perf_counter()
    started_at = datetime.now(timezone.utc).isoformat()
    try:
        report = run_lifecycle_drill(work_dir, archive)
    except Exception as error:
        report = {
            "schema": "lifecycle-acceptance-v1",
            "passed": False,
            "bucket": bucket,
            "failure": {"type": type(error).__name__},
            "checks": {},
        }
    report.update({
        "software_version": __version__,
        "started_at": started_at,
        "finished_at": datetime.now(timezone.utc).isoformat(),
        "duration_seconds": round(time.perf_counter() - started, 3),
    })
    _write_new_report(output, report)
    print(json.dumps({"passed": report["passed"], "output": str(output), "bucket": bucket, "checks": len(report["checks"])}, ensure_ascii=False), flush=True)
    return 0 if report["passed"] else 2


if __name__ == "__main__":
    raise SystemExit(main())
