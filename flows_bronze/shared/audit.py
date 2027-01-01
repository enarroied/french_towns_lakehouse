"""Prefect task wrappers around the PostgreSQL audit database layer.

All audit logging operations are exposed as Prefect tasks (``@task``)
so they participate in Prefect's retry and observability machinery.
The actual I/O lives in ``audit_db.py`` — this module is a thin delegator.
"""

from __future__ import annotations

from datetime import datetime
from typing import TYPE_CHECKING
from typing import Literal

import httpx
from flows_bronze.shared import audit_db
from flows_bronze.shared.logging import log
from flows_bronze.shared.models import FileMetadataRecord
from flows_bronze.shared.models import KnownFileHash
from flows_bronze.shared.models import StageConfig
from prefect import task


if TYPE_CHECKING:
    from flows_bronze.scrapers.models import FileMetadata


TechnicalType = Literal["STAGING", "TRANSFORMATION", "INTEGRATION"]
TechnicalSubtype = Literal["DOWNLOAD", "SCRAPER", "DBT", "API"]
RunStatus = Literal["STARTED", "SUCCESS", "FAILED"]

RUN_STATUS_SUCCESS: RunStatus = "SUCCESS"
RUN_STATUS_FAILED: RunStatus = "FAILED"


def _check_db() -> None:
    try:
        audit_db.migrate()
        log("✅ Metadata DB reachable")
    except Exception as e:
        raise RuntimeError(f"Metadata DB not reachable: {e}") from e


def _check_minio() -> None:
    try:
        from flows_bronze.shared.minio import get_minio_client  # noqa: PLC0415

        get_minio_client().list_buckets()
        log("✅ MinIO reachable")
    except Exception as e:
        raise RuntimeError(f"MinIO not reachable: {e}") from e


def _check_internet_connection() -> None:
    try:
        httpx.head("https://www.cloudflare.com", timeout=5)
        log("✅ Internet reachable")
    except Exception as e:
        raise RuntimeError(f"No internet connection: {e}") from e


@task(retries=3, retry_delay_seconds=30)
def preflight() -> None:
    """Verify metadata DB, MinIO, and internet are all reachable before a flow run."""
    _check_db()
    _check_minio()
    _check_internet_connection()


@task
def init_run(
    domain: str,
    layer: TechnicalType = "STAGING",
    technical_type: TechnicalSubtype = "DOWNLOAD",
) -> str:
    """Record a new flow run in the audit DB and return its run ID."""
    run_id = audit_db.init_run(domain, layer, technical_type)
    log(f"▶ Run started: {domain}/{layer}/{technical_type} [{run_id[:8]}]")
    return run_id


@task
def get_latest_hashes() -> dict[str, KnownFileHash]:
    """Return all known file hashes from the audit DB (latest versions only)."""
    return audit_db.get_latest_hashes()


def get_latest_hash(filename: str) -> str:
    return audit_db.get_latest_hash(filename)


def get_latest_filename_timestamp(filename: str) -> str:
    return audit_db.get_latest_filename_timestamp(filename)


def _write_file_metadata(
    config: StageConfig,
    record: FileMetadataRecord,
    now: datetime,
) -> None:
    audit_db.write_file_metadata(config, record, now)


@task
def log_upload(
    run_id: str,
    file_metadata: FileMetadata,
    bucket: str | None = None,
) -> None:
    """Record a file upload in the audit DB and log the result."""
    audit_db.log_upload(run_id, file_metadata, bucket)
    log(
        f"✅ {file_metadata.base_name} → {file_metadata.filename_timestamp} | {file_metadata.size_mb}MB | {file_metadata.md5}"
    )


@task
def finalize_run(
    run_id: str,
    status: RunStatus = RUN_STATUS_SUCCESS,
    number_files: int = 0,
) -> None:
    """Mark a flow run as completed in the audit DB with final status and file count."""
    audit_db.finalize_run(run_id, status, number_files)

    icon = "✅" if status == RUN_STATUS_SUCCESS else "❌"
    log(f"{icon} Run {status} [{run_id[:8]}] — {number_files} file(s)")
