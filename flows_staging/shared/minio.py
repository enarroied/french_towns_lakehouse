"""MinIO S3 client helpers — connection and staging file operations."""

from pathlib import Path

import boto3
from botocore.client import BaseClient
from botocore.config import Config


def get_minio_client():
    from flows_staging.shared.config import MINIO_ACCESS_KEY  # noqa: PLC0415
    from flows_staging.shared.config import MINIO_ENDPOINT  # noqa: PLC0415
    from flows_staging.shared.config import MINIO_SECRET_KEY  # noqa: PLC0415

    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        config=Config(signature_version="s3v4"),
        use_ssl=False,
    )


def _archive_old_file(
    minio_client: BaseClient,
    staging_bucket: str,
    evidence_bucket: str,
    file_location: str,
) -> None:
    """Copy an existing file from staging to evidence-archive, then delete from staging.

    Args:
        minio_client: Initialized boto3 S3 client.
        staging_bucket: Current staging bucket name.
        evidence_bucket: Evidence archive bucket name.
        file_location: MinIO key of the file to archive.
    """
    minio_client.copy_object(
        Bucket=evidence_bucket,
        CopySource={"Bucket": staging_bucket, "Key": file_location},
        Key=file_location,
    )
    minio_client.delete_object(Bucket=staging_bucket, Key=file_location)


def _upload_file_to_staging(
    minio_client: BaseClient,
    file_path: Path,
    staging_bucket: str,
    key: str,
) -> None:
    """Upload a local file to the staging bucket under the given key.

    Args:
        minio_client: Initialized boto3 S3 client.
        file_path: Path to the local file to upload.
        staging_bucket: Target MinIO bucket name.
        key: MinIO object key (path within the bucket).
    """
    minio_client.upload_file(
        Filename=str(file_path),
        Bucket=staging_bucket,
        Key=key,
    )
