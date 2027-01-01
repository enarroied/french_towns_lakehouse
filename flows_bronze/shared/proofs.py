"""Bronze source-proof records and raw evidence archive helpers.

A proof links a source extraction to an immutable raw artefact stored in the
MinIO ``evidence-archive`` bucket and records the context needed to audit it:
source URL, extraction/publication timestamps, raw content, confidence hint,
agent version, notes, and archive path/hash.
"""

from __future__ import annotations

import hashlib
import mimetypes
import re
import uuid
from dataclasses import dataclass
from dataclasses import field
from datetime import datetime
from datetime import timezone
from pathlib import Path
from urllib.parse import urlparse

from botocore.client import BaseClient
from flows_bronze.shared import audit_db
from flows_bronze.shared.logging import log


PROOF_PREFIX = "proofs"
CONFIDENCE_LEVELS = ("high", "medium", "low")
_SOURCE_NAME_RE = re.compile(r"^[a-z0-9_]+$")
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")


class ProofValidationError(ValueError):
    """Raised when a source proof record is invalid."""


@dataclass(frozen=True)
class SourceProof:
    """A validated Bronze source-proof metadata record."""

    source_id: int
    source_name: str
    source_url: str
    extracted_at: datetime
    raw_file_path: str
    raw_file_sha256: str
    raw_file_media_type: str
    confidence_hint: str
    agent_version: str
    raw_content: str | None = None
    published_at: datetime | None = None
    notes: str | None = None
    run_id: str | None = None
    proof_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    inserted_at: datetime | None = None


def _check(condition: bool, message: str) -> None:
    if not condition:
        raise ProofValidationError(message)


def _is_aware(value: datetime) -> bool:
    return value.tzinfo is not None and value.utcoffset() is not None


def validate_source_proof(proof: SourceProof) -> None:
    """Validate a source proof record before upload/insertion."""
    _check(
        isinstance(proof.source_id, int)
        and not isinstance(proof.source_id, bool)
        and proof.source_id > 0,
        "source_id must be a positive integer",
    )
    _check(
        isinstance(proof.source_name, str)
        and bool(_SOURCE_NAME_RE.fullmatch(proof.source_name)),
        "source_name must contain lowercase letters, digits, or underscores",
    )
    parsed_url = urlparse(proof.source_url)
    _check(
        parsed_url.scheme in {"http", "https"} and bool(parsed_url.netloc),
        "source_url must be an absolute http(s) URL",
    )
    _check(
        isinstance(proof.extracted_at, datetime) and _is_aware(proof.extracted_at),
        "extracted_at must be a timezone-aware datetime",
    )
    if proof.published_at is not None:
        _check(
            isinstance(proof.published_at, datetime) and _is_aware(proof.published_at),
            "published_at must be a timezone-aware datetime when present",
        )
    _check(
        isinstance(proof.raw_file_path, str)
        and proof.raw_file_path.startswith("s3://")
        and len(proof.raw_file_path) > len("s3://"),
        "raw_file_path must be an s3:// URI",
    )
    _check(
        isinstance(proof.raw_file_sha256, str)
        and bool(_SHA256_RE.fullmatch(proof.raw_file_sha256)),
        "raw_file_sha256 must be a 64-character lowercase hex digest",
    )
    _check(
        isinstance(proof.raw_file_media_type, str)
        and bool(proof.raw_file_media_type.strip()),
        "raw_file_media_type must be non-empty",
    )
    _check(
        proof.confidence_hint in CONFIDENCE_LEVELS,
        f"confidence_hint must be one of {', '.join(CONFIDENCE_LEVELS)}",
    )
    _check(
        isinstance(proof.agent_version, str) and bool(proof.agent_version.strip()),
        "agent_version must be non-empty",
    )
    if proof.raw_content is not None:
        _check(isinstance(proof.raw_content, str), "raw_content must be text or null")
    if proof.notes is not None:
        _check(isinstance(proof.notes, str), "notes must be text or null")
    try:
        uuid.UUID(str(proof.proof_id))
    except ValueError as exc:
        raise ProofValidationError("proof_id must be a UUID") from exc
    if proof.run_id is not None:
        try:
            uuid.UUID(str(proof.run_id))
        except ValueError as exc:
            raise ProofValidationError("run_id must be a UUID when present") from exc
    if proof.inserted_at is not None:
        _check(
            isinstance(proof.inserted_at, datetime) and _is_aware(proof.inserted_at),
            "inserted_at must be a timezone-aware datetime when present",
        )


def sha256_file(path: Path) -> str:
    """Return the SHA-256 hex digest of a file."""
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def guess_media_type(path: Path) -> str:
    """Guess the MIME type of an archive file from its filename."""
    return mimetypes.guess_type(path.name)[0] or "application/octet-stream"


def proof_archive_key(source_name: str, sha256: str, filename: str | Path) -> str:
    """Build the content-addressed MinIO key for a raw proof file."""
    if not _SOURCE_NAME_RE.fullmatch(source_name):
        raise ProofValidationError(
            "source_name must contain lowercase letters, digits, or underscores"
        )
    if not _SHA256_RE.fullmatch(sha256):
        raise ProofValidationError("sha256 must be a 64-character lowercase hex digest")
    clean_name = Path(filename).name
    if not clean_name:
        raise ProofValidationError("filename must be non-empty")
    return f"{PROOF_PREFIX}/{source_name}/{sha256}_{clean_name}"


def archive_proof_file(
    minio_client: BaseClient,
    evidence_bucket: str,
    source_name: str,
    file_path: Path,
    sha256: str,
) -> str:
    """Upload an immutable proof file to the evidence archive bucket."""
    key = proof_archive_key(source_name, sha256, file_path)
    minio_client.upload_file(
        Filename=str(file_path),
        Bucket=evidence_bucket,
        Key=key,
    )
    return f"s3://{evidence_bucket}/{key}"


def record_source_proof(
    *,
    source_id: int,
    source_name: str,
    source_url: str,
    file_path: Path,
    confidence_hint: str,
    agent_version: str,
    evidence_bucket: str,
    minio_client: BaseClient,
    raw_content: str | None = None,
    published_at: datetime | None = None,
    notes: str | None = None,
    run_id: str | None = None,
    extracted_at: datetime | None = None,
) -> SourceProof:
    """Archive raw evidence and insert its Bronze source-proof record.

    The upload is content-addressed and immutable. Duplicate proof records
    (same source, file hash, and agent version) are ignored by the database.
    """
    file_path = Path(file_path)
    if not file_path.is_file():
        raise FileNotFoundError(f"Proof file not found: {file_path}")

    digest = sha256_file(file_path)
    key = proof_archive_key(source_name, digest, file_path)
    archive_path = f"s3://{evidence_bucket}/{key}"
    proof = SourceProof(
        source_id=source_id,
        source_name=source_name,
        source_url=source_url,
        extracted_at=extracted_at or datetime.now(timezone.utc),
        raw_file_path=archive_path,
        raw_file_sha256=digest,
        raw_file_media_type=guess_media_type(file_path),
        confidence_hint=confidence_hint,
        agent_version=agent_version,
        raw_content=raw_content,
        published_at=published_at,
        notes=notes,
        run_id=run_id,
    )
    validate_source_proof(proof)

    archive_proof_file(minio_client, evidence_bucket, source_name, file_path, digest)
    inserted = audit_db.insert_source_proof(proof)
    status = "recorded" if inserted else "already recorded"
    log(f"🧾 Source proof {status}: {source_name} ({digest[:12]}…)")
    return proof
