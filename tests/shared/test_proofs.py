"""Tests for flows_bronze.shared.proofs module."""

from __future__ import annotations

import hashlib
from datetime import datetime
from datetime import timezone
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest
from flows_bronze.shared.proofs import ProofValidationError
from flows_bronze.shared.proofs import SourceProof
from flows_bronze.shared.proofs import archive_proof_file
from flows_bronze.shared.proofs import proof_archive_key
from flows_bronze.shared.proofs import record_source_proof
from flows_bronze.shared.proofs import sha256_file
from flows_bronze.shared.proofs import validate_source_proof


def test_sha256_file_hashes_file_contents(tmp_path):
    path = tmp_path / "evidence.pdf"
    path.write_bytes(b"hello")
    expected = hashlib.sha256(b"hello").hexdigest()

    assert sha256_file(path) == expected


def test_proof_archive_key_is_prefixed_by_source_and_hash(tmp_path):
    path = tmp_path / "2025-palmares.pdf"
    digest = "a" * 64

    key = proof_archive_key("ville_sportive", digest, path)

    assert key == f"proofs/ville_sportive/{digest}_2025-palmares.pdf"


def test_archive_proof_file_uploads_to_evidence_archive(tmp_path):
    path = tmp_path / "2025-palmares.pdf"
    path.write_bytes(b"pdf-bytes")
    digest = sha256_file(path)
    client = MagicMock()

    archive_path = archive_proof_file(
        client,
        "evidence-archive",
        "ville_sportive",
        path,
        digest,
    )

    expected_key = f"proofs/ville_sportive/{digest}_2025-palmares.pdf"
    client.upload_file.assert_called_once_with(
        Filename=str(path),
        Bucket="evidence-archive",
        Key=expected_key,
    )
    assert archive_path == f"s3://evidence-archive/{expected_key}"


def test_record_source_proof_archives_file_and_inserts_row(tmp_path):
    path = tmp_path / "2025-palmares.pdf"
    path.write_bytes(b"%PDF-1.7 test")
    extracted_at = datetime(2027, 1, 2, 12, 30, tzinfo=timezone.utc)
    client = MagicMock()

    with patch("flows_bronze.shared.proofs.audit_db.insert_source_proof") as insert:
        proof = record_source_proof(
            source_id=19,
            source_name="ville_sportive",
            source_url="https://www.ville-active-et-sportive.com/",
            file_path=path,
            confidence_hint="medium",
            agent_version="parse_ville_sportive@1.0.0",
            evidence_bucket="evidence-archive",
            minio_client=client,
            raw_content="Palmarès 2025",
            notes="Native PDF text extraction",
            run_id=None,
            extracted_at=extracted_at,
        )

    digest = sha256_file(path)
    assert proof.source_id == 19
    assert proof.source_name == "ville_sportive"
    assert proof.source_url == "https://www.ville-active-et-sportive.com/"
    assert proof.extracted_at == extracted_at
    assert proof.published_at is None
    assert proof.raw_content == "Palmarès 2025"
    assert proof.raw_file_path == (
        f"s3://evidence-archive/proofs/ville_sportive/{digest}_2025-palmares.pdf"
    )
    assert proof.raw_file_sha256 == digest
    assert proof.raw_file_media_type == "application/pdf"
    assert proof.confidence_hint == "medium"
    assert proof.agent_version == "parse_ville_sportive@1.0.0"
    assert proof.notes == "Native PDF text extraction"
    client.upload_file.assert_called_once()
    insert.assert_called_once_with(proof)


def test_record_source_proof_validates_before_uploading(tmp_path):
    path = tmp_path / "2025-palmares.pdf"
    path.write_bytes(b"pdf")
    client = MagicMock()

    with pytest.raises(ProofValidationError, match="confidence_hint"):
        record_source_proof(
            source_id=19,
            source_name="ville_sportive",
            source_url="https://www.ville-active-et-sportive.com/",
            file_path=path,
            confidence_hint="certain",
            agent_version="parse_ville_sportive@1.0.0",
            evidence_bucket="evidence-archive",
            minio_client=client,
        )

    client.upload_file.assert_not_called()


def test_validate_source_proof_rejects_non_http_url():
    proof = SourceProof(
        source_id=19,
        source_name="ville_sportive",
        source_url="not-a-url",
        extracted_at=datetime(2027, 1, 2, tzinfo=timezone.utc),
        raw_file_path="s3://evidence-archive/proofs/ville_sportive/hash_file.pdf",
        raw_file_sha256="a" * 64,
        raw_file_media_type="application/pdf",
        confidence_hint="medium",
        agent_version="parse_ville_sportive@1.0.0",
    )

    with pytest.raises(ProofValidationError, match="source_url"):
        validate_source_proof(proof)
