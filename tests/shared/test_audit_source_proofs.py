"""Tests for source-proof functions in flows_bronze.shared.audit_db."""

from __future__ import annotations

import uuid
from datetime import datetime
from datetime import timezone
from unittest.mock import MagicMock
from unittest.mock import patch

from flows_bronze.shared import audit_db
from flows_bronze.shared.proofs import SourceProof


def _proof() -> SourceProof:
    return SourceProof(
        proof_id="22222222-2222-2222-2222-222222222222",
        source_id=19,
        source_name="ville_sportive",
        source_url="https://www.ville-active-et-sportive.com/",
        extracted_at=datetime(2027, 1, 2, 12, 30, tzinfo=timezone.utc),
        raw_file_path=(
            "s3://evidence-archive/proofs/ville_sportive/abc_2025-palmares.pdf"
        ),
        raw_file_sha256="a" * 64,
        raw_file_media_type="application/pdf",
        confidence_hint="medium",
        agent_version="parse_ville_sportive@1.0.0",
        raw_content="Palmarès 2025",
        published_at=None,
        notes="No publication date stated",
        run_id="11111111-1111-1111-1111-111111111111",
    )


def test_read_migrations_create_source_proof_table():
    sql = "\n".join(audit_db.MIGRATIONS)

    assert "audit.source_proof" in sql
    assert "confidence_hint" in sql
    assert "UNIQUE (source_id, raw_file_sha256, agent_version)" in sql


def test_insert_source_proof_uses_conflict_guard():
    proof = _proof()
    cursor = MagicMock()
    cursor.rowcount = 1
    conn = MagicMock()
    conn.cursor.return_value.__enter__.return_value = cursor

    with (
        patch.object(audit_db, "_get_conn", return_value=conn),
        patch.object(audit_db, "_put_conn"),
    ):
        inserted = audit_db.insert_source_proof(proof)

    assert inserted is True
    sql, params = cursor.execute.call_args[0]
    assert "INSERT INTO audit.source_proof" in sql
    assert "ON CONFLICT (source_id, raw_file_sha256, agent_version)" in sql
    assert params == [
        proof.proof_id,
        proof.source_id,
        proof.source_name,
        proof.source_url,
        proof.extracted_at,
        proof.published_at,
        proof.raw_content,
        proof.raw_file_path,
        proof.raw_file_sha256,
        proof.raw_file_media_type,
        proof.confidence_hint,
        proof.agent_version,
        proof.notes,
        proof.run_id,
    ]


def test_insert_source_proof_returns_false_for_duplicate():
    cursor = MagicMock()
    cursor.rowcount = 0
    conn = MagicMock()
    conn.cursor.return_value.__enter__.return_value = cursor

    with (
        patch.object(audit_db, "_get_conn", return_value=conn),
        patch.object(audit_db, "_put_conn"),
    ):
        inserted = audit_db.insert_source_proof(_proof())

    assert inserted is False


def test_list_source_proofs_maps_rows_to_dataclasses():
    proof_id = uuid.uuid4()
    run_id = uuid.uuid4()
    extracted_at = datetime(2027, 1, 2, 12, 30, tzinfo=timezone.utc)
    inserted_at = datetime(2027, 1, 2, 12, 31, tzinfo=timezone.utc)
    row = (
        proof_id,
        19,
        "ville_sportive",
        "https://www.ville-active-et-sportive.com/",
        extracted_at,
        None,
        "Palmarès 2025",
        "s3://evidence-archive/proofs/ville_sportive/abc_2025-palmares.pdf",
        "a" * 64,
        "application/pdf",
        "medium",
        "parse_ville_sportive@1.0.0",
        "No publication date stated",
        run_id,
        inserted_at,
    )
    with patch.object(audit_db, "query", return_value=[row]) as query:
        proofs = audit_db.list_source_proofs()

    assert query.call_args[0][1:] == ()
    assert len(proofs) == 1
    proof = proofs[0]
    assert isinstance(proof, SourceProof)
    assert proof.proof_id == str(proof_id)
    assert proof.source_id == 19
    assert proof.source_name == "ville_sportive"
    assert proof.raw_content == "Palmarès 2025"
    assert proof.published_at is None
    assert proof.run_id == str(run_id)
    assert proof.inserted_at == inserted_at
