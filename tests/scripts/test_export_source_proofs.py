"""Tests for scripts/export_source_proofs.py."""

from __future__ import annotations

from datetime import datetime
from datetime import timezone

from flows_bronze.shared.proofs import SourceProof
from scripts.export_source_proofs import build_snapshot
from scripts.export_source_proofs import proof_to_snapshot


def _proof(
    *,
    source_id: int = 19,
    source_name: str = "ville_sportive",
    extracted_at: datetime | None = None,
    inserted_at: datetime | None = None,
    raw_content: str | None = "Palmarès 2025  " + ("x" * 50),
) -> SourceProof:
    return SourceProof(
        source_id=source_id,
        source_name=source_name,
        source_url="https://www.ville-active-et-sportive.com/",
        extracted_at=extracted_at or datetime(2027, 1, 2, 12, 30, tzinfo=timezone.utc),
        raw_file_path=(
            "s3://evidence-archive/proofs/ville_sportive/abc_2025-palmares.pdf"
        ),
        raw_file_sha256="a" * 64,
        raw_file_media_type="application/pdf",
        confidence_hint="medium",
        agent_version="parse_ville_sportive@1.0.0",
        raw_content=raw_content,
        published_at=None,
        notes="No publication date stated",
        run_id="11111111-1111-1111-1111-111111111111",
        inserted_at=inserted_at or datetime(2027, 1, 2, 12, 31, tzinfo=timezone.utc),
    )


def test_proof_to_snapshot_serializes_dates_and_excerpt():
    snapshot = proof_to_snapshot(_proof(), "Ville Active et Sportive", excerpt_chars=20)

    assert snapshot["source_id"] == 19
    assert snapshot["source_name"] == "ville_sportive"
    assert snapshot["source_label"] == "Ville Active et Sportive"
    assert snapshot["source_url"] == "https://www.ville-active-et-sportive.com/"
    assert snapshot["extracted_at"] == "2027-01-02T12:30:00+00:00"
    assert snapshot["published_at"] is None
    assert snapshot["confidence_hint"] == "medium"
    assert snapshot["agent_version"] == "parse_ville_sportive@1.0.0"
    assert snapshot["raw_file_path"].startswith("s3://evidence-archive/")
    assert snapshot["raw_content_excerpt"] == "Palmarès 2025 xxxxx…"
    assert "raw_content" not in snapshot


def test_build_snapshot_keeps_latest_proof_per_source():
    earlier = _proof(
        extracted_at=datetime(2027, 1, 1, tzinfo=timezone.utc),
        inserted_at=datetime(2027, 1, 1, 1, tzinfo=timezone.utc),
    )
    later = _proof(
        extracted_at=datetime(2027, 1, 2, tzinfo=timezone.utc),
        inserted_at=datetime(2027, 1, 2, 1, tzinfo=timezone.utc),
    )
    other = _proof(
        source_id=1,
        source_name="historical_population",
        inserted_at=datetime(2027, 1, 1, 2, tzinfo=timezone.utc),
    )

    snapshot = build_snapshot(
        [earlier, other, later],
        {"ville_sportive": "Ville Active et Sportive"},
    )

    assert [row["source_name"] for row in snapshot] == [
        "historical_population",
        "ville_sportive",
    ]
    ville = next(row for row in snapshot if row["source_name"] == "ville_sportive")
    assert ville["extracted_at"] == "2027-01-02T00:00:00+00:00"
    assert ville["source_label"] == "Ville Active et Sportive"
