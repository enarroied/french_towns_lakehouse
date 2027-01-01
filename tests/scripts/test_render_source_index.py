"""Tests for scripts/render_source_index.py."""

from __future__ import annotations

from scripts.render_source_index import DEFAULT_OUTPUT
from scripts.render_source_index import build_page
from scripts.render_source_index import load_catalog
from scripts.render_source_index import load_models_by_source
from scripts.render_source_index import load_proofs


def _catalog() -> list[dict]:
    return [
        {
            "source_id": "19",
            "source_name": "ville_sportive",
            "source_label": "Ville Active et Sportive",
            "organization": "Ville Active et Sportive",
            "domain": "labels",
            "source_type": "pdf",
            "data_types": "sport",
            "reference_url": "https://www.ville-active-et-sportive.com/",
            "license": "Public (PDF parsed)",
            "description": "Label: Ville Active et Sportive",
            "enabled": True,
        },
        {
            "source_id": "27",
            "source_name": "criminality",
            "source_label": 'Délinquance <script>alert("x")</script>',
            "organization": "Ministère de l'Intérieur — SSMSI",
            "domain": "public_safety",
            "source_type": "download",
            "data_types": "safety|political",
            "reference_url": "https://www.data.gouv.fr/",
            "license": "Open License (etalab)",
            "description": "Crime statistics",
            "enabled": False,
        },
    ]


def _proofs() -> list[dict]:
    return [
        {
            "proof_id": "22222222-2222-2222-2222-222222222222",
            "source_id": 19,
            "source_name": "ville_sportive",
            "source_label": "Ville Active et Sportive",
            "source_url": "https://www.ville-active-et-sportive.com/",
            "extracted_at": "2027-01-02T12:30:00+00:00",
            "published_at": None,
            "confidence_hint": "medium",
            "agent_version": "parse_ville_sportive@1.0.0",
            "notes": "Publication date not stated.",
            "raw_file_path": (
                "s3://evidence-archive/proofs/ville_sportive/abc_2025-palmares.pdf"
            ),
            "raw_file_sha256": "a" * 64,
            "raw_file_media_type": "application/pdf",
            "raw_content_excerpt": "Palmarès 2025 <script>bad</script>",
        }
    ]


def test_build_page_lists_sources_with_labels_and_proof():
    page = build_page(
        _catalog(),
        {"19": ["dim_labels"], "27": ["fact_criminality"]},
        _proofs(),
    )

    assert 'title: "Data Sources"' in page
    assert "Ville Active et Sportive" in page
    assert "Ministère de l&#x27;Intérieur — SSMSI" in page
    assert "download" in page
    assert "safety" in page and "political" in page
    assert "sport" in page
    assert "dim_labels" in page
    assert "fact_criminality" in page
    assert "disabled" in page
    assert "Source proofs" in page
    assert "Published" in page or "Published" in page
    assert "2027-01-02T12:30:00+00:00" in page
    assert "parse_ville_sportive@1.0.0" in page
    assert "s3://evidence-archive/proofs/ville_sportive/" in page
    assert "a" * 64 in page
    assert "Publication date not stated." in page


def test_build_page_escapes_untrusted_text():
    page = build_page(
        _catalog(),
        {"19": []},
        _proofs(),
    )

    assert "<script>alert" not in page
    assert "&lt;script&gt;alert" in page
    assert "<script>bad</script>" not in page
    assert "&lt;script&gt;bad&lt;/script&gt;" in page
    assert "javascript:" not in page.lower()


def test_committed_source_index_is_up_to_date():
    expected = build_page(
        load_catalog(),
        load_models_by_source(),
        load_proofs(),
    )

    assert DEFAULT_OUTPUT.read_text(encoding="utf-8") == expected
    assert "27 sources" in expected
    assert "Ville Active et Sportive" in expected
