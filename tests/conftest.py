"""Shared pytest fixtures."""

import csv

import pytest


# -----------------------------------------------------------------------------
# Config Mock
# -----------------------------------------------------------------------------


@pytest.fixture
def sample_config():
    """Sample configuration matching config.yaml structure."""
    return {
        "paths": {
            "temp_dir": "/tmp/test_downloads",
            "input_dir": "input",
            "output_dir": "data/processed",
            "scraper_dir": "data/scraper",
            "custom_dir": "data/custom",
        },
        "buckets": {
            "staging_current": "staging-current",
            "staging_historical": "staging-historical",
            "validated": "validated",
            "validated_historical": "validated-historical",
            "rejected": "rejected",
            "evidence_archive": "evidence-archive",
            "lakehouse": "lakehouse",
        },
        "download": {
            "concurrency": 3,
            "timeout_seconds": 120,
        },
        "downloads": [
            {
                "name": "populations_historiques",
                "url": "https://api.insee.fr/melodi/file/DS_POPULATIONS_HISTORIQUES/DS_POPULATIONS_HISTORIQUES_CSV_FR",
                "filename": "populations_historiques.zip",
                "domain": "demographics",
                "target_folder": "demographics",
            },
            {
                "name": "salaries",
                "url": "https://api.insee.fr/melodi/file/DS_BTS_SAL_EQTP_SEX_PCS/DS_BTS_SAL_EQTP_SEX_PCS_2023_CSV_FR",
                "filename": "salaries.csv",
                "domain": "demographics",
                "target_folder": "demographics",
            },
        ],
        "scrapers": [
            {
                "name": "villes_fleuries",
                "module": "flows_staging.scrapers.scrape_villes_fleuries",
                "enabled": True,
                "domain": "labels",
                "target_folder": "labels",
                "url": "https://villes-et-villages-fleuris.com/les-communes-labelisees",
                "endpoint": "https://villes-et-villages-fleuris.com/pages/post/commune",
                "user_agent": "TestAgent/1.0",
                "page_size": 1000,
                "crawl_delay": 1,
            },
            {
                "name": "petites_cites",
                "module": "flows_staging.scrapers.scrape_petites_cites",
                "enabled": True,
                "domain": "labels",
                "target_folder": "labels",
                "url": "https://www.petitescitesdecaractere.com/cites-sitemap.xml",
                "user_agent": "TestAgent/1.0",
                "concurrency": 5,
            },
        ],
        "custom_parsers": [
            {
                "name": "ville_sportive",
                "module": "flows_staging.custom_parsers.parse_ville_sportive",
                "enabled": True,
                "domain": "labels",
                "target_folder": "labels",
                "input_dir": "tests/fixtures",
                "pdf_file": "sample.pdf",
            },
        ],
    }


# -----------------------------------------------------------------------------
# File System Fixtures
# -----------------------------------------------------------------------------


@pytest.fixture
def temp_csv_file(tmp_path):
    """Create a temporary CSV file for testing."""
    csv_path = tmp_path / "test.csv"
    data = [
        {"commune": "paris", "region": "ile-de-france", "departement": "75"},
        {"commune": "lyon", "region": "auvergne-rhone-alpes", "departement": "69"},
    ]
    with csv_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=["commune", "region", "departement"])
        writer.writeheader()
        writer.writerows(data)

    return csv_path
