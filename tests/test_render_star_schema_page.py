from __future__ import annotations

import json
import re

from scripts.render_star_schema_page import build_page
from scripts.render_star_schema_page import main


def _sample_erd() -> dict:
    return {
        "metadata": {"dbterd_version": "1.38.1"},
        "nodes": [
            {
                "id": "model.project.dim_communes",
                "name": "model.project.dim_communes",
                "description": "Commune dimension",
                "columns": [
                    {
                        "name": "id",
                        "data_type": "char(5)",
                        "description": "INSEE code",
                        "is_primary_key": False,
                        "is_foreign_key": False,
                    },
                    {
                        "name": "name",
                        "data_type": "varchar",
                        "description": "Commune name",
                        "is_primary_key": False,
                        "is_foreign_key": False,
                    },
                ],
            },
            {
                "id": "model.project.fact_population",
                "name": "model.project.fact_population",
                "description": "Population <script>alert(1)</script> fact",
                "columns": [
                    {
                        "name": "id",
                        "data_type": "char(5)",
                        "description": "Commune code",
                        "is_primary_key": False,
                        "is_foreign_key": True,
                    },
                    {
                        "name": "year",
                        "data_type": "integer",
                        "description": "Census year",
                        "is_primary_key": False,
                        "is_foreign_key": False,
                    },
                    {
                        "name": "population",
                        "data_type": "integer",
                        "description": "Population count",
                        "is_primary_key": False,
                        "is_foreign_key": False,
                    },
                ],
            },
            {
                "id": "model.project.dim_labels",
                "name": "model.project.dim_labels",
                "description": "",
                "columns": [],
            },
        ],
        "edges": [
            {
                "id": "test.project.relationships_fact_population_id",
                "from_id": "model.project.fact_population",
                "to_id": "model.project.dim_communes",
                "from_columns": ["id"],
                "to_columns": ["id"],
                "cardinality": "n1",
            }
        ],
    }


def _sample_manifest() -> dict:
    return {
        "metadata": {"generated_at": "2026-12-29T10:00:00Z"},
        "nodes": {
            "model.project.dim_communes": {
                "original_file_path": "models/validated/dim/dim_communes.sql",
                "primary_key": ["id"],
            },
            "model.project.fact_population": {
                "original_file_path": "models/validated/fact/fact_population.sql",
                "primary_key": ["id", "year"],
            },
            "model.project.dim_labels": {
                "original_file_path": "models/validated/dim/dim_labels.sql",
                "primary_key": [],
            },
        },
    }


def _extract_views(page: str) -> dict:
    match = re.search(
        r"<script>const ER_VIEWS = (.*?); const DEFAULT_ER_VIEW", page, re.S
    )
    assert match is not None
    return json.loads(match.group(1))


def test_build_page_renders_standard_er_and_cards() -> None:
    page = build_page(_sample_erd(), _sample_manifest(), "1.38.1")

    assert "Star schema" in page
    assert "erDiagram" in page
    assert "dim_communes {" in page
    assert "char id PK" in page
    assert "char id PK, FK" in page
    assert "integer year PK" in page
    assert "dim_communes ||--o{ fact_population" in page
    assert 'id="erd-focus"' in page
    assert 'value="fact_population"' in page
    assert 'src="./mermaid.min.js"' in page
    assert "cdn.jsdelivr.net" not in page
    assert 'id="model-dim_communes"' in page
    assert 'id="model-fact_population"' in page
    assert 'data-group="dim"' in page
    assert 'data-group="fact"' in page
    assert "many → one" in page
    assert "No documented columns yet." in page
    assert "dbterd 1.38.1" in page


def test_er_views_show_key_columns_and_focus_subset() -> None:
    page = build_page(_sample_erd(), _sample_manifest())
    views = _extract_views(page)

    assert set(views) == {"all", "fact_population"}
    all_syntax = views["all"]["syntax"]
    assert "integer population" not in all_syntax
    assert "varchar name" not in all_syntax
    assert "char id PK" in all_syntax

    focus = views["fact_population"]
    assert focus["models"] == 2
    assert focus["relationships"] == 1
    assert "dim_communes" in focus["syntax"]
    assert "fact_population" in focus["syntax"]
    assert "dim_labels" not in focus["syntax"]
    assert "char id PK, FK" in focus["syntax"]


def test_build_page_escapes_untrusted_text() -> None:
    page = build_page(_sample_erd(), _sample_manifest())

    assert "<script>alert(1)</script>" not in page
    assert "&lt;script&gt;alert(1)&lt;/script&gt;" in page


def test_cli_writes_output(tmp_path) -> None:
    erd_path = tmp_path / "erd.json"
    manifest_path = tmp_path / "manifest.json"
    output_path = tmp_path / "out" / "star-schema.html"
    erd_path.write_text(json.dumps(_sample_erd()))
    manifest_path.write_text(json.dumps(_sample_manifest()))

    rc = main(
        [
            "--erd",
            str(erd_path),
            "--manifest",
            str(manifest_path),
            "--output",
            str(output_path),
            "--dbterd-version",
            "1.38.1",
        ]
    )

    assert rc == 0
    assert output_path.exists()
    assert "fact_population" in output_path.read_text()
