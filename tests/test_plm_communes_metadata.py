"""Validation for PLM commune coverage metadata in dbt schema YAML files."""

from __future__ import annotations

from pathlib import Path

import yaml


ROOT = Path(__file__).resolve().parents[1]
ALLOWED_LEVELS = {"required", "warning", "not_required"}
SCOPED_PREFIXES = ("dim_", "fact_", "bridge_", "mart_")


def _iter_schema_models():
    for path in sorted((ROOT / "dbt" / "models").rglob("*_schema.yml")):
        data = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
        for model in data.get("models") or []:
            if isinstance(model, dict) and "name" in model:
                yield path, model


def test_plm_communes_metadata_is_valid():
    errors: list[str] = []
    for path, model in _iter_schema_models():
        name = str(model["name"])
        meta = model.get("meta") or {}
        if "plm_communes" in meta:
            level = meta["plm_communes"]
            if level not in ALLOWED_LEVELS:
                errors.append(
                    f"{path}: {name} has invalid plm_communes={level!r}; "
                    f"expected one of {sorted(ALLOWED_LEVELS)}"
                )
            if level in {"warning", "not_required"}:
                reason = meta.get("plm_communes_reason")
                if not isinstance(reason, str) or not reason.strip():
                    errors.append(
                        f"{path}: {name} with plm_communes={level!r} "
                        "requires plm_communes_reason"
                    )
        if "plm_communes_column" in meta:
            column = meta["plm_communes_column"]
            columns = {
                col.get("name")
                for col in (model.get("columns") or [])
                if isinstance(col, dict)
            }
            if not isinstance(column, str) or column not in columns:
                errors.append(
                    f"{path}: {name} has invalid plm_communes_column={column!r}"
                )
            if not name.startswith(SCOPED_PREFIXES):
                errors.append(
                    f"{path}: {name} uses plm_communes_column outside "
                    "dim_/fact_/bridge_/mart_ scope"
                )
    assert errors == []


def test_dim_monument_is_warning_level_with_reason_and_column():
    models = {str(model["name"]): model for _, model in _iter_schema_models()}
    meta = models["dim_monument"]["meta"]

    assert meta["plm_communes"] == "warning"
    assert str(meta["plm_communes_reason"]).strip()
    assert meta["plm_communes_column"] == "primary_commune_code"


def test_plm_communes_var_is_configured():
    project = yaml.safe_load(
        (ROOT / "dbt" / "dbt_project.yml").read_text(encoding="utf-8")
    )

    assert project["vars"]["plm_communes"] == ["75056", "69123", "13055"]


def test_plm_communes_models_lists_all_scoped_non_excluded_models():
    project = yaml.safe_load(
        (ROOT / "dbt" / "dbt_project.yml").read_text(encoding="utf-8")
    )
    listed = set(project["vars"]["plm_communes_models"])
    all_models = {str(model["name"]): model for _, model in _iter_schema_models()}

    unknown = sorted(listed - set(all_models))
    assert unknown == [], f"Unknown models in plm_communes_models: {unknown}"

    missing: list[str] = []
    for name, model in all_models.items():
        if not name.startswith(SCOPED_PREFIXES):
            continue
        meta = model.get("meta") or {}
        level = meta.get("plm_communes", "required")
        columns = {
            str(col.get("name"))
            for col in (model.get("columns") or [])
            if isinstance(col, dict)
        }
        override = meta.get("plm_communes_column")
        if override:
            has_commune_column = override in columns
        else:
            has_commune_column = any(
                col == "commune_entity_id" or col.endswith("_commune_entity_id")
                for col in columns
            )
        if has_commune_column and level != "not_required" and name not in listed:
            missing.append(name)

    assert missing == [], (
        "Add scoped models to vars.plm_communes_models so dbt can register "
        f"dependencies: {missing}"
    )
