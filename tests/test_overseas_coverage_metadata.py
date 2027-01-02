"""Validation for overseas coverage metadata in dbt schema YAML files."""

from __future__ import annotations

from pathlib import Path

import yaml


ROOT = Path(__file__).resolve().parents[1]
ALLOWED_LEVELS = {"required", "warning", "not_required"}
SCOPED_PREFIXES = ("dim_", "fact_", "bridge_", "mart_")
EXPECTED_OVERSEAS = [
    "971",
    "972",
    "973",
    "974",
    "975",
    "976",
    "977",
    "978",
    "981",
    "984",
    "986",
    "987",
    "988",
    "989",
]


def _project() -> dict:
    return yaml.safe_load(
        (ROOT / "dbt" / "dbt_project.yml").read_text(encoding="utf-8")
    )


def _iter_schema_models():
    for path in sorted((ROOT / "dbt" / "models").rglob("*_schema.yml")):
        data = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
        for model in data.get("models") or []:
            if isinstance(model, dict) and "name" in model:
                yield path, model


def _commune_columns(model: dict) -> list[str]:
    columns = {
        str(col.get("name"))
        for col in (model.get("columns") or [])
        if isinstance(col, dict)
    }
    meta = model.get("meta") or {}
    override = meta.get("commune_entity_column")
    if override:
        return [override] if override in columns else []
    return sorted(
        col
        for col in columns
        if col == "commune_entity_id" or col.endswith("_commune_entity_id")
    )


def test_overseas_departments_var_is_canonical():
    project = _project()
    assert project["vars"]["overseas_departments"] == EXPECTED_OVERSEAS


def test_commune_scoped_models_lists_all_commune_scoped_models():
    project = _project()
    listed = set(project["vars"]["commune_scoped_models"])
    all_models = {str(model["name"]): model for _, model in _iter_schema_models()}

    unknown = sorted(listed - set(all_models))
    assert unknown == [], f"Unknown models in commune_scoped_models: {unknown}"

    missing = sorted(
        name
        for name, model in all_models.items()
        if name.startswith(SCOPED_PREFIXES) and _commune_columns(model)
        if name not in listed
    )
    assert missing == [], (
        f"Add commune-scoped models to vars.commune_scoped_models: {missing}"
    )


def test_overseas_coverage_metadata_is_valid_for_scoped_models():
    errors: list[str] = []
    for path, model in _iter_schema_models():
        name = str(model["name"])
        if not name.startswith(SCOPED_PREFIXES):
            continue
        if not _commune_columns(model):
            continue

        meta = model.get("meta") or {}
        if "overseas_coverage" not in meta:
            errors.append(f"{path}: {name} missing meta.overseas_coverage")
            continue

        level = meta["overseas_coverage"]
        if level not in ALLOWED_LEVELS:
            errors.append(f"{path}: {name} invalid overseas_coverage={level!r}")
        if level in {"warning", "not_required"}:
            reason = meta.get("overseas_coverage_reason")
            if not isinstance(reason, str) or not reason.strip():
                errors.append(
                    f"{path}: {name} with overseas_coverage={level!r} "
                    "requires overseas_coverage_reason"
                )
        if level in {"required", "warning"}:
            departments = meta.get("overseas_departments")
            if not isinstance(departments, list) or not departments:
                errors.append(
                    f"{path}: {name} with overseas_coverage={level!r} "
                    "requires a non-empty overseas_departments list"
                )
            else:
                invalid = sorted(
                    str(code)
                    for code in departments
                    if str(code) not in EXPECTED_OVERSEAS
                )
                if invalid:
                    errors.append(
                        f"{path}: {name} has unknown overseas_departments {invalid}"
                    )
    assert errors == []
