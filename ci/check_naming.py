#!/usr/bin/env python3
"""PR-time naming convention checker.

Loads the naming contract from ``naming/`` and the declared dbt models from
``dbt/models/**/*_schema.yml``. No warehouse connection is required.

Run with ``--warn-only`` while the naming migration is in progress; warnings
are reported but the command exits 0 so CI stays green.
"""

from __future__ import annotations

import argparse
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml


ROOT = Path(__file__).resolve().parents[1]
STRUCTURAL_RULES = {
    "object.prefix",
    "metadata.grain",
    "metadata.required_dimensions",
    "metadata.primary_key",
    "metadata.scd_columns",
    "metadata.symmetric_companion",
    "scd_reference.dual_key",
}


@dataclass(frozen=True)
class Violation:
    rule: str
    model: str
    column: str | None
    message: str

    def __str__(self) -> str:
        location = self.model if self.column is None else f"{self.model}.{self.column}"
        return f"[{self.rule}] {location}: {self.message}"


def _load_yaml(path: Path) -> Any:
    with path.open(encoding="utf-8") as f:
        return yaml.safe_load(f) or {}


def load_contract(root: Path = ROOT) -> tuple[dict, dict, list]:
    naming_dir = root / "naming"
    object_patterns = _load_yaml(naming_dir / "02_object_patterns.yml")
    column_patterns = _load_yaml(naming_dir / "03_column_patterns.yml")
    exceptions = _load_yaml(naming_dir / "04_exceptions.yml").get("exceptions") or []
    return object_patterns, column_patterns, exceptions


def load_models(root: Path = ROOT) -> dict[str, dict]:
    models: dict[str, dict] = {}
    for path in sorted((root / "dbt" / "models").rglob("*_schema.yml")):
        data = _load_yaml(path)
        layer = "silver" if "/silver/" in path.as_posix() else "gold"
        for raw_model in data.get("models") or []:
            model = dict(raw_model)
            model["_layer"] = layer
            model["_file"] = str(path.relative_to(root))
            models[model["name"]] = model
    return models


def _columns(model: dict) -> dict[str, dict]:
    return {c["name"]: c for c in model.get("columns") or [] if "name" in c}


def _col_tests(column: dict) -> list:
    return list(column.get("tests") or column.get("data_tests") or [])


def _relationship_targets(column: dict) -> list[tuple[str, str]]:
    targets: list[tuple[str, str]] = []
    for test in _col_tests(column):
        if not isinstance(test, dict) or "relationships" not in test:
            continue
        spec = test["relationships"]
        args = spec.get("arguments", spec) if isinstance(spec, dict) else {}
        to = str(args.get("to", ""))
        field = str(args.get("field", ""))
        match = re.search(r"ref\('([^']+)'\)", to)
        if match:
            targets.append((match.group(1), field))
    return targets


def _is_excepted(
    exceptions: list,
    rule: str,
    model: str,
    column: str | None = None,
) -> bool:
    for entry in exceptions:
        if entry.get("rule") != rule:
            continue
        if entry.get("model") not in (None, "*", model):
            continue
        exc_col = entry.get("column")
        if exc_col not in (None, "*", column):
            continue
        return True
    return False


def _add(
    violations: list[Violation],
    exceptions: list,
    rule: str,
    model: str,
    message: str,
    column: str | None = None,
) -> None:
    if not _is_excepted(exceptions, rule, model, column):
        violations.append(Violation(rule, model, column, message))


def _scd_dims(models: dict[str, dict]) -> dict[str, dict]:
    result: dict[str, dict] = {}
    for name, model in models.items():
        meta = model.get("meta") or {}
        if name.startswith("dim_") and meta.get("scd_type") == 2:
            cols = _columns(model)
            entity_candidates = [
                col for col in cols if re.match(r"^[a-z0-9_]+_entity_id$", col)
            ]
            if entity_candidates:
                result[name] = model
    return result


def _entity_key_column(model: dict) -> str | None:
    cols = _columns(model)
    for col in cols:
        if re.match(r"^[a-z0-9_]+_entity_id$", col):
            return col
    return None


def check_models(  # noqa: PLR0912, PLR0915
    models: dict[str, dict],
    object_patterns: dict,
    column_patterns: dict,
    exceptions: list,
) -> list[Violation]:
    violations: list[Violation] = []
    obj_rules = object_patterns.get("object_patterns") or {}
    allowed_prefixes = tuple(f"{key}_" for key in obj_rules)
    banned_prefixes = tuple(object_patterns.get("banned_object_prefixes") or [])
    patterns = {k: re.compile(v["pattern"]) for k, v in obj_rules.items()}

    scd_dims = _scd_dims(models)
    scd_entity_keys = {
        name: _entity_key_column(model) for name, model in scd_dims.items()
    }

    for name, model in sorted(models.items()):
        meta = model.get("meta") or {}
        cols = _columns(model)
        layer = model.get("_layer")

        # Object naming and layer prefix.
        if any(name.startswith(prefix) for prefix in banned_prefixes):
            _add(violations, exceptions, "object.prefix", name, "banned object prefix")
        matched_prefix = next(
            (
                prefix.rstrip("_")
                for prefix in allowed_prefixes
                if name.startswith(prefix)
            ),
            None,
        )
        if matched_prefix is None:
            _add(
                violations,
                exceptions,
                "object.prefix",
                name,
                f"must start with one of {sorted(allowed_prefixes)}",
            )
        elif not patterns[matched_prefix].match(name):
            _add(
                violations,
                exceptions,
                "object.prefix",
                name,
                f"does not match pattern {patterns[matched_prefix].pattern}",
            )
        if layer == "gold" and matched_prefix is not None and matched_prefix != "mart":
            _add(
                violations,
                exceptions,
                "object.layer",
                name,
                "gold models must use the mart_ prefix",
            )
        if layer == "silver" and matched_prefix == "mart":
            _add(
                violations,
                exceptions,
                "object.layer",
                name,
                "mart models belong under dbt/models/gold/marts/",
            )

        # Metadata contract.
        grain = meta.get("grain")
        if not isinstance(grain, list) or not grain:
            _add(
                violations, exceptions, "metadata.grain", name, "meta.grain is required"
            )
        if name.startswith("fact_"):
            dims = meta.get("required_dimensions")
            if not isinstance(dims, list) or not dims:
                _add(
                    violations,
                    exceptions,
                    "metadata.required_dimensions",
                    name,
                    "fact models require meta.required_dimensions",
                )
        is_symmetric = bool(meta.get("symmetric"))
        if (
            name.startswith(("dim_", "bridge_"))
            and not is_symmetric
            and "id" not in cols
        ):
            _add(
                violations,
                exceptions,
                "metadata.primary_key",
                name,
                "dim/bridge models must declare an id primary key column",
            )
        if (
            name.startswith("mart_")
            and "id" not in cols
            and not meta.get("no_id_reason")
        ):
            _add(
                violations,
                exceptions,
                "metadata.primary_key",
                name,
                "mart without id must declare meta.no_id_reason",
            )
        if meta.get("scd_type") == 2:
            required = {"id", "valid_from", "valid_to", "is_current", "inserted_at"}
            missing = sorted(required - set(cols))
            if missing:
                _add(
                    violations,
                    exceptions,
                    "metadata.scd_columns",
                    name,
                    f"missing SCD columns: {', '.join(missing)}",
                )
            if _entity_key_column(model) is None:
                _add(
                    violations,
                    exceptions,
                    "metadata.scd_columns",
                    name,
                    "missing <entity>_entity_id column",
                )

        # Bridge symbolic companion (same-dimension bridges only).
        if (
            meta.get("bridge")
            and not meta.get("heterogeneous")
            and not meta.get("technical")
            and not meta.get("symmetric")
        ):
            companion = f"{name}_symmetric"
            if companion not in models:
                _add(
                    violations,
                    exceptions,
                    "metadata.symmetric_companion",
                    name,
                    f"bridge requires companion model {companion}",
                )

        # Column rules.
        column_rules = column_patterns.get("key_patterns") or {}
        banned_key_tokens = [
            re.compile(p) for p in column_rules.get("banned_key_tokens", [])
        ]
        banned_measure_groups = column_patterns.get("banned_synonyms") or {}
        banned_measure = [
            (group, re.compile(pattern))
            for group, patterns_list in banned_measure_groups.items()
            for pattern in patterns_list
        ]
        boolean_prefix = re.compile(
            "^("
            + "|".join(column_patterns.get("booleans", {}).get("allowed_prefixes", []))
            + ")"
        )
        scd_banned = (column_patterns.get("scd") or {}).get("banned") or {}
        audit_banned = (column_patterns.get("audit") or {}).get("banned") or []

        for col_name, col in cols.items():
            for pattern in banned_key_tokens:
                if pattern.search(col_name):
                    _add(
                        violations,
                        exceptions,
                        "column.banned_key_token",
                        name,
                        f"matches banned key token {pattern.pattern}",
                        col_name,
                    )
            for group, pattern in banned_measure:
                if pattern.search(col_name):
                    _add(
                        violations,
                        exceptions,
                        "column.banned_measure_synonym",
                        name,
                        f"matches banned {group} synonym {pattern.pattern}",
                        col_name,
                    )
            data_type = str(col.get("data_type") or "").split("(")[0].upper()
            if data_type == "BOOLEAN" and not boolean_prefix.match(col_name):
                _add(
                    violations,
                    exceptions,
                    "column.boolean_prefix",
                    name,
                    "boolean columns must use is_/has_/can_/was_ prefix",
                    col_name,
                )
            if boolean_prefix.match(col_name) and data_type and data_type != "BOOLEAN":
                _add(
                    violations,
                    exceptions,
                    "column.boolean_type",
                    name,
                    f"boolean-prefixed column has type {data_type}",
                    col_name,
                )
            for category, patterns_list in scd_banned.items():
                for raw_pattern in patterns_list:
                    if re.search(raw_pattern, col_name):
                        _add(
                            violations,
                            exceptions,
                            "column.scd_banned",
                            name,
                            f"banned SCD {category} name ({raw_pattern})",
                            col_name,
                        )
            for raw_pattern in audit_banned:
                if re.search(raw_pattern, col_name):
                    _add(
                        violations,
                        exceptions,
                        "column.audit_banned",
                        name,
                        f"banned audit column ({raw_pattern})",
                        col_name,
                    )

        # SCD dual-key references.
        for col_name, col in cols.items():
            for target_name, target_field in _relationship_targets(col):
                if target_name not in scd_dims:
                    continue
                target_entity_key = scd_entity_keys[target_name]
                if target_field == "id":
                    counterpart = (
                        f"{col_name[:-3]}_entity_id"
                        if col_name.endswith("_id")
                        else None
                    )
                    if counterpart is None or counterpart not in cols:
                        _add(
                            violations,
                            exceptions,
                            "scd_reference.dual_key",
                            name,
                            f"{col_name} references {target_name}.id without matching entity key",
                            col_name,
                        )
                    elif (target_name, target_entity_key) not in _relationship_targets(
                        cols[counterpart]
                    ):
                        _add(
                            violations,
                            exceptions,
                            "scd_reference.dual_key",
                            name,
                            f"{col_name} counterpart {counterpart} lacks relationship to "
                            f"{target_name}.{target_entity_key}",
                            col_name,
                        )
                elif target_field == target_entity_key:
                    counterpart = (
                        f"{col_name[:-10]}_id"
                        if col_name.endswith("_entity_id")
                        else None
                    )
                    if counterpart is None or counterpart not in cols:
                        _add(
                            violations,
                            exceptions,
                            "scd_reference.dual_key",
                            name,
                            f"{col_name} references {target_name}.{target_entity_key} "
                            "without matching version key",
                            col_name,
                        )
                    elif (target_name, "id") not in _relationship_targets(
                        cols[counterpart]
                    ):
                        _add(
                            violations,
                            exceptions,
                            "scd_reference.dual_key",
                            name,
                            f"{col_name} counterpart {counterpart} lacks relationship to "
                            f"{target_name}.id",
                            col_name,
                        )
    return violations


def check_project(root: Path = ROOT) -> list[Violation]:
    object_patterns, column_patterns, exceptions = load_contract(root)
    models = load_models(root)
    return check_models(models, object_patterns, column_patterns, exceptions)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--warn-only", action="store_true")
    parser.add_argument("--root", type=Path, default=ROOT)
    args = parser.parse_args(argv)
    violations = check_project(args.root)
    if not violations:
        print("Naming check passed: 0 violations")
        return 0
    for violation in violations:
        print(violation)
    print(f"Naming check: {len(violations)} violation(s)")
    if args.warn_only:
        print("Warn-only mode: not failing the build")
        return 0
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
