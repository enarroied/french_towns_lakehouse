"""Migrate the six legacy Python-owned SCD2 Iceberg tables to the dbt SCD schema.

The legacy tables in Polaris ``lakehouse`` use random ``surrogate_key`` values
and ``effective_date`` / ``expiry_date`` metadata.  This script builds the dbt
naming-contract schema (deterministic ``id``, ``<entity>_entity_id``,
``valid_from`` / ``valid_to``, ``is_current``, ``inserted_at``), preserving all
existing history rows and business values.

Safety:
- Default mode is a dry run: transformed tables are created in a temporary
  Polaris namespace and validated against the live legacy tables.
- ``--apply`` swaps the validated tables into ``polaris.lakehouse`` with a
  rollback path if any post-swap validation fails.
- A cold backup of MinIO and PostgreSQL must exist before running ``--apply``.

Same-day legacy supersessions (currently 1,083 expired ``dim_monument`` rows
where ``expiry_date == effective_date``) cannot satisfy ``valid_to >
valid_from`` with DATE granularity.  Their inherited ``valid_from`` is shifted
back one day (``effective_date - 1 day``) while ``valid_to`` is preserved.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import duckdb


sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from flows_silver.shared.connection import get_duckdb_connection  # noqa: E402


DEFAULT_BASELINE = Path(
    "/home/eric/lakehouse_backups/2026-12-31_issue141_baseline/inventory/scd_baseline.json"
)
DEFAULT_REPORT_DIR = DEFAULT_BASELINE.parents[1]
DEFAULT_WORK_NAMESPACE = "lakehouse_migration"


@dataclass(frozen=True)
class ScdTableSpec:
    """Mapping from a legacy SCD table to the dbt naming contract."""

    name: str
    entity_key: str
    entity_expr: str
    business_columns: tuple[str, ...]
    business_exprs: tuple[str, ...]


TABLE_SPECS: tuple[ScdTableSpec, ...] = (
    ScdTableSpec(
        name="dim_communes",
        entity_key="commune_entity_id",
        entity_expr='t."id"',
        business_columns=(
            "name",
            "name_upper",
            "arrondissement_code",
            "arrondissement_name",
            "department_code",
            "department_name",
            "region_code",
            "region_name",
            "territory_type",
            "flag_corsica",
            "flag_metropole",
            "flag_prefecture",
            "flag_chef_lieu_arrondissement",
            "flag_sous_prefecture",
        ),
        business_exprs=(
            's."name"',
            's."name_upper"',
            's."arrondissement_code"',
            's."arrondissement_name"',
            's."department_code"',
            's."department_name"',
            's."region_code"',
            's."region_name"',
            's."territory_type"',
            's."flag_corsica"',
            's."flag_metropole"',
            's."flag_prefecture"',
            's."flag_chef_lieu_arrondissement"',
            's."flag_sous_prefecture"',
        ),
    ),
    ScdTableSpec(
        name="dim_geography",
        entity_key="geography_entity_id",
        entity_expr='t."commune_id"',
        business_columns=(
            "commune_id",
            "name",
            "department_code",
            "region_code",
            "epci",
            "geometry_wkb",
            "geometry_srid",
            "is_mountain",
            "is_coast",
            "has_estuary",
            "has_lake",
            "altitude_min",
            "altitude_max",
            "altitude_moyenne",
            "is_insular",
            "is_island_commune",
            "centroid_wkb",
            "centroid_srid",
            "area_km2",
            "bbox_xmin",
            "bbox_xmax",
            "bbox_ymin",
            "bbox_ymax",
            "perimeter",
            "is_multipolygon",
            "number_enclaves",
        ),
        business_exprs=tuple(
            f's."{c}"'
            for c in (
                "commune_id",
                "name",
                "department_code",
                "region_code",
                "epci",
                "geometry_wkb",
                "geometry_srid",
                "is_mountain",
                "is_coast",
                "has_estuary",
                "has_lake",
                "altitude_min",
                "altitude_max",
                "altitude_moyenne",
                "is_insular",
                "is_island_commune",
                "centroid_wkb",
                "centroid_srid",
                "area_km2",
                "bbox_xmin",
                "bbox_xmax",
                "bbox_ymin",
                "bbox_ymax",
                "perimeter",
                "is_multipolygon",
                "number_enclaves",
            )
        ),
    ),
    ScdTableSpec(
        name="dim_zip_codes",
        entity_key="zip_code_entity_id",
        entity_expr='t."id"',
        business_columns=(
            "zip_code_char",
            "zip_code_main_department",
            "number_of_communes",
            "number_of_departments",
        ),
        business_exprs=(
            's."zip_code_char"',
            's."zip_code_main_department"',
            's."number_of_communes"',
            's."number_of_departments"',
        ),
    ),
    ScdTableSpec(
        name="dim_neighbour_communes",
        entity_key="neighbour_entity_id",
        entity_expr="""t."parcel_id" || '|' || t."neighbor_id" """,
        business_columns=("parcel_id", "neighbor_id"),
        business_exprs=('s."parcel_id"', 's."neighbor_id"'),
    ),
    ScdTableSpec(
        name="dim_monument",
        entity_key="monument_entity_id",
        entity_expr='t."reference"',
        business_columns=(
            "reference",
            "name",
            "alternative_name",
            "domain",
            "denomination",
            "nature",
            "protection_level",
            "protection_scope",
            "first_protection_date",
            "last_protection_date",
            "legal_status",
            "current_use",
            "century",
            "author",
            "conservation_state",
            "cadastre",
            "lieu_dit",
            "vocable",
            "description",
            "historical",
            "source_url",
            "palissy_url",
            "primary_commune_code",
            "longitude",
            "latitude",
        ),
        business_exprs=tuple(
            f's."{c}"'
            for c in (
                "reference",
                "name",
                "alternative_name",
                "domain",
                "denomination",
                "nature",
                "protection_level",
                "protection_scope",
                "first_protection_date",
                "last_protection_date",
                "legal_status",
                "current_use",
                "century",
                "author",
                "conservation_state",
                "cadastre",
                "lieu_dit",
                "vocable",
                "description",
                "historical",
                "source_url",
                "palissy_url",
                "primary_commune_code",
                "longitude",
                "latitude",
            )
        ),
    ),
    ScdTableSpec(
        name="dim_criminality_indicateur",
        entity_key="criminality_indicateur_entity_id",
        entity_expr='t."indicateur_id"',
        business_columns=(
            "indicateur_id",
            "name_fr",
            "name_en",
            "unite_de_compte_fr",
            "unite_de_compte_en",
        ),
        business_exprs=(
            's."indicateur_id"',
            's."name_fr"',
            's."name_en"',
            's."unite_de_compte_fr"',
            's."unite_de_compte_en"',
        ),
    ),
)


def _projection_sql(spec: ScdTableSpec) -> str:
    """Return the deterministic projection of legacy rows to the dbt schema."""
    business = ",\n        ".join(
        f'{expr} AS "{name}"'
        for name, expr in zip(spec.business_columns, spec.business_exprs, strict=True)
    )
    return f"""
    WITH src AS (
        SELECT
            t.*,
            {spec.entity_expr} AS __entity_key,
            CASE
                WHEN t."expiry_date" <= t."effective_date"
                    THEN CAST(t."effective_date" - INTERVAL 1 DAY AS DATE)
                ELSE t."effective_date"
            END AS __valid_from
        FROM {{legacy_relation}} AS t
    )
    SELECT
        md5(
            CAST(s.__entity_key AS VARCHAR) || '|' ||
            CAST(s.__valid_from AS VARCHAR)
        ) AS id,
        s.__entity_key AS "{spec.entity_key}",
        s.__valid_from AS valid_from,
        s."expiry_date" AS valid_to,
        s."is_current" AS is_current,
        s."inserted_at" AS inserted_at,
        {business}
    FROM src AS s
    """


def build_migration_sql(spec: ScdTableSpec, legacy_relation: str) -> str:
    """Return the CTAS SELECT that transforms one legacy table."""
    return _projection_sql(spec).format(legacy_relation=legacy_relation)


def _hash_sql(select_sql: str, columns: list[str]) -> str:
    """Return a multiset-safe deterministic MD5 hash over selected columns."""
    parts = ", ".join(f'"{c}"' for c in columns)
    return f"""
    SELECT md5(string_agg(row_hash, '' ORDER BY row_hash))
    FROM (
        SELECT md5(CONCAT_WS('|', {parts})) AS row_hash
        FROM ({select_sql}) AS hashed
    )
    """


def _target_columns(spec: ScdTableSpec) -> list[str]:
    return [
        "id",
        spec.entity_key,
        "valid_from",
        "valid_to",
        "is_current",
        "inserted_at",
        *spec.business_columns,
    ]


def _scalar(conn: duckdb.DuckDBPyConnection, sql: str) -> Any:
    row = conn.execute(sql).fetchone()
    return row[0] if row else None


def _validate_table(
    conn: duckdb.DuckDBPyConnection,
    spec: ScdTableSpec,
    legacy_relation: str,
    migrated_relation: str,
    baseline: dict[str, Any] | None,
) -> dict[str, Any]:
    """Validate migrated rows against legacy and SCD invariants."""
    entity = f'"{spec.entity_key}"'
    baseline_entry = (baseline or {}).get(spec.name, {})
    legacy_stats = conn.execute(
        f"""
        SELECT
            count(*),
            count(*) FILTER (WHERE is_current),
            count(*) FILTER (WHERE NOT is_current),
            count(*) FILTER (WHERE expiry_date <= effective_date),
            count(DISTINCT {spec.entity_expr})
        FROM {legacy_relation} AS t
        """
    ).fetchone()
    migrated_stats = conn.execute(
        f"""
        SELECT
            count(*),
            count(*) FILTER (WHERE is_current),
            count(*) FILTER (WHERE NOT is_current),
            count(DISTINCT {entity}),
            count(*) FILTER (WHERE {entity} IS NULL),
            count(*) FILTER (WHERE valid_from IS NULL),
            count(*) FILTER (WHERE valid_to IS NULL),
            count(*) FILTER (WHERE is_current IS NULL),
            count(*) FILTER (WHERE inserted_at IS NULL),
            count(*) FILTER (WHERE id IS NULL),
            count(*) - count(DISTINCT id),
            count(*) FILTER (WHERE is_current AND valid_to <> DATE '9999-12-31'),
            count(*) FILTER (WHERE NOT is_current AND valid_to = DATE '9999-12-31'),
            count(*) FILTER (WHERE valid_to <= valid_from),
            count(*) FILTER (
                WHERE id <> md5(
                    CAST({entity} AS VARCHAR) || '|' || CAST(valid_from AS VARCHAR)
                )
            )
        FROM {migrated_relation}
        """
    ).fetchone()
    bad_current_groups = _scalar(
        conn,
        f"""
        SELECT count(*) FROM (
            SELECT {entity}
            FROM {migrated_relation}
            GROUP BY 1
            HAVING SUM(CASE WHEN is_current THEN 1 ELSE 0 END) <> 1
        )
        """,
    )
    duplicate_valid_from_groups = _scalar(
        conn,
        f"""
        SELECT count(*) FROM (
            SELECT {entity}, valid_from
            FROM {migrated_relation}
            GROUP BY 1, 2
            HAVING count(*) > 1
        )
        """,
    )

    expected_hash = _scalar(
        conn,
        _hash_sql(
            build_migration_sql(spec, legacy_relation),
            _target_columns(spec),
        ),
    )
    actual_hash = _scalar(
        conn,
        _hash_sql(f"SELECT * FROM {migrated_relation}", _target_columns(spec)),
    )
    legacy_columns = [
        row[0]
        for row in conn.execute(f"DESCRIBE SELECT * FROM {legacy_relation}").fetchall()
    ]
    legacy_full_hash = _scalar(
        conn,
        _hash_sql(f"SELECT * FROM {legacy_relation}", legacy_columns),
    )

    errors: list[str] = []
    legacy_rows, legacy_current, legacy_expired, normalized_rows, legacy_entities = (
        legacy_stats
    )
    (
        migrated_rows,
        migrated_current,
        migrated_expired,
        migrated_entities,
        null_entity,
        null_valid_from,
        null_valid_to,
        null_is_current,
        null_inserted_at,
        null_id,
        duplicate_ids,
        bad_sentinel_current,
        bad_sentinel_expired,
        bad_interval,
        bad_deterministic_id,
    ) = migrated_stats

    if migrated_rows != legacy_rows:
        errors.append(f"row count changed: {legacy_rows} -> {migrated_rows}")
    if migrated_current != legacy_current:
        errors.append(f"current count changed: {legacy_current} -> {migrated_current}")
    if migrated_expired != legacy_expired:
        errors.append(f"expired count changed: {legacy_expired} -> {migrated_expired}")
    if migrated_entities != legacy_entities:
        errors.append(
            f"distinct entity count changed: {legacy_entities} -> {migrated_entities}"
        )
    if expected_hash != actual_hash:
        errors.append(
            f"full-row hash mismatch: expected {expected_hash}, got {actual_hash}"
        )
    if baseline_entry:
        stored_rows = baseline_entry.get("stats", {}).get("rows")
        stored_current = baseline_entry.get("stats", {}).get("current_rows")
        stored_expired = baseline_entry.get("stats", {}).get("expired_rows")
        stored_full_hash = baseline_entry.get("full_row_hash")
        if (stored_rows, stored_current, stored_expired) != (
            legacy_rows,
            legacy_current,
            legacy_expired,
        ):
            errors.append(
                "live legacy counts differ from the cold-backup baseline: "
                f"backup={(stored_rows, stored_current, stored_expired)} "
                f"live={(legacy_rows, legacy_current, legacy_expired)}"
            )
        if stored_full_hash != legacy_full_hash:
            errors.append(
                "live legacy full-row hash differs from the cold-backup baseline: "
                f"backup={stored_full_hash} live={legacy_full_hash}"
            )

    for label, value in {
        "null entity_key": null_entity,
        "null valid_from": null_valid_from,
        "null valid_to": null_valid_to,
        "null is_current": null_is_current,
        "null inserted_at": null_inserted_at,
        "null id": null_id,
        "duplicate ids": duplicate_ids,
        "bad current sentinel": bad_sentinel_current,
        "bad expired sentinel": bad_sentinel_expired,
        "non-positive validity interval": bad_interval,
        "non-deterministic ids": bad_deterministic_id,
        "bad current rows per entity": bad_current_groups,
        "duplicate valid_from per entity": duplicate_valid_from_groups,
    }.items():
        if value:
            errors.append(f"{label}: {value}")

    return {
        "table": spec.name,
        "ok": not errors,
        "errors": errors,
        "legacy_rows": legacy_rows,
        "migrated_rows": migrated_rows,
        "current_rows": migrated_current,
        "expired_rows": migrated_expired,
        "distinct_entities": migrated_entities,
        "normalized_same_day_valid_from_rows": normalized_rows,
        "legacy_full_row_hash": legacy_full_hash,
        "expected_full_row_hash": expected_hash,
        "migrated_full_row_hash": actual_hash,
        "baseline_matches_live_legacy": not any(
            e.startswith("live legacy") for e in errors
        ),
        "invariants": {
            "nulls": {
                "entity_key": null_entity,
                "valid_from": null_valid_from,
                "valid_to": null_valid_to,
                "is_current": null_is_current,
                "inserted_at": null_inserted_at,
                "id": null_id,
            },
            "duplicate_ids": duplicate_ids,
            "bad_current_sentinel": bad_sentinel_current,
            "bad_expired_sentinel": bad_sentinel_expired,
            "bad_interval": bad_interval,
            "bad_deterministic_ids": bad_deterministic_id,
            "bad_current_groups": bad_current_groups,
            "duplicate_valid_from_groups": duplicate_valid_from_groups,
        },
    }


def _drop_work_tables(conn: duckdb.DuckDBPyConnection, namespace: str) -> None:
    for spec in TABLE_SPECS:
        conn.execute(f'DROP TABLE IF EXISTS polaris."{namespace}"."{spec.name}"')


def _load_baseline(path: Path) -> dict[str, Any] | None:
    if not path.exists():
        return None
    return json.loads(path.read_text())


def _swap_validated_tables(
    conn: duckdb.DuckDBPyConnection,
    report: dict[str, Any],
    baseline: dict[str, Any] | None,
    work_namespace: str,
) -> None:
    """Copy validated work tables into lakehouse and swap them atomically per table."""
    swapped: list[str] = []
    created_temp: set[str] = set()
    legacy_backed_up: set[str] = set()
    try:
        for spec in TABLE_SPECS:
            new_temp = f'polaris."lakehouse"."{spec.name}__issue141"'
            legacy = f'polaris."lakehouse"."{spec.name}"'
            legacy_backup_name = f"{spec.name}__issue141_legacy"
            legacy_backup = f'polaris."lakehouse"."{legacy_backup_name}"'
            source = f'polaris."{work_namespace}"."{spec.name}"'

            conn.execute(f"DROP TABLE IF EXISTS {new_temp}")
            conn.execute(f"CREATE TABLE {new_temp} AS SELECT * FROM {source}")
            created_temp.add(spec.name)

            conn.execute(f"DROP TABLE IF EXISTS {legacy_backup}")
            conn.execute(f"ALTER TABLE {legacy} RENAME TO {legacy_backup_name}")
            legacy_backed_up.add(spec.name)
            conn.execute(f"ALTER TABLE {new_temp} RENAME TO {spec.name}")
            created_temp.discard(spec.name)
            swapped.append(spec.name)

            post_result = _validate_table(
                conn,
                spec,
                legacy_backup,
                legacy,
                baseline,
            )
            report["tables"][spec.name]["post_swap"] = post_result
            if not post_result["ok"]:
                raise RuntimeError(
                    f"Post-swap validation failed for {spec.name}: "
                    + "; ".join(post_result["errors"])
                )

        # All six swaps validated; now remove frozen legacy tables.
        for spec in TABLE_SPECS:
            legacy_backup = f'polaris."lakehouse"."{spec.name}__issue141_legacy"'
            conn.execute(f"DROP TABLE IF EXISTS {legacy_backup}")
        legacy_backed_up.clear()
        report["swapped"] = True
    except Exception:
        for name in reversed(swapped):
            legacy = f'polaris."lakehouse"."{name}"'
            legacy_backup = f'polaris."lakehouse"."{name}__issue141_legacy"'
            conn.execute(f"DROP TABLE IF EXISTS {legacy}")
            if name in legacy_backed_up:
                conn.execute(f"ALTER TABLE {legacy_backup} RENAME TO {name}")
        for name in created_temp:
            conn.execute(f'DROP TABLE IF EXISTS polaris."lakehouse"."{name}__issue141"')
        raise


def run_migration(
    conn: duckdb.DuckDBPyConnection,
    *,
    apply: bool,
    work_namespace: str,
    baseline_path: Path,
    report_path: Path | None,
) -> dict[str, Any]:
    """Build, validate, and optionally swap all six SCD tables."""
    baseline = _load_baseline(baseline_path)
    report: dict[str, Any] = {
        "mode": "apply" if apply else "dry-run",
        "started_at": dt.datetime.now(dt.UTC).isoformat(),
        "work_namespace": work_namespace,
        "baseline_path": str(baseline_path),
        "tables": {},
    }

    conn.execute(f'CREATE SCHEMA IF NOT EXISTS polaris."{work_namespace}"')
    _drop_work_tables(conn, work_namespace)

    # Build transformed tables and validate before touching lakehouse.
    for spec in TABLE_SPECS:
        legacy_relation = f'polaris."lakehouse"."{spec.name}"'
        migrated_relation = f'polaris."{work_namespace}"."{spec.name}"'
        conn.execute(
            f"CREATE TABLE {migrated_relation} AS "
            f"{build_migration_sql(spec, legacy_relation)}"
        )
        result = _validate_table(
            conn,
            spec,
            legacy_relation,
            migrated_relation,
            baseline,
        )
        report["tables"][spec.name] = result
        if not result["ok"]:
            raise RuntimeError(
                f"Pre-swap validation failed for {spec.name}: "
                + "; ".join(result["errors"])
            )

    if apply:
        _swap_validated_tables(conn, report, baseline, work_namespace)
    else:
        report["swapped"] = False

    _drop_work_tables(conn, work_namespace)
    conn.execute(f'DROP SCHEMA IF EXISTS polaris."{work_namespace}"')

    report["finished_at"] = dt.datetime.now(dt.UTC).isoformat()
    report["ok"] = all(t["ok"] for t in report["tables"].values())
    if report_path:
        report_path.parent.mkdir(parents=True, exist_ok=True)
        report_path.write_text(json.dumps(report, indent=2, default=str))
    return report


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Swap validated tables into polaris.lakehouse (default: dry run).",
    )
    parser.add_argument(
        "--work-namespace",
        default=DEFAULT_WORK_NAMESPACE,
        help="Temporary Polaris namespace for validation tables.",
    )
    parser.add_argument(
        "--baseline",
        type=Path,
        default=DEFAULT_BASELINE,
        help="Path to the cold-backup SCD baseline JSON.",
    )
    parser.add_argument(
        "--report",
        type=Path,
        default=None,
        help="Path for the JSON validation report.",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    report_path = args.report
    if report_path is None:
        mode = "apply" if args.apply else "dry_run"
        report_path = DEFAULT_REPORT_DIR / f"migration_validation_{mode}.json"
    conn = get_duckdb_connection()
    try:
        report = run_migration(
            conn,
            apply=args.apply,
            work_namespace=args.work_namespace,
            baseline_path=args.baseline,
            report_path=report_path,
        )
    finally:
        conn.close()

    for name, result in report["tables"].items():
        status = "OK" if result["ok"] else "FAIL"
        print(
            f"[{status}] {name}: rows={result['migrated_rows']} "
            f"current={result['current_rows']} expired={result['expired_rows']} "
            f"normalized={result['normalized_same_day_valid_from_rows']}"
        )
        for error in result["errors"]:
            print(f"    - {error}")
    print(f"Report: {report_path}")
    if not report["ok"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
