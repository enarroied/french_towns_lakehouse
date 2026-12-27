from __future__ import annotations

from typing import NamedTuple

import duckdb
from flows_integration.shared.sql_helpers import SCHEMA
from flows_integration.shared.sql_helpers import VALIDATED_BUCKET
from flows_integration.shared.sql_helpers import create_incoming_view
from flows_integration.shared.sql_helpers import drop_incoming_view
from flows_integration.shared.sql_helpers import natural_key_join
from flows_integration.shared.sql_helpers import source_relation_sql
from flows_integration.shared.sql_helpers import target_relation_name


__all__ = [
    "GEOMETRY_TYPES",
    "SCHEMA",
    "SCD_METADATA_COLS",
    "VALIDATED_BUCKET",
    "run_scd2",
    "run_scd2_from_source",
]

SCD_METADATA_COLS = {
    "surrogate_key",
    "effective_date",
    "expiry_date",
    "is_current",
    "inserted_at",
}
GEOMETRY_TYPES = {"GEOMETRY"}

SCD_METADATA_SELECTS = [
    "gen_random_uuid()::VARCHAR AS surrogate_key",
    "CURRENT_DATE AS effective_date",
    "DATE '9999-12-31' AS expiry_date",
    "true AS is_current",
    "now() AS inserted_at",
]


class ColumnMapping(NamedTuple):
    """SQL expressions derived from the raw incoming column list."""

    plain: list[tuple[str, str]]
    select_no_pref: list[str]
    select_pref: list[str]
    all_business: list[str]
    inc_hash_exprs: list[str]
    existing_hash_exprs: list[str]


def _parquet_columns(
    conn: duckdb.DuckDBPyConnection, table_name: str
) -> list[tuple[str, str]]:
    result = conn.execute(
        f"DESCRIBE SELECT * FROM {source_relation_sql(table_name)}"
    ).fetchall()
    return [(row[0], row[1].split("(")[0].strip()) for row in result]


def _map_columns(raw: list[tuple[str, str]]) -> ColumnMapping:
    plain: list[tuple[str, str]] = []
    select_no_pref: list[str] = []
    select_pref: list[str] = []
    all_business: list[str] = []
    inc_hash_exprs: list[str] = []
    existing_hash_exprs: list[str] = []

    for name, typ in raw:
        if typ in GEOMETRY_TYPES:
            plain.append((f"{name}_wkb", "BINARY"))
            plain.append((f"{name}_srid", "INTEGER"))
            select_no_pref.append(f"ST_AsWKB({name}) AS {name}_wkb")
            select_no_pref.append(f"4326 AS {name}_srid")
            select_pref.append(f"ST_AsWKB(inc.{name}) AS {name}_wkb")
            select_pref.append(f"4326 AS {name}_srid")
            all_business.append(f"{name}_wkb")
            all_business.append(f"{name}_srid")
            inc_hash_exprs.append(f"ST_AsWKB(inc.{name})::VARCHAR")
            existing_hash_exprs.append(f"CAST(existing.{name}_wkb AS VARCHAR)")
        else:
            plain.append((name, typ))
            select_no_pref.append(name)
            select_pref.append(f"inc.{name}")
            all_business.append(name)
            inc_hash_exprs.append(f"inc.{name}::VARCHAR")
            existing_hash_exprs.append(f"CAST(existing.{name} AS VARCHAR)")

    return ColumnMapping(
        plain=plain,
        select_no_pref=select_no_pref,
        select_pref=select_pref,
        all_business=all_business,
        inc_hash_exprs=inc_hash_exprs,
        existing_hash_exprs=existing_hash_exprs,
    )


def _create_target_table(
    conn: duckdb.DuckDBPyConnection,
    full_name: str,
    mapping: ColumnMapping,
) -> None:
    select_columns = [*SCD_METADATA_SELECTS, *mapping.select_no_pref]
    conn.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {full_name} AS
        SELECT
            {", ".join(select_columns)}
        FROM incoming
        WHERE false
    """
    )


def _expire_missing_keys(
    conn: duckdb.DuckDBPyConnection,
    full_name: str,
    natural_key: list[str],
) -> None:
    missing_condition = " OR ".join(
        f"existing.{key} NOT IN (SELECT {key} FROM incoming)" for key in natural_key
    )
    conn.execute(
        f"""
        UPDATE {full_name} AS existing
        SET
            is_current  = false,
            expiry_date = CURRENT_DATE
        WHERE existing.is_current = true
          AND ({missing_condition})
    """
    )


def _expire_changed_keys(
    conn: duckdb.DuckDBPyConnection,
    full_name: str,
    natural_key: list[str],
    mapping: ColumnMapping,
) -> None:
    join_condition = natural_key_join(natural_key, "existing", "inc")
    incoming_hash = f"md5(CONCAT_WS('|', {', '.join(mapping.inc_hash_exprs)}))"
    existing_hash = f"md5(CONCAT_WS('|', {', '.join(mapping.existing_hash_exprs)}))"
    conn.execute(
        f"""
        UPDATE {full_name} AS existing
        SET
            is_current  = false,
            expiry_date = CURRENT_DATE
        WHERE existing.is_current = true
          AND EXISTS (
              SELECT 1 FROM incoming inc
              WHERE {join_condition}
                AND {incoming_hash} != {existing_hash}
          )
    """
    )


def _insert_new_versions(
    conn: duckdb.DuckDBPyConnection,
    full_name: str,
    natural_key: list[str],
    mapping: ColumnMapping,
) -> None:
    nk_join = natural_key_join(natural_key, "inc", "cur")
    select_columns = [*SCD_METADATA_SELECTS, *mapping.select_pref]
    conn.execute(
        f"""
        INSERT INTO {full_name}
        SELECT
            {", ".join(select_columns)}
        FROM incoming inc
        WHERE NOT EXISTS (
            SELECT 1 FROM {full_name} cur
            WHERE cur.is_current = true AND {nk_join}
        )
    """
    )


def _count_new_versions(
    conn: duckdb.DuckDBPyConnection,
    full_name: str,
    natural_key: list[str],
) -> int:
    nk_join = natural_key_join(natural_key, "inc", "cur")
    return conn.execute(
        f"""
        SELECT COUNT(*) FROM incoming inc
        WHERE NOT EXISTS (
            SELECT 1 FROM {full_name} cur
            WHERE cur.is_current = true AND {nk_join}
        )
    """
    ).fetchone()[0]


def _apply_scd2(
    conn: duckdb.DuckDBPyConnection,
    full_name: str,
    mapping: ColumnMapping,
    natural_key: list[str],
) -> int:
    _create_target_table(conn, full_name, mapping)
    _expire_missing_keys(conn, full_name, natural_key)
    _expire_changed_keys(conn, full_name, natural_key, mapping)
    inserted = _count_new_versions(conn, full_name, natural_key)
    _insert_new_versions(conn, full_name, natural_key, mapping)
    return inserted


def run_scd2_from_source(
    conn: duckdb.DuckDBPyConnection,
    source_relation: str,
    full_name: str,
    raw_columns: list[tuple[str, str]],
    natural_key: list[str],
) -> int:
    """Apply SCD2 merge from an arbitrary SQL source relation (used by tests)."""
    mapping = _map_columns(raw_columns)
    create_incoming_view(conn, source_relation)
    try:
        return _apply_scd2(conn, full_name, mapping, natural_key)
    finally:
        drop_incoming_view(conn)


def run_scd2(
    conn: duckdb.DuckDBPyConnection,
    table_name: str,
    natural_key: list[str],
) -> int:
    raw_cols = _parquet_columns(conn, table_name)
    return run_scd2_from_source(
        conn,
        source_relation_sql(table_name),
        target_relation_name(table_name),
        raw_cols,
        natural_key,
    )
