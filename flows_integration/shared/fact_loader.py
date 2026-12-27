from __future__ import annotations

import duckdb
from flows_integration.shared.sql_helpers import SCHEMA
from flows_integration.shared.sql_helpers import VALIDATED_BUCKET
from flows_integration.shared.sql_helpers import create_incoming_view
from flows_integration.shared.sql_helpers import drop_incoming_view
from flows_integration.shared.sql_helpers import natural_key_join
from flows_integration.shared.sql_helpers import source_relation_sql
from flows_integration.shared.sql_helpers import target_relation_name


__all__ = [
    "SCHEMA",
    "VALIDATED_BUCKET",
    "append_new_rows",
    "append_new_rows_from_source",
    "drop_table_if_exists",
]


def drop_table_if_exists(conn: duckdb.DuckDBPyConnection, table_name: str) -> None:
    """Drop an Iceberg table in Polaris if it exists (for schema migration)."""
    full_name = target_relation_name(table_name)
    conn.execute(f"DROP TABLE IF EXISTS {full_name}")


def _append_from_incoming(
    conn: duckdb.DuckDBPyConnection,
    full_name: str,
    natural_key: list[str],
) -> int:
    conn.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {full_name} AS
        SELECT now() AS inserted_at, incoming.* FROM incoming WHERE false
    """
    )

    nk_join = natural_key_join(natural_key, "inc", "existing")

    inserted = conn.execute(
        f"""
        SELECT COUNT(*) FROM incoming inc
        WHERE NOT EXISTS (
            SELECT 1 FROM {full_name} existing
            WHERE {nk_join}
        )
    """
    ).fetchone()[0]

    conn.execute(
        f"""
        INSERT INTO {full_name}
        SELECT now() AS inserted_at, inc.*
        FROM incoming inc
        WHERE NOT EXISTS (
            SELECT 1 FROM {full_name} existing
            WHERE {nk_join}
        )
    """
    )

    return inserted


def append_new_rows_from_source(
    conn: duckdb.DuckDBPyConnection,
    source_relation: str,
    full_name: str,
    natural_key: list[str],
) -> int:
    """Append unseen rows from an arbitrary SQL source relation (used by tests)."""
    create_incoming_view(conn, source_relation)
    try:
        return _append_from_incoming(conn, full_name, natural_key)
    finally:
        drop_incoming_view(conn)


def append_new_rows(
    conn: duckdb.DuckDBPyConnection,
    table_name: str,
    natural_key: list[str],
) -> int:
    return append_new_rows_from_source(
        conn,
        source_relation_sql(table_name),
        target_relation_name(table_name),
        natural_key,
    )
