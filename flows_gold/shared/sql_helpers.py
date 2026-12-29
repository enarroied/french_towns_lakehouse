"""Shared DuckDB SQL helpers for validated-to-lakehouse loaders."""

from __future__ import annotations

import duckdb


SCHEMA = "lakehouse"
VALIDATED_BUCKET = "validated"


def source_relation_sql(table_name: str) -> str:
    """Return the read_parquet expression for a validated source table."""
    return f"read_parquet('s3://{VALIDATED_BUCKET}/{table_name}.parquet')"


def target_relation_name(table_name: str) -> str:
    """Return the fully qualified Polaris target table name."""
    return f"polaris.{SCHEMA}.{table_name}"


def natural_key_join(natural_key: list[str], left_alias: str, right_alias: str) -> str:
    """Build an equality join predicate on natural-key columns."""
    return " AND ".join(
        f"{left_alias}.{column} = {right_alias}.{column}" for column in natural_key
    )


def create_incoming_view(conn: duckdb.DuckDBPyConnection, relation_sql: str) -> None:
    """Create the shared temporary incoming view from a source relation."""
    conn.execute(f"CREATE TEMP VIEW incoming AS SELECT * FROM {relation_sql}")


def drop_incoming_view(conn: duckdb.DuckDBPyConnection) -> None:
    """Drop the shared temporary incoming view if it exists."""
    conn.execute("DROP VIEW IF EXISTS incoming")
