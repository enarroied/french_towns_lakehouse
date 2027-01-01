"""SQL utility for lakehouse queries from blog posts."""

import os
from functools import cache

import duckdb
import pandas as pd
import polars as pl
from dotenv import find_dotenv
from dotenv import load_dotenv


load_dotenv(find_dotenv())

# SCD Type 2 conformed tables: the `gold` local view exposes current rows,
# mirroring the previous one-row-per-entity semantics of the old Gold tables.
SCD_TABLES = {
    "dim_communes",
    "dim_geography",
    "dim_zip_codes",
    "bridge_neighbour_communes",
    "dim_monument",
    "dim_criminality_indicateur",
}

GOLD_TABLES = [
    "dim_communes",
    "dim_geography",
    "dim_zip_codes",
    "bridge_communes_zip_codes",
    "fact_population",
    "fact_salaries",
    "bridge_neighbour_communes",
    "bridge_neighbour_communes_symmetric",
    "fact_equipment",
    "dim_equipment",
    "dim_source",
    "dim_calendar",
    "bridge_source_links",
    "fact_unemployment",
    "dim_criminality_indicateur",
    "fact_criminality",
    "dim_monument",
    "bridge_monument_communes",
    "mart_commune_monument_stats",
    "fact_classification_history",
    "fact_income",
    "mart_population_evolution",
]


@cache
def _connect() -> duckdb.DuckDBPyConnection:
    conn = duckdb.connect()
    conn.execute("LOAD iceberg;")
    conn.execute(f"""
        CREATE SECRET polaris_secret (
            TYPE iceberg,
            CLIENT_ID '{os.environ["POLARIS_CLIENT_ID"]}',
            CLIENT_SECRET '{os.environ["POLARIS_CLIENT_SECRET"]}',
            URI 'http://localhost:8181/api/catalog'
        )
    """)
    conn.execute("""
        ATTACH 'french_towns' AS polaris (
            TYPE iceberg,
            URI 'http://localhost:8181/api/catalog',
            SECRET 'polaris_secret'
        )
    """)
    conn.execute("CREATE SCHEMA IF NOT EXISTS gold;")
    for tbl in GOLD_TABLES:
        where = " WHERE is_current" if tbl in SCD_TABLES else ""
        conn.execute(
            f"CREATE OR REPLACE VIEW gold.{tbl} AS "
            f"SELECT * FROM polaris.lakehouse.{tbl}{where}"
        )
    return conn


def sql_to_df(
    query: str,
    params: list | None = None,
    *,
    dataframe_type: str = "polars",
) -> pl.DataFrame | pd.DataFrame:
    """Execute a query against the lakehouse and return a DataFrame.

    Parameters
    ----------
    query : str
        SQL query string.
    params : list | None, optional
        Query parameters for parameterized queries.
    dataframe_type : str, default ``"polars"``
        One of ``"polars"`` or ``"pandas"``.

    Returns
    -------
    pl.DataFrame or pd.DataFrame
    """
    res = _connect().sql(query, params=params or [])
    if dataframe_type == "polars":
        return pl.from_arrow(res.to_arrow_table())
    if dataframe_type == "pandas":
        return res.df()
    msg = f"dataframe_type must be 'polars' or 'pandas', got '{dataframe_type}'"
    raise ValueError(msg)
