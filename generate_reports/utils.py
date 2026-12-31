import os

import duckdb
from dotenv import find_dotenv
from dotenv import load_dotenv


load_dotenv(find_dotenv())


GOLD_TABLES = [
    "dim_communes",
    "fact_income",
    "mart_population_evolution",
]

SCD_TABLES = {"dim_communes"}


def setup_duckdb_connection() -> duckdb.DuckDBPyConnection:
    """Open a DuckDB connection attached to Polaris with gold views."""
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
    for name in GOLD_TABLES:
        where = " WHERE is_current" if name in SCD_TABLES else ""
        conn.execute(
            f"CREATE OR REPLACE VIEW gold.{name} AS "
            f"SELECT * FROM polaris.lakehouse.{name}{where}"
        )
    return conn
