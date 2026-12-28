from flows_bronze.shared.audit import finalize_run
from flows_bronze.shared.audit import init_run
from flows_bronze.shared.audit import preflight
from flows_gold.shared.connection import get_duckdb_connection
from flows_gold.shared.fact_loader import append_new_rows
from flows_gold.shared.fact_loader import drop_table_if_exists
from flows_gold.shared.scd2 import run_scd2
from flows_gold.shared.validation import assert_validated_exists
from prefect import flow


DIM_TABLES = [
    ("dim_criminality_indicateur", ["indicateur_id"]),
]

FACT_TABLES = [
    ("fact_criminality", ["commune_id", "annee", "indicateur_id"]),
]


@flow(name="integration_current_criminality")
def integration_current_criminality() -> None:
    preflight()
    run_id = init_run(
        domain="public_safety", layer="INTEGRATION", technical_type="ICEBERG"
    )

    try:
        conn = get_duckdb_connection()

        for table_name, nk in DIM_TABLES:
            assert_validated_exists(conn, table_name)
            run_scd2(conn, table_name, nk)

        for table_name, nk in FACT_TABLES:
            assert_validated_exists(conn, table_name)
            drop_table_if_exists(conn, table_name)
            append_new_rows(conn, table_name, nk)

        finalize_run(run_id=run_id, status="SUCCESS", number_files=2)
    except Exception:
        finalize_run(run_id=run_id, status="FAILED")
        raise


if __name__ == "__main__":
    integration_current_criminality()
