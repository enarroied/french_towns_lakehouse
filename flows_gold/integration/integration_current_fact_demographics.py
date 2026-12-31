from flows_bronze.shared.audit import finalize_run
from flows_bronze.shared.audit import init_run
from flows_bronze.shared.audit import preflight
from flows_gold.shared.connection import get_duckdb_connection
from flows_gold.shared.fact_loader import append_new_rows
from flows_gold.shared.fact_loader import drop_table_if_exists
from flows_gold.shared.validation import assert_validated_exists
from prefect import flow


FACT_TABLES = [
    ("fact_population", ["commune_entity_id", "year"]),
    ("fact_salaries", ["commune_entity_id", "year"]),
]


@flow(name="integration_current_fact_demographics")
def integration_current_fact_demographics() -> None:
    preflight()
    run_id = init_run(
        domain="demographics", layer="INTEGRATION", technical_type="ICEBERG"
    )

    try:
        conn = get_duckdb_connection()

        for table_name, nk in FACT_TABLES:
            assert_validated_exists(conn, table_name)
            drop_table_if_exists(conn, table_name)
            append_new_rows(conn, table_name, nk)

        finalize_run(run_id=run_id, status="SUCCESS", number_files=2)
    except Exception:
        finalize_run(run_id=run_id, status="FAILED")
        raise


if __name__ == "__main__":
    integration_current_fact_demographics()
