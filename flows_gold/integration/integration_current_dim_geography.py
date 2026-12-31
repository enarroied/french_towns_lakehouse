from flows_bronze.shared.audit import finalize_run
from flows_bronze.shared.audit import init_run
from flows_bronze.shared.audit import preflight
from flows_gold.shared.connection import get_duckdb_connection
from flows_gold.shared.fact_loader import append_new_rows
from flows_gold.shared.fact_loader import drop_table_if_exists
from flows_gold.shared.validation import assert_validated_exists
from prefect import flow


# SCD Type 2 dimensions (dim_communes, dim_geography, dim_zip_codes,
# dim_neighbour_communes) are owned and historized by dbt in Silver.
BRIDGE_TABLES = [
    ("bridge_communes_zip_codes", ["commune_entity_id", "zip_code_entity_id"]),
]


@flow(name="integration_current_dim_geography")
def integration_current_dim_geography() -> None:
    preflight()
    run_id = init_run(domain="geography", layer="INTEGRATION", technical_type="ICEBERG")

    try:
        conn = get_duckdb_connection()

        for table_name, nk in BRIDGE_TABLES:
            assert_validated_exists(conn, table_name)
            drop_table_if_exists(conn, table_name)
            append_new_rows(conn, table_name, nk)

        finalize_run(run_id=run_id, status="SUCCESS", number_files=1)
    except Exception:
        finalize_run(run_id=run_id, status="FAILED")
        raise


if __name__ == "__main__":
    integration_current_dim_geography()
