from flows_bronze.shared import get_latest_hashes
from flows_bronze.shared.audit import finalize_run
from flows_bronze.shared.audit import init_run
from flows_bronze.shared.audit import preflight
from flows_bronze.shared.dbt import run_and_test
from flows_bronze.shared.dbt import stage_external_sources
from flows_silver.shared.database import ensure_work_database_exists
from flows_silver.shared.output import handle_outputs
from flows_silver.shared.validation import validate_inputs
from prefect import flow
from prefect import task


MODEL_SELECTOR = "dim_monument bridge_monument_communes dim_commune_monument_stats fact_classification_history"

INPUT_SOURCES = ["monuments_historiques"]


@task
def run_stage_external_sources() -> None:
    stage_external_sources()


@task
def run_models() -> None:
    run_and_test(MODEL_SELECTOR)


@task
def check_skip(input_sources: list[str], known_hashes: dict) -> bool:
    return all(source in known_hashes for source in input_sources)


@flow(name="transformation_current_cultural_heritage")
def transformation_current_cultural_heritage() -> None:
    preflight()
    run_id = init_run(
        domain="cultural_heritage", layer="TRANSFORMATION", technical_type="DBT"
    )

    try:
        ensure_work_database_exists()
        known_hashes = get_latest_hashes()

        if check_skip(INPUT_SOURCES, known_hashes):
            finalize_run(run_id=run_id, status="SUCCESS", number_files=0)
            return

        validate_inputs(source_names=INPUT_SOURCES)
        run_stage_external_sources()
        run_models()
        # dim_monument is a dbt-owned SCD Type 2 Iceberg table; the bridge,
        # aggregate dimension and fact remain validated Parquet outputs.
        handle_outputs(
            model_names=[
                "bridge_monument_communes",
                "dim_commune_monument_stats",
                "fact_classification_history",
            ],
            run_id=run_id,
        )
        finalize_run(run_id=run_id, status="SUCCESS", number_files=3)
    except Exception:
        finalize_run(run_id=run_id, status="FAILED")
        raise


if __name__ == "__main__":
    transformation_current_cultural_heritage()
