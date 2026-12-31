# Integration Pipelines

Integration pipelines move validated Silver outputs into the Polaris/Iceberg
serving namespace where dbt does not write them directly.

## Responsibilities

- **Idempotent:** Running a pipeline multiple times produces the same result.
- **No rejections at this stage:** All data quality checks happen in the validation stage.
- **SCD Type 2 dimensions are dbt-owned:** the six historized dimensions
  (`dim_communes`, `dim_geography`, `dim_zip_codes`, `dim_neighbour_communes`,
  `dim_monument`, `dim_criminality_indicateur`) are built directly in Polaris by
  dbt Silver models (`materialized='iceberg_scd2'`). `flows_gold` no longer runs
  `run_scd2` or writes those tables.
- **Facts, bridges, Type 1 dimensions and aggregates:** loaded from validated
  Parquet with full reload (`drop_table_if_exists` + append-new-rows) at their
  declared grain. Facts referencing SCD dimensions carry both the version FK
  (`<dim>_id`) and stable entity FK (`<dim>_entity_id`).

## Pipeline Naming Convention

Integration pipelines follow the naming pattern:
```
{functionality}_{timing}_{subject_type}_{domain}
```

Examples:
- `integration_current_dim_geography` — integrate current geography bridges
- `integration_current_fact_demographics` — integrate current demographics facts
- `integration_current_cultural_heritage` — integrate heritage facts/bridge/stats

## Implemented

| Flow | Tables | Strategy |
|------|--------|----------|
| `integration_current_dim_geography` | `bridge_communes_zip_codes` | Full reload |
| `integration_current_fact_demographics` | `fact_population`, `fact_salaries` | Full reload |
| `integration_current_fact_income` | `fact_income` | Full reload |
| `integration_current_fact_unemployment` | `fact_unemployment` | Full reload |
| `integration_current_fact_equipment` | `fact_equipment`, `dim_equipment` | Full reload / append |
| `integration_current_criminality` | `fact_criminality` | Full reload |
| `integration_current_cultural_heritage` | `bridge_monument_communes`, `fact_classification_history`, `dim_commune_monument_stats` | Full reload |
| `integration_current_dim_calendar` | `dim_calendar` | Full reload |
| `integration_current_source_provenance` | `dim_source`, `bridge_source_links` | Full reload |
| `integration_current_labels` | `dim_labels`, `fact_labels` | **Blocked** (pending transformation layer) |

SCD dimensions themselves are built by dbt flows in `flows_silver`:

- `dim_communes`, `dim_geography`, `dim_zip_codes`, `dim_neighbour_communes`,
  `dim_monument`, `dim_criminality_indicateur`.

## Querying the Lakehouse

Once Polaris is running and the dbt/integration flows have run, query the
Iceberg tables from DuckDB:

```sql
INSTALL iceberg;
LOAD iceberg;
INSTALL httpfs;
LOAD httpfs;

CREATE SECRET minio_secret (
    TYPE s3,
    KEY_ID '...',
    SECRET '...',
    ENDPOINT 'localhost:19000',
    REGION 'us-east-1',
    USE_SSL false,
    URL_STYLE 'path'
);

CREATE SECRET polaris_secret (
    TYPE iceberg,
    CLIENT_ID 'your_client_id',
    CLIENT_SECRET 'your_client_secret'
);

ATTACH 'french_towns' AS polaris (
    TYPE iceberg,
    URI 'http://localhost:8181/api/catalog',
    SECRET 'polaris_secret'
);

SHOW TABLES IN polaris.lakehouse;

SELECT * FROM polaris.lakehouse.dim_communes WHERE is_current LIMIT 10;

SELECT *
FROM polaris.lakehouse.mart_population_evolution
WHERE commune_entity_id = '75056'
ORDER BY year;
```

## Failure Handling

Integration pipelines are **strict**: before writing to the LakeHouse, an
integration pipeline asserts that the validated layer is in an expected state
(non-empty and within acceptable freshness window). If upstream validation
failed or was skipped, the integration pipeline refuses to run and records the
blockage in the audit table.
