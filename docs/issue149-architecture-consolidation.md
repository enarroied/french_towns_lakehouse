# Issue #149 — Polaris/Iceberg consolidation and modern regeneration

This runbook records the consolidation that followed #141: moving every
dbt-managed table directly into Polaris/Iceberg, retiring the external
`validated` Parquet pipeline and `flows_gold` loaders, and removing legacy
engine-compatibility shims in favour of modern DuckDB 2.x conventions.

## Decisions

- **Single storage architecture:** all dbt models materialize directly into
  `polaris.lakehouse` as Apache Iceberg tables; MinIO remains the physical data
  and metadata store under the `lakehouse` bucket.
- **Single Polaris namespace:** keep `lakehouse`; Silver/Gold separation is
  represented by the dbt model folders (`models/silver`, `models/gold/marts`)
  and object prefixes (`dim_`/`fact_`/`bridge_` vs `mart_`).
- **Folder layout:** `dbt/models/validated` → `dbt/models/silver`
  (`dim/`, `fact/`, `bridge/`); Gold stays under `dbt/models/gold/marts/`; the
  obsolete `dbt/models/lakehouse` README scaffold was removed. Model object
  names were left unchanged for #100 naming work.
- **Materializations:**
  - `iceberg_scd2` for the six SCD dimensions;
  - `iceberg_table` for facts, bridges, Type 1 dimensions, and Gold marts.
  - dbt project defaults: `+database: polaris`, `+schema: lakehouse`,
    `+materialized: iceberg_table`.
  - `iceberg_table` adds the canonical `inserted_at` timestamp on full rebuild.
- **Retired pipeline:** `flows_gold` integration loaders, `flows/integration_pipeline.py`,
  `flows_silver/shared/output.py`, the validated-Parquet upload archive step,
  and integration Prefect deployments were removed. `flows_gold/shared/connection.py`
  moved to `flows_silver/shared/connection.py`.
- **Legacy compatibility removed:** `legacy_decimal_18_3` deleted; modern
  explicit `DECIMAL(18,3)` casts used in `fact_unemployment`; modern `ROUND`
  used in `fact_criminality`; `ROUND_EVEN` removal in `fact_income`;
  `geometry_always_xy: true` adopted in dbt; `dim_geography` re-baselined to a
  fresh single current version per commune. The repeated arrondissement →
  commune mapping was centralized in `dbt/macros/map_commune_code.sql`.
- **`dim_commune_monument_stats`** remains temporarily under Silver for now;
  it is planned to move/rename to Gold mart `mart_commune_monument_stats` in
  #100.
- **`dim_labels`** now materializes as an empty Iceberg placeholder table until
  the labels transformation is implemented.

## Backup

Fresh cold backup before any data changes:

```
/home/eric/lakehouse_backups/2027-01-01_issue149_baseline/
├── minio/minio-data.tar          (sha256 1b3b8ef9…52e6f)
├── postgres/pgdata.tar           (sha256 c252db3b…8d2d)
├── postgres/{metadata,prefect,polaris_meta}.dump
├── postgres/all_databases.sql
├── inventory/polaris_baseline.json
├── inventory/validated_baseline.json
├── inventory/polaris_after_issue149.json
└── checksums / logs
```

The PostgreSQL dumps were restored into scratch databases to verify readability
(`metadata` audit rows, `polaris_meta` entities and schema version 6).

## Validation summary

All existing table row counts were preserved; no rows were dropped. The 21
pre-existing Polaris tables plus the new empty `dim_labels` table (22 total)
are all dbt-owned Iceberg tables in `polaris.lakehouse`.

- **15 tables unchanged** in schema and business hash (excluding
  `inserted_at`): the Bridges, `dim_communes`, `dim_zip_codes`,
  `dim_neighbour_communes`, `dim_monument`, `dim_criminality_indicateur`,
  `dim_calendar`, `dim_source`, `dim_commune_monument_stats`,
  `fact_population`, `fact_salaries`, `fact_classification_history`, and
  `mart_population_evolution`.
- **`dim_equipment`**: new Polaris table now matches the Silver validated
  source exactly; the old Gold table had stale append-only residue.
- **`dim_geography`**: rebuilt as one current version (`2027-01-01`) with
  modern DuckDB spatial semantics (`geometry_always_xy=true`, correct CRS axis
  order). Geometry WKB is identical for all 35,014 communes; centroid changed
  for 34,231, area for 34,595 (e.g. Paris 268.37 → 105.43 km²; the old value
  came from axis-swapped projection), perimeter differed at sub-ULP precision
  for 2,733 rows. All SCD invariants pass (35,014 rows, 35,014 current).
- **`fact_income`**: `nb_persons` differs by ±1 on 28,697 rows after removing
  the `ROUND_EVEN` compatibility expression and using modern INTEGER casting.
- **`fact_unemployment`**: modern explicit DECIMAL(18,3) conversion changed
  1–8 rows per unemployment count column by 0.001, with derived rate changes
  up to 0.008.
- **`fact_criminality`**: `nombre`, `insee_pop`, `insee_log` are now BIGINT
  instead of DOUBLE with identical values; `taux_pour_mille` unchanged;
  `complement_info_taux` changed for 43 rows by up to 0.01 after modern ROUND.
- **`fact_equipment`**: `count` is now BIGINT instead of DOUBLE; values are
  identical.
- **`dim_labels`**: new empty placeholder Iceberg table (0 rows).
- All non-SCD tables now carry `inserted_at` from the materialization; full
  rebuilds reset it as expected.

Final verification passed: `dbt build` (265 PASS, 40 WARN, 0 ERROR), `pytest`
(278 passed, 1 skipped), ruff check/format, ty, vulture, headless dbt docs
generation, and the rendered Technical Notes site.

## Restore / rollback

The `2027-01-01_issue149_baseline` cold backup remains untouched. A full restore
follows the same procedure as `docs/scd2-migration.md`: stop Prefect/Polaris/
MinIO/PostgreSQL, restore the MinIO tar into `~/.lakehouse/minio`, restore the
PostgreSQL volume or logical dumps, restart services, re-run Polaris bootstrap
only if needed, then check out the pre-#149 commit (`4001fd5`) and verify against
`inventory/polaris_baseline.json`.

The legacy `validated` Parquet bucket objects were not deleted; they remain as a
historical archive in MinIO and in the backup tar. The new pipeline never writes
them.

## Verification commands

```bash
set -a; source .env; set +a
cd dbt && uv run dbt build --profiles-dir .
cd .. && uv run pytest
uv run ruff check . && uv run ruff format --check .
uv run ty check
uv run vulture flows_bronze flows_silver --min-confidence 80
```
