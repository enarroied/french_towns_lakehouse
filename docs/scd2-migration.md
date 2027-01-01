# Issue #141 — dbt-owned SCD Type 2 and Gold marts

> **Update (#149):** the architecture was consolidated after this migration:
> all Silver/Gold models now materialize directly into Polaris Iceberg, the
> external `validated` Parquet handoff and `flows_gold` integration loaders were
> retired, and the `dim_geography` spatial compatibility exclusion was removed
> in favour of modern regenerated values. See
> [Issue #149](issue149-architecture-consolidation.md). The historical #141
> validation evidence below remains valid; statements below describing
> `flows_gold` or `external` Parquet reflect the #141 state at that time.

This runbook documents the ownership move of SCD Type 2 history from Python
(`flows_gold/shared/scd2.py`) into dbt Silver, the historical migration, the
validation evidence, and backup/rollback procedures.

## Ownership after #141

| Layer | Owner | Storage |
|-------|-------|---------|
| Silver SCD2 dimensions | dbt (`iceberg_scd2` materialization) | Polaris Iceberg `french_towns.lakehouse.dim_*` |
| Silver current facts/bridges/Type 1 dims | dbt (`external` Parquet) + `flows_gold` loader at #141; retired in #149 → direct Polaris Iceberg | MinIO `validated/` → Polaris `lakehouse` (historical) |
| Gold consumer marts | dbt (`iceberg_table` materialization) | Polaris Iceberg `french_towns.lakehouse.mart_*` |

`flows_gold/shared/scd2.py` and `tests/integration/test_scd2.py` were removed.
`flows_gold` integration flows no longer call `run_scd2`; dbt is the sole writer
of the six historized dimensions (`dim_communes`, `dim_geography`,
`dim_zip_codes`, `dim_neighbour_communes`, `dim_monument`,
`dim_criminality_indicateur`).

### Persistent state and materializations

The dbt DuckDB profile (`dbt/profiles.yml`, target `dev`) attaches the Polaris
Iceberg catalog as `polaris` on every worker connection using secrets defined in
the profile. Two custom materializations live in `dbt/macros/`:

- `iceberg_scd2`: idempotent SCD Type 2 merge into Polaris `lakehouse` tables.
  All DDL/DML uses `auto_begin=False` because the Iceberg REST catalog cannot
  mix table updates with rename/drop requests in one DuckDB transaction.
- `iceberg_table`: full-rebuild Iceberg table used for Gold marts.

A separate `ci` profile target has no MinIO/Polaris attachment and is used by
the GitHub Pages workflow for docs generation only.

### SCD table shape

All six SCD tables follow `naming/01_conventions.md`:

| Column | Rule |
|--------|------|
| `id` | Deterministic version key: `md5(CAST(<entity>_entity_id AS VARCHAR) \|\| '\|' \|\| CAST(valid_from AS VARCHAR))` |
| `<entity>_entity_id` | Stable natural/entity key across versions |
| `valid_from` | DATE, not null |
| `valid_to` | DATE, not null; `9999-12-31` while current |
| `is_current` | BOOLEAN, not null; exactly one current row per entity |
| `inserted_at` | TIMESTAMP WITH TIME ZONE |

Legacy names (`surrogate_key`, `effective_date`, `expiry_date`) are removed.
Natural key aliases are additive where they did not conflict with the new `id`
primary key (per the naming migration guidance).

| Table | Entity key | Notes |
|-------|------------|-------|
| `dim_communes` | `commune_entity_id` | Replaces old natural `id` |
| `dim_geography` | `geography_entity_id` | Retains business alias `commune_id` |
| `dim_zip_codes` | `zip_code_entity_id` | Replaces old natural integer `id` |
| `dim_neighbour_communes` | `neighbour_entity_id` | `parcel_id \| neighbor_id`; keeps both business columns |
| `dim_monument` | `monument_entity_id` | Retains business alias `reference` |
| `dim_criminality_indicateur` | `criminality_indicateur_entity_id` | Retains business alias `indicateur_id` |

SCD invariants are enforced by dbt singular tests in `dbt/tests/`:

- `assert_scd_one_current_per_entity.sql`
- `assert_scd_current_sentinel.sql`
- `assert_scd_unique_valid_from.sql`
- `assert_scd_valid_interval.sql`
- `assert_scd_deterministic_key.sql`

### Merge semantics

Each dbt run compares the current source rows with the current target versions
using a business-attribute hash:

- new entity → insert a current version with `valid_from = CURRENT_DATE`;
- changed version with `valid_from < CURRENT_DATE` → close at `CURRENT_DATE`
  and insert a new current version;
- changed version with `valid_from >= CURRENT_DATE` → update in place (daily
  DATE granularity cannot represent two valid days on one date);
- missing entity → expire current version (closing date is never <=
  `valid_from`).

### Dual FKs in facts

Facts referencing SCD dimensions carry both the version FK (`<dim>_id` →
`dim_*.id`) and the stable entity FK (`<dim>_entity_id` →
`dim_*.<entity>_entity_id`), with not-null and `relationships` tests. The six
commune facts, `fact_criminality`, and `fact_classification_history` were
updated. `fact_income` and `fact_unemployment` contain historical commune codes
that are no longer in the current COG; they keep `commune_entity_id` and have a
NULL `commune_id` version FK for those unmatched rows (documented as narrow
exceptions in `naming/04_exceptions.yml`). No rows were dropped.

### Gold mart

`dbt/models/gold/marts/mart_population_evolution.sql` (Issue #117 candidate) is
materialized as `polaris.lakehouse.mart_population_evolution` from
`fact_population` + current `dim_communes` rows. It has a deterministic `id`,
commune entity/version FKs, population evolution, and department/region ranks.
It is consumed by the report generator (population queries), the visited-towns
dashboard builder, and the visit-all-towns blog query.

## Historical migration

### Backup (verified before changes)

Cold backup directory (kept intact):

```
/home/eric/lakehouse_backups/2026-12-31_issue141_baseline/
├── minio/minio-data.tar          (4.1 GB, sha256 c0a536f1...)
├── postgres/pgdata.tar           (137 MB, sha256 219bf23c...)
├── postgres/{metadata,prefect,polaris_meta}.dump
├── postgres/all_databases.sql
├── inventory/scd_baseline.json   (counts, schemas, business/full row hashes)
├── inventory/other_gold_baseline.json
├── metadata/                     (archive listings, SHA256SUMS)
├── runtime/                      (pre-migration DuckDB view files)
├── migration_validation_dry_run.json
├── migration_validation_apply.json
├── final_validation.json        (post-handoff counts, hashes, dual-FK checks)
└── backup.log
```

Verification performed:

- `sha256sum -c` / recorded checksums for the MinIO and PostgreSQL archives;
- archive listings saved and checked;
- PostgreSQL `metadata` and `polaris_meta` dumps restored into scratch
  databases and row counts compared (265 audit rows, 28 Polaris entities,
  schema version 6);
- Polaris tables readable again after cold restart (including `dim_geography`,
  which had one transient 403 before restart).

### Dry-run and apply

`scripts/migrate_scd_to_dbt.py` defaults to dry-run:

```bash
set -a; source .env; set +a
uv run python scripts/migrate_scd_to_dbt.py          # dry-run in lakehouse_migration
uv run python scripts/migrate_scd_to_dbt.py --apply  # swap into polaris.lakehouse
```

The script:

1. Rebuilds each legacy table into a temporary Polaris namespace with the dbt
   schema, deterministic keys, and normalized intervals.
2. Compares row/current/expired/entity counts, full-row hashes, deterministic
   keys, sentinel values, interval positivity, and uniqueness against the live
   legacy tables **and** the cold-backup baseline JSON.
3. On `--apply`, copies validated tables into `lakehouse`, renames old tables to
   `*__issue141_legacy`, swaps new tables into place, revalidates, and only then
   drops the frozen legacy tables. Any failure rolls swapped tables back.

Dry-run and apply results (both `ok: true`):

| Table | Rows | Current | Expired | Notes |
|-------|-----:|--------:|--------:|-------|
| `dim_communes` | 34,970 | 34,970 | 0 | |
| `dim_geography` | 35,014 | 35,014 | 0 | |
| `dim_zip_codes` | 6,328 | 6,328 | 0 | |
| `dim_neighbour_communes` | 191,786 | 191,786 | 0 | |
| `dim_monument` | 47,797 | 46,714 | 1,083 | 1,083 same-day intervals normalized |
| `dim_criminality_indicateur` | 15 | 15 | 0 | |

The `dim_monument` legacy history contained 1,083 expired rows with
`expiry_date = effective_date = 2026-06-24`. To satisfy `valid_to > valid_from`
without losing rows, their inherited `valid_from` was shifted to `2026-06-23`
while keeping `valid_to = 2026-06-24`; current rows (46,714) kept their original
`valid_from` and all business values/inserted timestamps were preserved.

After migration, running the six dbt SCD models reported `OK 0` changes for all
tables, proving the handoff is idempotent and the target contains the existing
history (no duplicate initial versions).

Note on Iceberg snapshots: the swap recreated the six tables with the new dbt
schema and new Iceberg metadata. All historical rows are preserved in the active
tables, while the legacy Iceberg snapshot IDs/time-travel metadata (including
`dim_monument` snapshots 1–3) remain preserved in the cold MinIO/PostgreSQL
backup rather than in the active Polaris table.

### Known transitional exceptions

- **`dim_geography` spatial drift:** `docs/duckdb-polaris-upgrade.md` records
  sub-ULP differences in `centroid_wkb`, `area_km2`, and `perimeter` between
  the preserved pre-DuckDB-2.0 baseline and fresh spatial recomputation. Those
  three derived columns are listed in `scd_hash_exclude_columns` for this model
  so dbt does not re-version all 35,014 communes for the known numerical drift.
  `geometry_wkb`, identifiers, and all other attributes still trigger SCD
  changes. Remove the exclusion when the separate spatial data-fix decision is
  made.
- **Historical commune codes:** `fact_income` and `fact_unemployment` retain
  historical commune codes absent from current COG. `commune_entity_id` is
  populated and `commune_id` is NULL for those rows; see
  `naming/04_exceptions.yml`.
- **`bridge_monument_communes` reload:** the bridge is a full-reload relation;
  switching from append-only removed 6 stale pairs that were present in Gold
  but not in the validated Silver snapshot (baseline Silver Parquet and current
  Silver both contain 46,809 rows; the extra 6 were old append-only residue).

## Restore / rollback

The cold backup remains untouched. For a full restore to the pre-#141 state:

1. Stop writers: Prefect server, Polaris, MinIO, PostgreSQL.
2. Restore MinIO bind data from `/home/eric/lakehouse_backups/2026-12-31_issue141_baseline/minio/minio-data.tar`
   into `/home/eric/.lakehouse/minio` (preserve ownership/permissions).
3. Restore the PostgreSQL Docker volume `docker_pgdata` from
   `.../postgres/pgdata.tar`, or initialize a fresh volume and restore the three
   logical dumps (`metadata`, `prefect`, `polaris_meta`) from `postgres/*.dump`.
4. Start MinIO, PostgreSQL, Polaris, and the Prefect server; run
   `uv run python setup_polaris.py` only if needed to re-apply catalog RBAC.
5. Check out the pre-#141 commit (`16be866`) or revert the #141 branch changes
   (this restores `flows_gold/shared/scd2.py` and the legacy table consumers).
6. Verify legacy counts against `inventory/scd_baseline.json` (including
   `dim_monument` 47,797 rows with 1,083 expired versions and time travel).

For a code-only rollback after data migration, the legacy Python writer would
target the old column names and cannot run against the new schema; always
restore the cold data backup together with the code rollback.

## Verification commands

```bash
set -a; source .env; set +a
cd dbt && uv run dbt build --profiles-dir .           # models + schema/singular tests
cd .. && uv run pytest
uv run ruff check . && uv run ruff format --check .
uv run ty check
uv run vulture flows_bronze flows_silver --min-confidence 80
```

The one-time migration script expects the legacy table schema and is retained
for audit/reproducibility; once the swap has been applied, validate ownership
and history with dbt tests and the queries in `final_validation.json`.

### Final local verification (#141)

- `dbt build` / final `dbt test`: 0 errors; final test run 242 pass, 41 warn
  (baseline range/not-null notices plus documented historical-commune and
  geography warnings), 283 total; mart model and 14 mart tests pass.
- `pytest`: 292 passed, 1 skipped (existing optional audit integration test).
- `ruff check`, `ruff format --check`, `ty check`, `vulture`: pass.
- `transformation_pipeline` and `integration_pipeline`: pass end-to-end
  (labels integration remains intentionally blocked/logged as in baseline);
  individual cultural-heritage, geography, criminality, demographics, income,
  equipment, unemployment, provenance and calendar flows pass.
- `scripts/build_dbt_docs.sh` (including dbterd star-schema + ER renderer) and
  `CI=true dbt docs generate --empty-catalog --target ci`: pass.
- `final_validation.json`: all six SCD tables match migrated baseline hashes,
  counts, and invariants; all facts carry dual FKs (with documented historical
  NULL version FKs for `fact_income`/`fact_unemployment`); no temporary or
  legacy tables/namespaces remain in Polaris.
- Cold backup checksums re-verified after all work; QField GeoPackage and
  dashboard export Parquet were not modified.
