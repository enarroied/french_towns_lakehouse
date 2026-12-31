# LakeHouse SCD and Mart Materializations

See [root README](../../../README.md) for complete documentation.

## Purpose

This directory holds reference documentation for the dbt-owned Iceberg
materializations and Gold marts. Model SQL lives next to the rest of the dbt
project:

- Silver SCD Type 2 dimensions: `dbt/models/validated/dim/dim_*.sql` with
  `materialized='iceberg_scd2'`
- Silver Type 1 dimensions, facts, and bridges: `dbt/models/validated/` with
  `materialized='external'` (Parquet in `s3://validated`)
- Gold marts: `dbt/models/gold/marts/mart_*.sql` with
  `materialized='iceberg_table'`

## Persistent state

The Iceberg tables in Polaris `french_towns.lakehouse` are the persistent state
for SCD Type 2 history. The dbt DuckDB profile attaches the Polaris catalog on
each worker connection (`dbt/profiles.yml`), so dbt reads and writes the
historized tables directly. External Parquet remains stateless for current
facts, bridges, and Type 1 dimensions.

## SCD Type 2 contract

Each historized dimension carries:

| Column | Meaning |
|--------|---------|
| `id` | Deterministic version key: `md5(<entity_key> \|\| '\|' \|\| valid_from)` |
| `<entity>_entity_id` | Stable natural/entity key across versions |
| `valid_from` | Start of the version's validity (DATE) |
| `valid_to` | End of validity (DATE); `9999-12-31` while current |
| `is_current` | Boolean current-version flag |
| `inserted_at` | Row insertion timestamp |

`dbt/macros/iceberg_scd2.sql` performs an idempotent merge:

- new entity -> insert current version dated `CURRENT_DATE`;
- changed current version from an earlier day -> expire at `CURRENT_DATE` and
  insert a new version;
- changed current version created today -> update it in place (DATE-granularity
  history cannot represent two distinct validity days on the same date);
- entity missing from source -> expire its current version.

The merge runs with `auto_begin=False` because the Iceberg REST catalog cannot
combine table updates with rename/drop requests in one DuckDB transaction.

## Invariants and tests

Singular tests in `dbt/tests/` enforce, for every model listed in the
`scd_models` project variable:

- exactly one current row per entity;
- sentinel `valid_to` iff `is_current`;
- unique `valid_from` per entity;
- `valid_to > valid_from`;
- deterministic `id` formula.

Schema tests in each `*_schema.yml` add uniqueness/not-null/reference checks.
Facts carry dual FKs (`<dim>_id` version FK and `<dim>_entity_id` stable FK).

See [`docs/scd2-migration.md`](../../../docs/scd2-migration.md) for migration,
validation, backup, and rollback procedures.
