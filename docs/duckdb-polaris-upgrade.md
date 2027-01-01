# DuckDB 2.x and Apache Polaris upgrade runbook

> **Note (Issue #141):** the six SCD dimensions were migrated to the dbt-owned
> schema and recreated in Polaris; legacy `dim_monument` Iceberg snapshots 1–3
> remain preserved only in the cold backup
> (`/home/eric/lakehouse_backups/2026-12-31_issue141_baseline/`). See
> [SCD2 migration & rollback](scd2-migration.md) for the current table layout
> and active history.

> **Update (#149):** the compatibility shims from #143 (`legacy_decimal_18_3`,
> legacy rounding, and `geometry_always_xy: false`) have been removed and the
> affected outputs regenerated with modern DuckDB 2.x semantics; see
> [Issue #149](issue149-architecture-consolidation.md). The #143 upgrade history
> below is kept as the record of that verification step.

This runbook documents the Issue #143 upgrade from:

- DuckDB `1.5.6` to `2.0.1`
- Apache Polaris `latest` (1.4.1) to pinned `1.10.0`

It also documents the one-time repair for the legacy `dim_monument` delete
manifest written by an older DuckDB version.

## Prerequisites

- Keep the previous backups in
  `/home/eric/lakehouse_backups/2026-12-27_issue102_baseline/` intact.
- Take a fresh cold backup before changing Polaris metadata or MinIO objects:
  - `~/.lakehouse/minio` archive
  - Docker PostgreSQL `pgdata` archive
  - logical `pg_dump` of `polaris_meta`
  - host PostgreSQL `metadata` / `prefect` dumps
  - original `dim_monument` manifest file
- Verify the backup by restoring MinIO and PostgreSQL into temporary
  containers and comparing counts/sizes before applying any change.

## 1. Polaris JDBC schema migration (v4 → v6)

Polaris 1.9+ enforces an exact JDBC schema version and does not run migrations
automatically. With Polaris stopped, apply `scripts/migrate_polaris_schema_v4_to_v6.sql`
to `polaris_meta` (shown below for reference):

```sql
BEGIN;
-- v4 -> v5
DROP TABLE IF EXISTS polaris_schema.idempotency_records;
ALTER TABLE polaris_schema.events ALTER COLUMN catalog_id DROP NOT NULL;
UPDATE polaris_schema.events SET catalog_id = NULL WHERE catalog_id = '__realm__';
UPDATE polaris_schema.version SET version_value = 5 WHERE version_key = 'version';
-- v5 -> v6
DROP INDEX IF EXISTS polaris_schema.idx_locations;
CREATE INDEX idx_locations ON polaris_schema.entities USING btree
    (realm_id, catalog_id, location_without_scheme)
    WHERE location_without_scheme IS NOT NULL;
UPDATE polaris_schema.version SET version_value = 6 WHERE version_key = 'version';
COMMIT;
```

Verify:

- `polaris_schema.version` is `6`
- `polaris_schema.events.catalog_id` is nullable
- `polaris_schema.idx_locations` uses `catalog_id`
- existing catalog/entity/grant counts are unchanged

Then pin and start Polaris:

```yaml
# docker/docker-compose-polaris.yml
image: apache/polaris:1.10.0
```

Run `uv run python setup_polaris.py` after startup to verify catalog metadata
and RBAC are intact and the bootstrap remains idempotent.

## 2. Legacy `dim_monument` manifest repair

An older DuckDB writer produced one DELETE manifest whose Avro header says
`content=data`, while its manifest-list descriptor correctly says
`content=1` (DELETE):

```text
s3://lakehouse/lakehouse/dim_monument/metadata/d7aceb0a-3171-43b3-b606-d7347e8a1ef5-m0.avro
```

DuckDB 2.0.1 validates the header against the descriptor and rejects the
table. `scripts/repair_iceberg_manifest_header.py` repairs only the Avro OCF
header metadata:

- changes `content` from `data` to `deletes`
- preserves the exact 3460-byte file length, manifest-list descriptor, all
  records, sync marker, snapshot IDs and time-travel history
- runs as a dry-run unless `--apply` is passed

```bash
set -a; source .env; set +a
uv run python scripts/repair_iceberg_manifest_header.py
uv run python scripts/repair_iceberg_manifest_header.py --apply
```

Verify with DuckDB 2.0.1 that `polaris.lakehouse.dim_monument` returns 47,797
rows and snapshots 1–3 remain queryable.

Rollback: upload the original manifest bytes saved in the backup directory to
the same MinIO key and verify the original SHA-256.

## 3. Workspace upgrade to DuckDB 2.0.1

The workspace member manifests (`pyproject.toml`, `flows_silver/pyproject.toml`,
`flows_gold/pyproject.toml`, `blog/pyproject.toml`,
`generate_reports/pyproject.toml`) require `duckdb>=2.0.1,<3`.

```bash
uv lock
uv lock --check
uv sync
```

The locked `duckdb==2.0.1` uses the Python 3.12 ABI3 manylinux wheel on
Python 3.14.

## 4. Local query tooling (DuckDB CLI and DBeaver)

- `scripts/refresh_lakehouse_views.sh` calls the system `duckdb` CLI. Upgrade
  `~/.local/bin/duckdb` to 2.0.1 as well, after backing up the old binary and
  `~/Documents/lakehouse.duckdb`.
- Refresh and smoke-test the views:
  ```bash
  set -a; source .env; set +a
  bash scripts/refresh_lakehouse_views.sh
  duckdb ~/Documents/lakehouse.duckdb -c \
    "SELECT count(*) FROM gold.dim_monument; SELECT count(*) FROM silver.dim_monument;"
  ```
- DBeaver uses its own DuckDB JDBC driver, independent of the system CLI.
  Update the DuckDB driver in DBeaver's Driver Manager to 2.0.1 and refresh
  the connection to `~/Documents/lakehouse.duckdb`.

## 5. Verification checklist

- `uv lock --check`, ruff, ty, vulture, pytest pass
- `dbt debug` and `dbt test` pass with DuckDB 2.0.1
  - `dbt/profiles.yml` sets `settings.geometry_always_xy: false` per connection to preserve the pre-2.0 spatial axis-order behavior used by the baseline. The previous `on-run-start` hook did not affect dbt worker connections.
- All 10 transformation and 10 integration flows pass
- All 20 Gold tables have unchanged row counts and deterministic business hashes
  (excluding the previously approved #102 baseline differences)
- `dim_monument` snapshots 1–3 and time travel queries work
- Polaris 1.10.0 preserves metadata after a container restart

## Known numerical note (spatial extension)

DuckDB 2.0.1 ships a newer `spatial` extension than DuckDB 1.5.6. Re-running
`dim_geography` with `geometry_always_xy=false` still produces sub-ULP drift in
`centroid`, `area_km2`, and `perimeter` (GEOS/PROJ numerical differences).

The previous `geometry_always_xy=true` setting changes `area_km2` materially
because the pre-2.0 output used the GeoJSON lon/lat coordinates with the
EPSG:4326 declared lat/lon axis order. That is a separate data-correctness
change and SCD2 re-versioning decision; #143 keeps `geometry_always_xy=false`
and preserves the existing baseline Iceberg tables/snapshots.
