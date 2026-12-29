-- Migrate Polaris relational JDBC metadata from schema v4 to v6.
-- Apply once to the polaris_meta database before starting Polaris 1.9+.
-- Backup polaris_meta first; see docs/duckdb-polaris-upgrade.md.

BEGIN;

-- v4 -> v5
DROP TABLE IF EXISTS polaris_schema.idempotency_records;
ALTER TABLE polaris_schema.events ALTER COLUMN catalog_id DROP NOT NULL;
UPDATE polaris_schema.events
SET catalog_id = NULL
WHERE catalog_id = '__realm__';
UPDATE polaris_schema.version
SET version_value = 5
WHERE version_key = 'version';

-- v5 -> v6
DROP INDEX IF EXISTS polaris_schema.idx_locations;
CREATE INDEX idx_locations
    ON polaris_schema.entities USING btree
    (realm_id, catalog_id, location_without_scheme)
    WHERE location_without_scheme IS NOT NULL;
UPDATE polaris_schema.version
SET version_value = 6
WHERE version_key = 'version';

COMMIT;
