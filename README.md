# French Towns LakeHouse

![Python](https://img.shields.io/badge/dynamic/toml?url=https://raw.githubusercontent.com/enarroied/french_towns_lakehouse/master/pyproject.toml&query=$.project.requires-python&label=Python&logo=python&logoColor=white)
[![codecov](https://codecov.io/github/enarroied/french_towns_lakehouse/branch/master/graph/badge.svg?token=HLZVB6WFMT)](https://codecov.io/github/enarroied/french_towns_lakehouse)
![Tests](https://github.com/enarroied/french_towns_lakehouse/actions/workflows/tests.yml/badge.svg)
![Prefect](https://img.shields.io/badge/Prefect-F02D5E?logo=prefect)
![MinIO](https://img.shields.io/badge/MinIO-C5A572)
![dbt](https://img.shields.io/badge/dbt-FF694B)
![DuckDB](https://img.shields.io/badge/DuckDB-FFF?logo=duckdb&logoColor=374151)
![License](https://img.shields.io/github/license/enarroied/french_towns_lakehouse)

A self-hosted data lakehouse for French municipal and administrative data. The pipeline downloads open government datasets and scrapes public label sources, builds conformed star-schema and mart tables with dbt and DuckDB, and serves a queryable Apache Iceberg lakehouse through Polaris.

- **Project site & blog:** [https://enarroied.github.io/french_towns_lakehouse/](https://enarroied.github.io/french_towns_lakehouse/)
- **dbt model documentation:** [https://enarroied.github.io/french_towns_lakehouse/docs/#!/overview](https://enarroied.github.io/french_towns_lakehouse/docs/#!/overview)

## Table of Contents

- [What does this build?](#what-does-this-build)
- [Technology Stack](#technology-stack)
- [Setup](#setup)
- [Infrastructure Services](#infrastructure-services)
  - [MinIO](#minio)
  - [Apache Polaris](#apache-polaris)
  - [PostgreSQL](#postgresql)
- [Pipeline Architecture](#pipeline-architecture)
  - [Layer Overview](#layer-overview)
  - [MinIO Bucket Structure](#minio-bucket-structure)
  - [dbt Model Layers](#dbt-model-layers)
- [Naming Conventions](#naming-conventions)
- [Running the Pipeline](#running-the-pipeline)
  - [Start Prefect Server](#start-prefect-server)
  - [Start a dev worker](#start-a-dev-worker)
  - [Run All Flows (for testing)](#run-all-flows-for-testing)
  - [Run Individual Flows](#run-individual-flows)
  - [What the Pipeline Does](#what-the-pipeline-does)
  - [Run dbt in isolation](#run-dbt-in-isolation)
- [Prefect Deployments](#prefect-deployments)
- [Project Structure](#project-structure)
- [Visited-Towns Dashboard](#visited-towns-dashboard)
- [Data Sources](#data-sources)
- [Blog](#blog)
- [Query the LakeHouse](#query-the-lakehouse)
- [Generate Reports](#generate-reports)
- [Documentation](#documentation)
- [Development](#development)

---

## What does this build?

A work-in-progress **medallion lakehouse** for French communes and related public data:

- **Bronze** (`flows_bronze`) — ingests raw files from open government APIs, portals, scrapers, and custom parsers into MinIO `staging-current`, with MD5-based change detection, PostgreSQL audit logging, old-version archival in `evidence-archive`, and immutable source proofs (`audit.source_proof` + `evidence-archive/proofs/`).
- **Silver** (`flows_silver` + `dbt/models/silver`) — dbt models read staged sources from MinIO and materialize the full star schema directly into Polaris Iceberg under `polaris.lakehouse`: six SCD Type 2 dimensions via `iceberg_scd2`, and facts, bridges, and Type 1 dimensions via `iceberg_table`.
- **Gold** (`dbt/models/gold/marts` + Apache Polaris) — dbt builds consumer-shaped marts (`mart_*`) in the same Polaris Iceberg catalog from Silver.
- **Presentation** — Quarto blog/dashboards, PDF/PNG reports, and DuckDB views for interactive querying.

The data model follows a star schema (dimensions, facts, and many-to-many bridges). The project also builds the blog, dashboards, and commune reports from the lakehouse.

---

## Technology Stack

| Layer | Tool |
|-------|------|
| Orchestration | Prefect 3 |
| Ingestion | httpx, aiohttp, BeautifulSoup, pdfplumber |
| Transformation | dbt-core + dbt-duckdb |
| Compute | DuckDB 2.0.1 |
| Object Storage | MinIO (S3-compatible) |
| Iceberg Catalog | Apache Polaris 1.10.0 (pinned) |
| Gold | dbt Iceberg materializations (Silver star schema + Gold marts) in Apache Polaris |
| Metadata & Audit | PostgreSQL 16 |
| Presentation | Quarto, Altair, Great Tables, WeasyPrint |
| Package Manager | uv (flat workspace) |
| Testing & Quality | pytest, ruff, ty, vulture, pre-commit |

---

## Setup

```bash
git clone https://github.com/enarroied/french_towns_lakehouse.git
cd french_towns_lakehouse

# Install the workspace root and all member dependencies.
# Members: flows_bronze, flows_silver, blog, generate_reports.
uv sync

# Create local configuration.
cp .env.example .env
# Edit .env with your credentials (see below).

# Install dbt packages.
cd dbt && uv run dbt deps && cd ..
```

`.env.example` points all project database URLs at the single Docker PostgreSQL
instance on `127.0.0.1:5433` (see [PostgreSQL](#postgresql)).

`.env` variables are read by Prefect flows via `python-dotenv`; shell commands
(Prefect server/worker, Docker Compose, scripts) should source and export them:

```bash
set -a
source .env
set +a
```

Optional — auto-load environment and `QUARTO_PYTHON` with [direnv](https://direnv.net/):

```bash
cp .envrc.example .envrc && direnv allow
```

### Environment Variables

Configure in `.env` (see `.env.example`):

| Variable | Purpose |
|----------|---------|
| `MINIO_ENDPOINT` | MinIO S3 endpoint (`http://localhost:19000`) |
| `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD` | MinIO credentials |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` | S3 credentials used by DuckDB/dbt |
| `AWS_ENDPOINT` | S3 endpoint without scheme (`localhost:19000` for DuckDB) |
| `AWS_DEFAULT_REGION` | S3 region (`us-east-1`) |
| `POLARIS_CLIENT_ID`, `POLARIS_CLIENT_SECRET` | Polaris bootstrap/client credentials |
| `POLARIS_REALM` | Polaris realm (default `POLARIS`) |
| `POLARIS_DB_PASSWORD` | Password for the `french_towns` user in the Polaris `polaris_meta` database |
| `PG_PASSWORD` | PostgreSQL password for the `french_towns` user |
| `AUDIT_DATABASE_URL` | PostgreSQL URL for the audit `metadata` database |
| `PREFECT_API_DATABASE_CONNECTION_URL` | PostgreSQL URL for the Prefect `prefect` database |
| `FRENCH_TOWNS_ROOT` | Project root path |

### Start Infrastructure Services

Start services in this order — MinIO creates the shared Docker network, PostgreSQL
is needed by Polaris, and Polaris reads/writes its metadata in PostgreSQL:

```bash
# 1. MinIO (creates the shared docker_lakehouse-net network and buckets)
docker compose -f docker/docker-compose-minio.yml up -d

# 2. PostgreSQL (host port 5433; initializes metadata, prefect and polaris_meta)
docker compose -f docker/docker-compose-postgres.yml --env-file .env up -d

# 3. Polaris (Iceberg catalog; needs PostgreSQL and S3 credentials)
docker compose -f docker/docker-compose-polaris.yml --env-file .env up -d

# 4. One-time Polaris bootstrap (idempotent)
set -a; source .env; set +a
uv run python setup_polaris.py
```

> **PostgreSQL endpoint note:** The Docker PostgreSQL container maps host port
> **5433** to container port **5432** (`5433:5432`). Host-side tools (Prefect,
> audit flows, scripts) use `127.0.0.1:5433` in `AUDIT_DATABASE_URL` and
> `PREFECT_API_DATABASE_CONNECTION_URL`; containers on `docker_lakehouse-net`
> (such as Polaris) use `postgres-lakehouse:5432`. All project metadata lives
> in this single PostgreSQL instance.

---

## Infrastructure Services

### MinIO

S3-compatible object storage for the data lake.

| Access Point | URL |
|--------------|-----|
| S3 API | `localhost:19000` |
| Web Console | http://localhost:19001 |

MinIO buckets are listed in the compose file (`MINIO_DEFAULT_BUCKETS`) and the
MinIO data volume is persisted at `~/.lakehouse/minio`.

### Apache Polaris

Iceberg REST catalog for managing Iceberg tables. Enables ACID transactions,
time travel, and schema evolution on S3-compatible storage.

| Access Point | URL |
|--------------|-----|
| REST API | `localhost:8181` |
| Health Check | http://localhost:8181/api.catalog/v1/health |

Polaris uses **relational JDBC persistence** backed by the Docker PostgreSQL
service (`polaris_meta` database), so catalog metadata survives container restarts
as long as the PostgreSQL volume is preserved.

The compose image is pinned to `apache/polaris:1.10.0`. Polaris 1.9+ requires
JDBC schema **v6** and does not apply schema migrations automatically; see
[docs/duckdb-polaris-upgrade.md](docs/duckdb-polaris-upgrade.md) for the schema
migration, backup/rollback procedure, and the legacy Iceberg manifest repair.

#### Setup

1. Start MinIO and PostgreSQL first (see [Setup](#setup)).
2. Start Polaris:
   ```bash
   docker compose -f docker/docker-compose-polaris.yml --env-file .env up -d
   ```
3. Verify Polaris is running:
   ```bash
   docker exec polaris-lakehouse curl -s http://localhost:8182/q/health
   ```
   Expected response starts with `"status": "UP"`.
4. Run the idempotent bootstrap — creates the `french_towns` catalog, `lakehouse`
   namespace, and RBAC:
   ```bash
   set -a; source .env; set +a
   uv run python setup_polaris.py
   ```
5. DuckDB/dbt flows configure Polaris and MinIO automatically via
   `dbt/profiles.yml` and `flows_silver/shared/connection.py`:
   ```sql
   INSTALL iceberg;
   LOAD iceberg;

   CREATE SECRET minio_secret (
       TYPE s3,
       KEY_ID 'your_access_key',
       SECRET 'your_secret_key',
       ENDPOINT 'localhost:19000',
       REGION 'us-east-1',
       USE_SSL false,
       URL_STYLE 'path'
   );

   CREATE SECRET polaris_secret (
       TYPE iceberg,
       CLIENT_ID 'your_client_id',
       CLIENT_SECRET 'your_client_secret',
       URI 'http://localhost:8181/api/catalog'
   );

   ATTACH 'french_towns' AS polaris (
       TYPE iceberg,
       URI 'http://localhost:8181/api/catalog',
       SECRET 'polaris_secret'
   );
   ```

#### Polaris Credentials

Credentials are configured via `.env`:

```env
POLARIS_CLIENT_ID=your_client_id
POLARIS_CLIENT_SECRET=your_client_secret
POLARIS_REALM=POLARIS
POLARIS_DB_PASSWORD=your_postgres_password
```

The `root` principal gets the `lakehouse_admin` principal role assigned by
`setup_polaris.py`, wired to the `content_manager` catalog role with
`CATALOG_MANAGE_CONTENT` privilege. The bootstrap script also configures the S3
storage endpoint (`http://127.0.0.1:19000` for clients, `http://minio:9000` for
Polaris server-internal use) and sets `pathStyleAccess: true` for MinIO
compatibility.

#### Stopping Services

```bash
docker compose -f docker/docker-compose-minio.yml \
  -f docker/docker-compose-postgres.yml \
  -f docker/docker-compose-polaris.yml --env-file .env down
```

Because Polaris metadata lives in PostgreSQL, re-run `uv run python setup_polaris.py`
only if you reset the PostgreSQL volume or want to re-apply RBAC setup (the script
is idempotent).

---

### PostgreSQL

PostgreSQL 16 is the single metadata store for Prefect orchestration state, the
audit database, and Polaris catalog metadata. All project-owned databases live in
the Docker `postgres-lakehouse` container; no host PostgreSQL service is required.

| Access Point | URL / Database |
|--------------|----------------|
| Host connection (Docker) | `127.0.0.1:5433` (maps to container port `5432`) |
| Docker network | `postgres-lakehouse:5432` |
| Audit Database | `metadata` (schema: `audit`) |
| Prefect Database | `prefect` (auto-managed) |
| Polaris Metadata | `polaris_meta` |
| User | `french_towns` |

`docker/init-postgres.sh` creates `metadata`, `prefect`, and `polaris_meta` on
first startup of a fresh `docker_pgdata` volume. No manual `CREATE DATABASE` step
is needed.

#### Credentials

Set in `.env`:

```env
PG_PASSWORD=your_password
POLARIS_DB_PASSWORD=your_password
AUDIT_DATABASE_URL=postgresql://french_towns:your_password@127.0.0.1:5433/metadata
PREFECT_API_DATABASE_CONNECTION_URL=postgresql+asyncpg://french_towns:your_password@127.0.0.1:5433/prefect
```

#### Connecting

```bash
docker compose -f docker/docker-compose-postgres.yml --env-file .env \
  exec postgres psql -U french_towns -d metadata  # or -d prefect / polaris_meta
```

#### Backup and Restore

All three databases share the single Docker PostgreSQL instance and
`docker_pgdata` volume. Take logical backups of each database:

```bash
set -a; source .env; set +a
BACKUP=/path/to/lakehouse_backups/$(date +%F)_postgres
mkdir -p "$BACKUP"

for db in metadata prefect polaris_meta; do
  docker compose -f docker/docker-compose-postgres.yml --env-file .env \
    exec -T postgres pg_dump --username french_towns --format=custom \
    --no-owner --no-privileges --dbname "$db" > "$BACKUP/$db.dump"
done
sha256sum "$BACKUP"/*.dump > "$BACKUP/SHA256SUMS"
```

Verify backups by restoring them into temporary databases or a throwaway
container before relying on them.

To restore into a fresh PostgreSQL volume:

```bash
# Stop writers before replacing the volume (Prefect server and Polaris).
docker compose -f docker/docker-compose-polaris.yml --env-file .env stop
docker compose -f docker/docker-compose-postgres.yml --env-file .env down
docker volume rm docker_pgdata   # destructive: only for a restore to fresh volume

# Fresh init creates metadata, prefect, and polaris_meta.
docker compose -f docker/docker-compose-postgres.yml --env-file .env up -d
# Wait for the container to report healthy, then restore each database:
for db in metadata prefect polaris_meta; do
  docker compose -f docker/docker-compose-postgres.yml --env-file .env \
    exec -T postgres pg_restore --username french_towns --dbname "$db" \
    --no-owner --no-privileges --exit-on-error < "$BACKUP/$db.dump"
done

# Bring Polaris back up, then restart the Prefect server.
docker compose -f docker/docker-compose-polaris.yml --env-file .env up -d
```

For a cold volume snapshot, stop the Prefect server, stop Polaris, and stop
PostgreSQL before archiving the `docker_pgdata` volume:

```bash
docker compose -f docker/docker-compose-polaris.yml --env-file .env stop
docker compose -f docker/docker-compose-postgres.yml --env-file .env stop
docker run --rm -v docker_pgdata:/data:ro -v "$BACKUP":/backup alpine \
  tar -cf /backup/pgdata.tar -C /data .
```

#### Start / Stop

```bash
docker compose -f docker/docker-compose-postgres.yml --env-file .env up -d
docker compose -f docker/docker-compose-postgres.yml --env-file .env down
```

---

## Pipeline Architecture

You can browse MinIO from your browser at http://localhost:19001.

![MinIO browser](./img/minio.jpg)

The pipeline materializes all dbt-managed Silver star-schema tables and Gold
marts directly as Apache Iceberg tables in Polaris `lakehouse`. MinIO stores the
physical Iceberg Parquet data/metadata files under the `lakehouse` bucket. The
legacy `validated` Parquet bucket is no longer written and is kept only as a
historical archive/backup. The diagram below is the original specification
sketch; the code and the tables in this README are the current source of truth.

![Architecture specification sketch](img/specs.png)

### Layer Overview

| Layer | Folder(s) | What it does |
|-------|-----------|--------------|
| Bronze | `flows_bronze/` | Downloads sources, scrapes labels, parses PDFs, checks MD5 hashes against the audit DB, archives old staged files to `evidence-archive`, writes new timestamped files to `staging-current` |
| Silver | `flows_silver/` + `dbt/models/silver/` | dbt models read `s3://staging-current` and materialize all Silver dimensions, facts, and bridges directly as Polaris Iceberg tables: SCD2 dims via `iceberg_scd2`, Type 1 dims/facts/bridges via `iceberg_table`, with dbt schema/singular tests |
| Gold | `dbt/models/gold/marts/` | dbt builds consumer-shaped `mart_*` Iceberg tables in Polaris `lakehouse` from the Silver star schema |
| Presentation | `blog/`, `generate_reports/`, `scripts/` | Quarto site/dashboards, PDF/PNG reports, dashboard data exports, and DuckDB query views |

### MinIO Bucket Structure

| Bucket | Purpose |
|--------|---------|
| `staging-current` | Latest raw files from automated ingestion, scrapers, and parsers |
| `staging-historical` | Raw files from historical reconstruction |
| `validated` | Legacy Pre-#149 Parquet snapshots (no longer written; kept as historical archive) |
| `validated-historical` | Legacy historical validated snapshots (when used) |
| `rejected` | Records rejected during validation |
| `evidence-archive` | Previous staged and validated file versions archived before replacement |
| `lakehouse` | Polaris Iceberg warehouse location: all dbt-managed Silver star-schema tables and Gold `mart_*` tables (Parquet data files + Iceberg metadata) |

### dbt Model Layers

dbt models live under `dbt/models/`. Project defaults target Polaris directly:
`+database: polaris`, `+schema: lakehouse`, `+materialized: iceberg_table`.
SCD dimensions override the materialization with `iceberg_scd2`; all other
dimensions, facts, bridges, and Gold marts use `iceberg_table` full rebuilds.
The `dev` profile attaches Polaris on each DuckDB worker connection; the `ci`
target is docs-only/offline.

| Folder | Status | Purpose |
|--------|--------|---------|
| `models/sources.yml` | Active | Declares external dbt sources pointing at `s3://staging-current` |
| `models/silver/dim/` | Active | Dimension models (`dim_*`); six SCD2 dimensions use `iceberg_scd2`, Type 1 dimensions use `iceberg_table` |
| `models/silver/fact/` | Active | Fact models (`fact_*`) with dual FK keys to SCD dimensions, materialized via `iceberg_table` |
| `models/silver/bridge/` | Active | Bridge/relationship models (`bridge_*`), materialized via `iceberg_table` |
| `models/gold/marts/` | Active | Gold consumer-shaped marts (`mart_*`) materialized via `iceberg_table` |
| `models/staging/` | Scaffold | Reserved for future dbt staging models |

There are currently 22 dbt models: 21 Silver star-schema models (including the
six SCD dimensions) plus `mart_population_evolution`. Historical SCD migration,
validation, and rollback for #141 are documented in
[`docs/scd2-migration.md`](docs/scd2-migration.md); the #149 storage
consolidation and modern-regeneration notes are in
[`docs/issue149-architecture-consolidation.md`](docs/issue149-architecture-consolidation.md).

---

## Naming Conventions

### Folder-to-Layer Mapping

| Folder | Medallion layer | Role |
|--------|-----------------|------|
| `flows_bronze/` | Bronze | Ingestion and raw staging |
| `flows_silver/` | Silver | dbt orchestration; models materialize directly into Polaris/Iceberg |
| `dbt/models/silver/` | Silver | Conformed dimensions, facts, and bridges |
| `dbt/models/gold/` | Gold | Consumer-shaped marts (`mart_*`) |

### Pipeline Naming

*(dbt object and column naming rules live in [`naming/`](naming/README.md); enforcement is planned but not active yet.)*

```
{functionality}_{timing}_{subject_type}_{domain}
```

| Dimension | Options | Description |
|-----------|---------|-------------|
| `functionality` | `staging`, `transformation` | Pipeline stage (integration flows were retired in #149; integration now lives in dbt) |
| `timing` | `current`, `historical` | Data time horizon |
| `subject_type` | `dim`, `fact` | Object type (transformation flows) |
| `domain` | `geography`, `demographics`, `labels`, `equipment`, `cultural_heritage`, `criminality`, `income`, `source_provenance`, ... | Thematic area |

Examples:

- `staging_french_communes` — bronze download/ingestion flow
- `transformation_current_dim_geography` — build geography dimension in Silver
- `transformation_current_fact_demographics` — build demographics facts in Silver

### Domain Categories

| Domain | Examples |
|--------|----------|
| `geography` | Communes, COG reference tables, ZIP codes, littoral, mountain zones, overseas population |
| `demographics` | Historical population, births, deaths (temporarily disabled), family, migration, salaries, unemployment, Filosofi income |
| `labels` | Petites Cités de Caractère, Villes et Villages Fleuris, Plus Beaux Villages, Villes Prudentes, Village Étape, Famille Plus, Ville Active et Sportive |
| `equipment` | BPE facilities and equipment reference |
| `cultural_heritage` | Historical monuments and classification history |
| `criminality` / `public_safety` | Criminality indicators and facts |
| `income` | Filosofi income and inequality indicators |
| `source_provenance` | Source catalog and row-level provenance bridge |

---

## Running the Pipeline

### Start Prefect Server

Export or source the Prefect database URL first:

```bash
set -a
source .env
set +a
# PREFECT_API_DATABASE_CONNECTION_URL is in .env, e.g.
# postgresql+asyncpg://french_towns:${PG_PASSWORD}@127.0.0.1:5433/prefect

uv run prefect server start
```

### Start a dev worker

Start a worker for the local work pool (in another terminal, with `.env` exported):

```bash
uv run prefect worker start --pool "local-dev-pool"
```

### Run All Flows (for testing)

```bash
uv run python -m flows.french_towns_pipeline
```

### Run Individual Flows

```bash
uv run python -m flows_bronze.staging.staging_french_communes
uv run python -m flows_silver.transformation.transformation_current_dim_geography
uv run dbt run --project-dir dbt --profiles-dir dbt --select dim_geography
```

### What the Pipeline Does

**Step 1 — Bronze staging.** Flows download datasets into temporary directories and
write outputs directly to MinIO `s3://staging-current/<domain>/...` via
`flows_bronze/shared/staging_base.py`. Each upload is hashed with MD5 and compared
with the latest audit record in PostgreSQL (`audit.file_metadata` / `audit.flow_run_metadata`):

- unchanged hash → skipped (existing staged file untouched);
- changed hash → old staged file archived to `evidence-archive`, new timestamped
  file uploaded, audit metadata written.

Scrapers (`flows_bronze/scrapers/`) and custom parsers
(`flows_bronze/custom_parsers/`) use the same staging path. `staging_current_labels`
isolates per-scraper failures so one unavailable external site does not abort the
remaining label sources. The download timeout is configured for slow public APIs
(120s read timeout).

Source extractions can also record a **Bronze proof** via
`flows_bronze/shared/proofs.py`: the raw PDF/HTML file is archived immutably
under `s3://evidence-archive/proofs/<source>/<sha256>_<filename>` and an
`audit.source_proof` row stores provenance fields (`source_url`, `extracted_at`,
`published_at`, `raw_content`, `confidence_hint`, `agent_version`, `notes`). See
[`docs/source-proofs.md`](docs/source-proofs.md) for the schema and retention
contract.

**Step 2 — Silver dbt run.** `flows_silver` validates that the required staging
files exist and runs `dbt` from `dbt/` via `flows_bronze/shared/dbt.py`. All
models materialize directly into Polaris Iceberg (`polaris.lakehouse`): six SCD
Type 2 dimensions merge via `iceberg_scd2` with deterministic keys, while facts,
bridges, and Type 1 dimensions rebuild via `iceberg_table`. dbt schema and
singular tests run as part of each transformation flow.

**Step 3 — Gold marts.** dbt builds Gold `mart_*` tables (for example
`mart_population_evolution`) directly in Polaris Iceberg from Silver. The legacy
`validated` Parquet handoff and `flows_gold` integration flows were retired in
#149; SCD2 history and all Silver/Gold tables are owned by dbt.

**Step 4 — Presentation.** Blog, dashboards, PDF reports, and DuckDB views consume
Gold marts and SCD-aware tables (see [Query the LakeHouse](#query-the-lakehouse)
and [Generate Reports](#generate-reports)).

### Run dbt in Isolation

```bash
# Export MinIO/Polaris settings from .env (the dev profile creates secrets and attaches Polaris)
set -a; source .env; set +a

cd dbt
uv run dbt deps
uv run dbt debug --profiles-dir .
uv run dbt build --profiles-dir .
```

`profiles.yml` points DuckDB at `../french_towns.duckdb`, creates MinIO/Polaris
secrets per worker connection, and attaches Polaris as `polaris`. All models
write Iceberg tables to Polaris `lakehouse` (physical Parquet data files remain
in MinIO's `lakehouse` bucket). Ensure MinIO and Polaris are running before dbt
runs. The `ci` target is used by docs-only builds without warehouse access.

---

## Prefect Deployments

Deploy all flows defined in `prefect.yaml`:

```bash
uv run prefect deploy --all
```

View and manage deployments at http://localhost:4200/deployments. Each flow can be
deployed and scheduled independently with cron or interval schedules. The
deployments include individual staging/transformation flows, scrapers, the
custom parser, and combined pipelines (`french-towns-pipeline` and
`transformation-pipeline`). The `integration` Prefect deployments were retired
in #149.

### PostgreSQL Backend

Prefect uses PostgreSQL when `PREFECT_API_DATABASE_CONNECTION_URL` is set. Add it to
`.env`:

```env
PREFECT_API_DATABASE_CONNECTION_URL=postgresql+asyncpg://french_towns:your_password@127.0.0.1:5433/prefect
```

If using **Prefect Cloud**, omit this variable — Cloud manages its own database.
Prefect auto-creates its tables in the `prefect` database on first server start.

---

## Project Structure

```
french_towns_lakehouse/
├── flows/                          # Combined orchestrator pipelines
│   ├── french_towns_pipeline.py
│   ├── staging_pipeline.py
│   └── transformation_pipeline.py
├── flows_bronze/                   # Bronze ingestion workspace member
│   ├── pyproject.toml
│   ├── shared/                     # Config, MinIO, download, audit, logging helpers
│   ├── staging/                    # Download-based staging flows
│   ├── scrapers/                   # Label website scrapers
│   └── custom_parsers/             # PDF parsers (e.g. ville_sportive)
├── flows_silver/                   # Silver transformation workspace member
│   ├── pyproject.toml
│   ├── shared/                     # dbt orchestration, validation, Polaris connection
│   └── transformation/             # dbt transformation flows
├── dbt/                            # Shared dbt project
│   ├── dbt_project.yml
│   ├── profiles.yml
│   ├── macros/                     # Iceberg/SCD materializations, schema overrides
│   ├── tests/                      # SCD invariant singular tests
│   ├── packages.yml
│   └── models/
│       ├── sources.yml             # External MinIO source definitions
│       ├── staging/                # Scaffold (future staging models)
│       ├── silver/
│       │   ├── dim/                # Dimension models (SCD2 + Type 1)
│       │   ├── fact/               # Fact models (dual FKs to SCD dims)
│       │   └── bridge/             # Bridge models
│       └── gold/marts/             # Consumer-shaped Gold marts (mart_*)
├── blog/                           # Quarto site and dashboards (workspace member)
│   ├── pyproject.toml
│   ├── _quarto.yml
│   ├── blog_utils.py               # DuckDB/Polaris query helper
│   ├── posts/                      # Insights posts (.qmd)
│   ├── technical-notes/            # Architecture and data-model notes
│   ├── source-notes/               # Dated source provenance/change posts
│   ├── sources/                    # Generated labelled source catalogue + proofs
│   ├── dashboards/                 # Visited-towns and departments dashboards
│   └── data/                       # Dashboard data/thumbnails + proof snapshot
├── generate_reports/               # PDF/PNG report generator (workspace member)
│   ├── pyproject.toml
│   ├── cli.py, renderer.py, config.py, utils.py
│   └── queries/general_report/     # SQL queries against Gold views/marts
├── data_sources/                   # Reference CSVs, generators, source notes
├── seeds/                          # Ingestion seed lists
├── scripts/                        # Utility and dashboard refresh scripts
│   ├── dashboard/
│   ├── dashboards_data/
│   ├── init_duckdb.sql.template    # DuckDB gold/silver view template
│   ├── refresh_lakehouse_views.sh  # Apply template to lakehouse.duckdb
│   ├── build_dbt_docs.sh           # Generate dbt docs + star schema into blog/_site/docs
│   ├── export_source_proofs.py     # Export latest Bronze proofs to blog snapshot
│   ├── render_source_index.py      # Generate /sources/ catalogue + proof cards
│   ├── render_star_schema_page.py  # Render dbterd output as /docs/star-schema.html
│   └── render_blog.sh              # Render Quarto site + dbt docs
├── tests/                          # pytest suite
├── naming/                         # Naming conventions and YAML rules
├── docker/                         # MinIO, Polaris, PostgreSQL Compose files
├── img/                            # README images
├── config.yaml                     # Source, scraper, parser, bucket configuration
├── prefect.yaml                    # Prefect deployments
├── setup_polaris.py                # Idempotent Polaris catalog bootstrap
├── pyproject.toml                  # uv workspace root + tool config
├── uv.lock
├── .env.example
├── .envrc.example
└── README.md
```

---

## Visited-Towns Dashboard

A self-contained Quarto dashboard (`blog/dashboards/visited-towns/`) tracks the
French communes visited in the field: an interactive folium map (clusters,
photo/YouTube popups), a lightweight static France overview image, KPIs, badges,
and per-department stats. It is deployed to GitHub Pages: pushes to `master`
touching `blog/_site/**` or `dbt/**` trigger `deploy_site.yml`, which rebuilds the
dbt docs and publishes the complete site to the `gh-pages` branch.

### Refresh

Refresh everything with a single command:

```bash
bash scripts/dashboard/refresh_dashboard.sh
```

Steps performed:

1. **Thumbnails** — `generate_thumbnails.py` → `blog/data/img/`
2. **Master parquet** — `generate_master_parquet.py` → `data/dashboard/visited_towns.parquet`
3. **Copy data** — parquet into `blog/data/dashboard/` for Quarto
4. **Map image** — `generate_france_map.py` → `blog/dashboards/visited-towns/images/france_visited.png`
5. **Snapshot** — date-stamped copy into `data/dashboard/snapshots/<date>.*`
6. **Render** — Quarto → `blog/_site/dashboards/visited-towns/`

The refresh needs the `.env` secrets and a running Polaris catalog: the map and
master parquet query `polaris.lakehouse.dim_geography` for commune geometry.

Afterwards, commit and push the new thumbnails/dashboard data so the raw GitHub
image URLs resolve, then run `promote_photos.py` to purge shipped photos from the
QField project.

### France Overview Map

`generate_france_map.py` draws a sign-coloured choropleth of all ~35k communes:
visited green, remaining red (module globals `VISITED_COLOR` / `UNVISITED_COLOR`).
Metropolitan France uses its native Lambert-93 projection (`EPSG:2154`); overseas
territories are grouped into two thin-framed panels — **DROM** (971/972/973/974/976)
and **COM & territoires** (975/977/978/986/987/988) — each territory enlarged in
its own cell. TAAF (984) and Clipperton (989) are omitted as uninhabited.

The dashboard's OSM tile layer sets `referrer_policy="no-referrer-when-downgrade"`.
OSM enforces that tile requests carry a `Referer`; opening the rendered HTML as a
local `file://` file sends none, so OSM answers with a `403`. Served over
`http(s)` (localhost or GitHub Pages) it works normally.

### Snapshots & Time-Lapse

Every refresh archives `data/dashboard/snapshots/<YYYY-MM-DD>.png` and `.parquet` —
local only, since `data/` is gitignored (back it up yourself if you care about the
history). Build a movie from the accumulated frames:

```bash
bash scripts/dashboard/build_movie.sh   # → data/dashboard/snapshots/france_visited_movie.mp4
```

Needs at least two snapshots and `ffmpeg` installed. Frame filenames are
chronological, so the movie shows the green growing across France over time; the
parquet snapshots also allow re-rendering old maps with newer styling.

### Field Photos

`promote_photos.py` manages the flow of field photos back from the QFieldCloud
project to the archive, and purges uploaded thumbnails from the project so the
field app stays light. See its module docstring for the full contract.

---

## Data Sources

Sources are declared in `config.yaml` and tracked in the `dim_source` table and
`bridge_source_links` provenance bridge. Most government datasets are published
under **Licence Ouverte 2.0**; scraped label data is public website content.

| Category | Current sources / examples |
|----------|----------------------------|
| Geography | `french_communes`, `cog_ensemble`, `zip_codes`, `mountain_zones`, `littoral`, `island_communes` |
| Demographics | `historical_population`, `salaries`, `births`, `deaths` (disabled, see #140), `family`, `migration`, `unemployment`, `filosofi_income` |
| Equipment / public safety | `bpe`, `dim_equipment`, `criminality`, `dim_criminality_indicator` |
| Cultural heritage | `monuments_historiques` |
| Calendar & reference | `data_sources/dim_calendar/` (holidays, lunar phases, presidents, legislatures), `data_sources/dim_source/` |
| Labels (scrapers/parsers) | `petites_cites`, `villes_fleuries`, `plus_beaux_villages`, `villes_prudentes`, `village_etape`, `famille_plus`, `ville_sportive` |
| Overseas | `overseas_population` |

Detailed per-source URLs, download examples, and provenance notes live in
`data_sources/*/README.md`, `config.yaml`, and the `dim_source` table. Overseas
coverage per source/model is documented in
[`docs/perimetre_sources.md`](docs/perimetre_sources.md). The
`deaths` source is temporarily disabled after an INSEE endpoint deprecation
(tracked in #140). The generated [Sources catalogue](blog/sources/index.qmd)
(`/sources/` on the blog) lists every source with producer, source type,
thematic data-type labels, license, consumer models, and archived proofs. New
and changed sources are documented on the blog in the
[Source Notes](blog/source-notes/index.qmd) section; the proof schema is in
[`docs/source-proofs.md`](docs/source-proofs.md).

---

## Blog

The project site is built with [Quarto](https://quarto.org/) in `blog/` and
organized into five sections plus the existing dashboards and dbt docs:

| Section | URL | Source | Purpose |
|---------|-----|--------|---------|
| About | `/about.html` | `blog/about.qmd` | Project entry point and site guide |
| Insights | `/` | `blog/index.qmd`, `blog/posts/` | Data analyses and findings |
| Technical Notes | `/technical-notes/` | `blog/technical-notes/<slug>/index.qmd` | Architecture and data model |
| Source Notes | `/source-notes/` | `blog/source-notes/<slug>/index.qmd` | New/changed source provenance notes |
| Sources | `/sources/` | `blog/sources/index.qmd` (generated) | Labelled source catalogue and proofs |
| Dashboards | `/dashboards/` | `blog/dashboards/` | Interactive dashboards (unchanged) |
| dbt Docs | `/docs/` | generated by `scripts/build_dbt_docs.sh` | Model reference, lineage, tests |

Site config lives in `blog/_quarto.yml` with `execute-dir: project` so Python
imports (e.g. `from blog_utils import sql_to_df`) resolve from `blog/`.
`blog/blog_utils.py` queries Gold-layer Iceberg tables via an in-memory DuckDB
connection to Polaris. Existing Insights posts stay under `blog/posts/` so their
URLs remain stable; executed output is frozen in `_freeze/` and committed so CI
can deploy pre-computed pages without warehouse access.

### Source Notes convention

Each new, updated, or retired source gets a dated post at
`blog/source-notes/<slug>/index.qmd` with frontmatter `title`, `date`, and
`description`. Keep the post focused on provenance and rationale rather than
analysis: where the data comes from, why it was chosen, coverage/fields,
ingestion method, limitations, and changes. Link to `config.yaml`, `dim_source`,
or `data_sources/` rather than duplicating the source catalogue.

### Star schema reference

`scripts/build_dbt_docs.sh` runs `dbt docs generate` and then `dbterd` (pinned
version) against `dbt/target/manifest.json` to build
`/docs/star-schema.html`. The page includes a standard Mermaid ER diagram with
key/join columns, zoom/pan controls, and a focus selector for individual fact or
bridge stars, plus model cards and a relationship table. It is linked from the
Technical Notes data-model page. Adding/updating dbt models, descriptions, or
`relationships` tests updates it automatically on regeneration.

Render locally:

```bash
bash scripts/render_blog.sh
```

This renders the site to `blog/_site/` and generates dbt docs plus
`blog/_site/docs/star-schema.html` via `scripts/build_dbt_docs.sh`, so `/docs/`
is available in local previews. The generated docs directory is gitignored.

Deployment: pushes to `master` touching `blog/_site/**`, `dbt/**`, or the docs
generator scripts trigger `deploy_site.yml`, which rebuilds the dbt docs and
publishes the complete site (blog + `/docs/`) to the `gh-pages` branch in a single
commit.

---

## Query the LakeHouse

### Quick Start (DBeaver / DuckDB)

A pre-configured DuckDB file at `~/Documents/lakehouse.duckdb` provides two schemas
with lazy-view mappings to the lakehouse. No data is copied — every query hits
the live Polaris Iceberg tables.

| Schema | Layer | Backend | Requires |
|--------|-------|---------|----------|
| `gold` | Current SCD dimensions, facts/bridges, and Gold `mart_*` convenience views | Polaris Iceberg catalog | Running Polaris + MinIO |
| `silver` | Full Silver star-schema tables including complete SCD history and Type 1/facts/bridges | Polaris Iceberg catalog | Running Polaris + MinIO |

Create/refresh the views with `bash scripts/refresh_lakehouse_views.sh` (uses
`scripts/init_duckdb.sql.template`, `.env`, and the DuckDB CLI; override the target
with `LAKEHOUSE_DB=/path/to/file.duckdb`).

**DuckDB version:** use DuckDB **2.0.1** for the local CLI and the DBeaver DuckDB
JDBC driver. DBeaver bundles its own driver and does not use the system `duckdb`
CLI; update it in DBeaver's **Driver Manager** if it is older. The
`~/Documents/lakehouse.duckdb` view file can be refreshed with the upgraded CLI
via `scripts/refresh_lakehouse_views.sh`.

**Open in DBeaver:**

1. **Database → New Database Connection → DuckDB**
2. Browse to `~/Documents/lakehouse.duckdb` — no password needed
3. In connection settings → **Driver properties → Initialization SQL**, paste
   (replace `your_polaris_client_id` / `your_polaris_client_secret` with values from `.env`):

```sql
LOAD iceberg;
CREATE SECRET IF NOT EXISTS polaris_secret (
    TYPE iceberg, CLIENT_ID 'your_polaris_client_id', CLIENT_SECRET 'your_polaris_client_secret',
    URI 'http://localhost:8181/api/catalog'
);
ATTACH IF NOT EXISTS 'french_towns' AS polaris (
    TYPE iceberg, URI 'http://localhost:8181/api/catalog',
    SECRET 'polaris_secret'
);
```

4. Click **Finish** and query:

```sql
-- Gold: current dimensions, facts, and marts
SELECT * FROM gold.dim_communes LIMIT 10;
SELECT commune_entity_id, commune_id, year, population
FROM gold.fact_population WHERE year = 2021 LIMIT 10;
SELECT * FROM gold.mart_population_evolution WHERE year = 2023 LIMIT 10;

-- Silver: full SCD Type 2 history and conformed tables in Polaris
SELECT * FROM silver.dim_communes WHERE is_current LIMIT 10;
```

**Important:** The init SQL runs automatically every time DBeaver connects — there
is nothing else to configure when tables are added (after adding views to the
template and rerunning the refresh script).

### Via DuckDB CLI

```bash
cd french_towns_lakehouse
set -a; source .env; set +a
bash scripts/refresh_lakehouse_views.sh    # one-time / after adding views
duckdb ~/Documents/lakehouse.duckdb
```

Inside the DuckDB shell:

```sql
LOAD iceberg;
CREATE SECRET IF NOT EXISTS polaris_secret (
    TYPE iceberg,
    CLIENT_ID 'your_polaris_client_id',
    CLIENT_SECRET 'your_polaris_client_secret',
    URI 'http://localhost:8181/api/catalog'
);
ATTACH IF NOT EXISTS 'french_towns' AS polaris (
    TYPE iceberg, URI 'http://localhost:8181/api/catalog',
    SECRET 'polaris_secret'
);

SELECT name, department_name FROM gold.dim_communes LIMIT 5;
```

### Troubleshooting

**`401 Unauthorized` / `Failed to verify the token` during long-running queries**

- **Cause:** Polaris OAuth access tokens expire after **1 hour** (`expires_in: 3600`).
  Long-lived DBeaver/DuckDB sessions cache the token in the attached catalog and do
  not request a new one, so queries eventually fail with
  `SQL Error: HTTP Error: GetTableInformation endpoint returned response code Unauthorized_401`
  and `Failed to verify the token`.
- **Fix (DBeaver):** disconnect and reconnect the connection (or close and reopen
  DBeaver) so its initialization SQL runs again and requests a fresh token.
- **Fix (DuckDB CLI):** detach and re-attach the catalog to obtain a fresh token:

  ```sql
  DETACH polaris;
  -- re-run the ATTACH statement from the DuckDB CLI setup above
  ATTACH IF NOT EXISTS 'french_towns' AS polaris (
      TYPE iceberg, URI 'http://localhost:8181/api/catalog',
      SECRET 'polaris_secret'
  );
  ```

  If credentials changed or the secret itself needs refreshing, recreate it with
  `CREATE OR REPLACE SECRET ...` before attaching.
- **Verify:** open a fresh connection and query `polaris.lakehouse.dim_communes`.
  If that works, the credentials and catalog are valid and the old session simply
  cached an expired token.

**`lakehouse.duckdb` lock error when running `refresh_lakehouse_views.sh`**

- **Cause:** `scripts/refresh_lakehouse_views.sh` needs exclusive write access to
  `~/Documents/lakehouse.duckdb`, while DBeaver holds a file lock for its open
  connection.
- **Fix:** close DBeaver before running `bash scripts/refresh_lakehouse_views.sh`,
  then reopen DBeaver and reconnect.

### Example Queries

```sql
-- Top 10 most populous communes in 2021 (Gold mart or facts + current dim)
SELECT commune_name, department_name, population
FROM gold.mart_population_evolution
WHERE year = 2021
ORDER BY population DESC
LIMIT 10;

-- Gender pay gap by region (2023)
SELECT c.region_name,
       ROUND(AVG(s.mean_salary_men)) AS avg_salary_men,
       ROUND(AVG(s.mean_salary_women)) AS avg_salary_women,
       ROUND(100.0 * (AVG(s.mean_salary_men) - AVG(s.mean_salary_women))
             / AVG(s.mean_salary_men), 1) AS gap_pct
FROM gold.dim_communes c
JOIN gold.fact_salaries s
  ON c.commune_entity_id = s.commune_entity_id
WHERE c.is_metropolitan_france = TRUE
  AND s.year = 2023
GROUP BY c.region_name
ORDER BY gap_pct DESC;

-- Point-in-time join using the version key
SELECT c.name, c.department_name, f.year, f.population
FROM gold.fact_population f
JOIN gold.dim_communes c ON f.commune_id = c.id
WHERE f.commune_entity_id = '75056' AND f.year = 2023;

-- Time travel: inspect available Iceberg snapshots and query an earlier state
SELECT snapshot_id, timestamp_ms, operation
FROM iceberg_snapshots('polaris.lakehouse.dim_communes');
SELECT * FROM polaris.lakehouse.dim_communes AT (VERSION => <snapshot_id>);
```

### Adding New Tables

When a new table is added to the lakehouse:

1. Add a view in [`scripts/init_duckdb.sql.template`](scripts/init_duckdb.sql.template):
   `CREATE OR REPLACE VIEW gold.<table> AS SELECT * FROM polaris.lakehouse.<table>;`
   (add `WHERE is_current` for SCD dimension views; add matching `silver.<table>`
   views over `polaris.lakehouse.<table>` as applicable).
2. Run `bash scripts/refresh_lakehouse_views.sh` to sync the `.duckdb` file.
3. In DBeaver: right-click the connection → **Refresh**.

The DBeaver init SQL does not need to change — views are stored in the `.duckdb`
file itself.

### Architecture Note

This setup uses lazy views — no data is copied from Iceberg or MinIO into the
DuckDB file. The `.duckdb` file only holds schema definitions (`CREATE VIEW`,
`CREATE SCHEMA`, and persisted secrets). Every query resolves against live data,
keeping a single source of truth. Each connection only needs `LOAD iceberg;` and
the `IF NOT EXISTS` DDL statements.

---

## Generate Reports

Generate PDF summaries and PNG/HTML slides from Gold views and the
`mart_population_evolution` mart (attached Polaris catalog):

```bash
# Specific department
uv run python -m generate_reports.cli --department 75

# Multiple departments
uv run python -m generate_reports.cli --department 75 --department 33

# All departments
uv run python -m generate_reports.cli --all-departments

# Limit cities per department (for testing)
uv run python -m generate_reports.cli --department 75 --limit 5
```

**Output:**

- `output/{department_code}/{commune_id}_{name_slug}_slide{1..6}.png` (with HTML
  equivalents for hero/comparison slides):
  - Slides 1–3: Population (hero KPI, trend chart, table/history)
  - Slides 4–6: Median income (Filosofi `fact_income`: hero KPI, trend chart, comparison)
- `output/{department_code}_summary.pdf` — department summary with Great Tables

The report generator reads Gold `mart_population_evolution`, `dim_communes`, and
`fact_income` views from Polaris, so Polaris and a valid `.env` must be available.

---

## Documentation

- **Blog & project site:** [https://enarroied.github.io/french_towns_lakehouse/](https://enarroied.github.io/french_towns_lakehouse/)
- **dbt Docs:** [https://enarroied.github.io/french_towns_lakehouse/docs/#!/overview](https://enarroied.github.io/french_towns_lakehouse/docs/#!/overview)
- **Star schema map:** [https://enarroied.github.io/french_towns_lakehouse/docs/star-schema.html](https://enarroied.github.io/french_towns_lakehouse/docs/star-schema.html)
- **Custom Parsers:** [flows_bronze/custom_parsers/README.md](flows_bronze/custom_parsers/README.md)
- **Naming conventions:** [naming/README.md](naming/README.md)
- **DuckDB/Polaris upgrade & Iceberg repair:** [docs/duckdb-polaris-upgrade.md](docs/duckdb-polaris-upgrade.md)
- **SCD2 migration & rollback (#141):** [docs/scd2-migration.md](docs/scd2-migration.md)
- **Architecture consolidation & modern regeneration (#149):** [docs/issue149-architecture-consolidation.md](docs/issue149-architecture-consolidation.md)
- **Overseas source coverage perimeter (#108):** [docs/perimetre_sources.md](docs/perimetre_sources.md)

---

## Development

### Running Tests

```bash
# Run all tests
uv run pytest tests/ -v

# Skip integration tests (need external services)
uv run pytest tests/ -v -m "not integration"

# Run a specific test file
uv run pytest tests/scrapers/test_scrape_villes_fleuries.py -v
```

Some tests are marked `integration` and require external services (Prefect API,
MinIO, PostgreSQL/Polaris) or network access.

### Linting & Code Quality

```bash
# Check linting
uv run ruff check .

# Auto-fix linting issues
uv run ruff check . --fix

# Format
uv run ruff format .

# Type checking
uv run ty check

# Check for dead code
uv run vulture flows_bronze flows_silver --min-confidence 80

# Run all pre-commit hooks
uv run pre-commit run --all-files
```

### Adding a New Scraper

1. Create a scraper module in `flows_bronze/scrapers/scrape_<name>.py`.
2. Use `write_csv_for_staging()` (from `flows_bronze.shared.download`) and
   `_process_single_file()` (from `flows_bronze.shared.staging_base`) for CSV
   upload and staging.
3. Add a config entry in `config.yaml` under `scrapers` (URL, module, domain,
   target folder, user agent, etc.).
4. Add a corresponding deployment entry in `prefect.yaml` if it should run
   individually.
5. Add tests in `tests/scrapers/test_scrape_<name>.py`.
