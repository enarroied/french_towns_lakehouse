# Flows

Prefect orchestration flows for the French Towns LakeHouse pipeline.

## Overview

This directory contains all Prefect flows organized by pipeline stage. See the [root README](../README.md) for the complete project documentation.

## Directory Structure

```
flows/                          # Top-level orchestration (french_towns_pipeline)
flows_bronze/                  # Staging pipelines + scrapers
├── staging/                    # Download-based staging flows
├── scrapers/                   # Web scraper flows
└── custom_parsers/             # PDF/document parsers
flows_silver/           # Transformation pipelines (dbt models → validated/)
flows_gold/              # Integration pipelines (validated → LakeHouse)
```

## Running Flows

### Test All Flows Together

```bash
uv run python -m flows.french_towns_pipeline
```

### Run Individual Flows

```bash
# Staging
uv run python -m flows_bronze.staging.staging_french_communes
uv run python -m flows_bronze.staging.staging_cog_ensemble
uv run python -m flows_bronze.staging.staging_historical_population
uv run python -m flows_bronze.staging.staging_current_labels

# Transformation
uv run python -m flows_silver.transformation.transformation_current_dim_geography
uv run python -m flows_silver.transformation.transformation_current_fact_demographics
uv run python -m flows_silver.transformation.transformation_current_labels
```

## Deploying to Prefect

```bash
source .env && prefect deploy --all
```

Then view and manage deployments at `http://localhost:4200/deployments`.

## Shared Utilities

```python
from flows_bronze.shared.config import get_config  # Load config.yaml
from flows_bronze.shared.minio import get_minio_client  # Get boto3 MinIO client
from flows_bronze.shared.download import write_csv_for_staging  # Write CSV
from flows_bronze.shared.staging_base import _process_single_file  # Stage file
```
