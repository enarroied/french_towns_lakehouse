# Silver Models

See [root README](../../../README.md) for complete documentation.

## Purpose

Silver models implement the schema-enforced star schema directly in Polaris
Iceberg under `polaris.lakehouse`:

- Data contracts via dbt schema tests (not-null, uniqueness, referential integrity)
- Star schema structure (dimensions + facts + bridges)
- SCD Type 2 historization for conformed dimensions (`iceberg_scd2`)
- Full-reload Iceberg materialization (`iceberg_table`) for facts, bridges, and
  Type 1 dimensions
- Canonical `inserted_at` audit timestamp added by the materialization

The old external Parquet `validated` bucket output and `flows_gold` integration
loader were retired in #149. MinIO still stores the physical Iceberg data and
metadata files under the `lakehouse` bucket.

## Structure

```
models/
├── silver/
│   ├── dim/              # Dimension models
│   ├── fact/             # Fact models
│   └── bridge/           # Bridge tables
└── gold/
    └── marts/            # Consumer-shaped Gold marts
```

## Materialization by model type

| Model type | Models | Storage / strategy |
|------------|--------|--------------------|
| SCD Type 2 dimensions (`iceberg_scd2`) | `dim_communes`, `dim_geography`, `dim_zip_codes`, `bridge_neighbour_communes` (SCD bridge), `dim_monument`, `dim_criminality_indicator` | Polaris Iceberg `lakehouse.dim_*`; history merge |
| Type 1 / reference dimensions (`iceberg_table`) | `dim_calendar`, `dim_equipment`, `dim_labels`, `dim_source` | Polaris Iceberg `lakehouse.dim_*`; full rebuild |
| Facts (`iceberg_table`) | `fact_population`, `fact_salaries`, `fact_equipment`, `fact_unemployment`, `fact_income`, `fact_criminality`, `fact_classification_history` | Polaris Iceberg `lakehouse.fact_*`; full rebuild |
| Bridges (`iceberg_table`) | `bridge_communes_zip_codes`, `bridge_monument_communes`, `bridge_source_links`, `bridge_neighbour_communes_symmetric` | Polaris Iceberg `lakehouse.bridge_*`; full rebuild |

The dbt project defaults configure `+database: polaris`, `+schema: lakehouse`,
and `+materialized: iceberg_table`; SCD models override the materialization with
`iceberg_scd2`.

SCD Type 2 dimensions keep full history in Polaris with deterministic `id`,
`<entity>_entity_id`, `valid_from`, `valid_to`, `is_current`, and
`inserted_at`. The six SCD tables are documented in detail in
[`docs/scd2-migration.md`](../../../docs/scd2-migration.md).

Any model referencing an SCD dimension carries both the version FK (`<dim>_id`)
and the stable entity FK (`<dim>_entity_id`). Historical commune codes absent from the
current COG (`fact_income`, `fact_unemployment`) keep their stable entity key
and leave the version FK `NULL` until historical commune mapping is addressed;
these are documented as naming exceptions.

## Models

There are currently 23 dbt models: 21 Silver star-schema models plus two Gold marts (`mart_population_evolution`, `mart_commune_monument_stats`).

| Type | Name | Description |
|------|------|-------------|
| Dimension (SCD2) | `dim_communes` | Administrative dimension of all French communes including COM territories |
| Dimension (SCD2) | `dim_geography` | Spatial boundaries and geometry of all French communes |
| Dimension (SCD2) | `dim_zip_codes` | ZIP code to commune mapping |
| Bridge (SCD2) | `bridge_neighbour_communes` + `bridge_neighbour_communes_symmetric` | Canonical neighbouring commune pairs and symmetric lookup |
| Dimension (SCD2) | `dim_monument` | Historical monuments (Mérimée database) |
| Dimension (SCD2) | `dim_criminality_indicator` | Criminality offense indicator labels |
| Dimension | `dim_source` | Data source provenance (27 tracked sources with `source_type` / `data_types` labels) |
| Dimension | `dim_equipment` | Equipment type code-to-name mapping |
| Dimension | `dim_calendar` | Calendar dimension |
| Fact | `fact_population` | Historical population per commune |
| Fact | `fact_salaries` | Mean annual salary by sex (2023) |
| Fact | `fact_income` | Income, poverty, and inequality by commune/year |
| Fact | `fact_equipment` | Equipment/facility counts per commune |
| Fact | `fact_unemployment` | Unemployment/labor force statistics |
| Fact | `fact_criminality` | Crime statistics per commune/year/offense |
| Fact | `fact_classification_history` | Monument classification events |
| Bridge | `bridge_communes_zip_codes` | Many-to-many commune/ZIP relationships |
| Bridge | `bridge_monument_communes` | Many-to-many monument/commune relationships |
| Bridge | `bridge_source_links` | Row-level source provenance for all models |

Gold consumer marts are built separately under `dbt/models/gold/marts/`, for
example `mart_population_evolution` and `mart_commune_monument_stats`.

## Source Tracking

Every model links to `dim_source` via `bridge_source_links`, a row-level
provenance system:

- Source metadata lives in `config.yaml` (`downloads:`, `scrapers:`, `custom_parsers:`)
- `dim_source` is generated from YAML via `data_sources/dim_source/generate_sources.py`
- A single `bridge_source_links` master view (UNION ALL of 20 branches using
  `bridge_source_links_simple` / `bridge_source_links_mapped` macros) links each
  row to its source(s). SCD dimension branches include only current rows and use
  stable entity keys. `assert_bridge_source_links_coverage` enforces expected
  model/source pairs.

**Multi-source models:** `fact_population` and `mart_population_evolution` (5 sources each), `dim_geography` (5), `dim_labels` (7, placeholder). All others have 1 source each. `dim_source`, `bridge_source_links`, `bridge_neighbour_communes_symmetric` are technical/derived and intentionally exempt.

### Usage

**Join a fact row to its source(s):**

```sql
SELECT f.commune_id, f.commune_entity_id, f.year, f.population,
       s.source_name, s.organization, s.source_label
FROM polaris.lakehouse.fact_population f
JOIN polaris.lakehouse.bridge_source_links b
  ON b.target_table = 'fact_population'
  AND b.target_key = f.commune_entity_id || '|' || f.year
JOIN polaris.lakehouse.dim_source s ON b.source_id = s.id
WHERE f.commune_entity_id = '01001'
ORDER BY f.year;
```

**Table-level summary by source:**

```sql
SELECT s.source_name, s.organization, COUNT(*) AS rows_tracked
FROM polaris.lakehouse.bridge_source_links b
JOIN polaris.lakehouse.dim_source s ON b.source_id = s.id
GROUP BY s.source_name, s.organization
ORDER BY rows_tracked DESC;
```

**Single-row lookup (equipment):**

```sql
SELECT e.commune_entity_id, e.year, e.count,
       s.source_name, s.source_label
FROM polaris.lakehouse.fact_equipment e
JOIN polaris.lakehouse.bridge_source_links b
  ON b.target_table = 'fact_equipment'
  AND b.target_key = e.commune_entity_id || '|' || e.year || '|' || e.equipment_id
JOIN polaris.lakehouse.dim_source s ON b.source_id = s.id
WHERE e.commune_entity_id = '01001' AND e.year = 2022
LIMIT 5;
```

See [dbt documentation](https://enarroied.github.io/french_towns_lakehouse/docs/#!/overview) for full lineage.
