-- Every non-technical model should have provenance rows for its expected sources.
-- dim_labels is intentionally excluded while it is an empty placeholder.
WITH expected(target_table, source_name) AS (
    VALUES
        ('fact_population', 'historical_population'),
        ('fact_population', 'family'),
        ('fact_population', 'migration'),
        ('fact_population', 'births'),
        ('fact_population', 'deaths'),
        ('fact_salaries', 'salaries'),
        ('fact_equipment', 'bpe'),
        ('fact_income', 'filosofi_income'),
        ('fact_unemployment', 'unemployment'),
        ('dim_communes', 'cog_ensemble'),
        ('dim_geography', 'french_communes'),
        ('dim_geography', 'mountain_zones'),
        ('dim_geography', 'littoral'),
        ('dim_geography', 'altitude'),
        ('dim_geography', 'island_communes'),
        ('dim_zip_codes', 'zip_codes'),
        ('dim_equipment', 'dim_equipment'),
        ('dim_monument', 'monuments_historiques'),
        ('dim_calendar', 'dim_calendar'),
        ('mart_commune_monument_stats', 'monuments_historiques'),
        ('bridge_communes_zip_codes', 'zip_codes'),
        ('bridge_monument_communes', 'monuments_historiques'),
        ('bridge_neighbour_communes', 'french_communes'),
        ('dim_criminality_indicator', 'criminality'),
        ('fact_criminality', 'criminality'),
        ('fact_classification_history', 'monuments_historiques'),
        ('mart_population_evolution', 'historical_population'),
        ('mart_population_evolution', 'family'),
        ('mart_population_evolution', 'migration'),
        ('mart_population_evolution', 'births'),
        ('mart_population_evolution', 'deaths')
),
exempt(target_table) AS (
    VALUES
        ('dim_source'),
        ('bridge_source_links'),
        ('dim_labels'),
        ('bridge_neighbour_communes_symmetric')
),
actual AS (
    SELECT
        b.target_table,
        s.source_name,
        COUNT(*) AS link_count
    FROM "polaris"."lakehouse"."bridge_source_links" b
    JOIN "polaris"."lakehouse"."dim_source" s
        ON b.source_id = s.id
    GROUP BY 1, 2
),
missing_expected AS (
    SELECT
        e.target_table,
        e.source_name,
        0 AS link_count,
        'missing expected source link' AS failure_reason
    FROM expected e
    LEFT JOIN actual a
        ON e.target_table = a.target_table
       AND e.source_name = a.source_name
    WHERE a.link_count IS NULL
),
unexpected_targets AS (
    SELECT
        b.target_table,
        CAST(NULL AS VARCHAR) AS source_name,
        COUNT(*) AS link_count,
        'unexpected target_table in bridge_source_links' AS failure_reason
    FROM "polaris"."lakehouse"."bridge_source_links" b
    WHERE b.target_table NOT IN (SELECT target_table FROM expected)
      AND b.target_table NOT IN (SELECT target_table FROM exempt)
    GROUP BY 1
),
orphan_sources AS (
    SELECT
        b.target_table,
        CAST(NULL AS VARCHAR) AS source_name,
        COUNT(*) AS link_count,
        'source_id missing in dim_source' AS failure_reason
    FROM "polaris"."lakehouse"."bridge_source_links" b
    LEFT JOIN "polaris"."lakehouse"."dim_source" s
        ON b.source_id = s.id
    WHERE s.id IS NULL
    GROUP BY 1
)

SELECT * FROM missing_expected
UNION ALL
SELECT * FROM unexpected_targets
UNION ALL
SELECT * FROM orphan_sources