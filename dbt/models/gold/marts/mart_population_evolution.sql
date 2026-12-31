{{ config(
    materialized='iceberg_table',
    database='polaris',
    schema='lakehouse',
    alias='mart_population_evolution'
) }}

WITH communes_current AS (
    SELECT
        id AS commune_id,
        commune_entity_id,
        name AS commune_name,
        department_code,
        department_name,
        region_code,
        region_name,
        territory_type,
        valid_from AS commune_valid_from
    FROM {{ ref('dim_communes') }}
    WHERE is_current
),

base AS (
    SELECT
        f.commune_entity_id,
        f.year,
        c.commune_id,
        c.commune_name,
        c.department_code,
        c.department_name,
        c.region_code,
        c.region_name,
        c.territory_type,
        c.commune_valid_from,
        f.population,
        f.year_evolution AS population_evolution,
        CASE
            WHEN f.year_evolution_percent IS NOT NULL
            THEN f.year_evolution_percent / 100.0
            ELSE NULL
        END AS population_evolution_rate
    FROM {{ ref('fact_population') }} f
    JOIN communes_current c
        ON f.commune_entity_id = c.commune_entity_id
)

SELECT
    md5(b.commune_entity_id || '|' || CAST(b.year AS VARCHAR)) AS id,
    b.commune_id,
    b.commune_entity_id,
    b.year,
    b.commune_name,
    b.department_code,
    b.department_name,
    b.region_code,
    b.region_name,
    b.territory_type,
    b.commune_valid_from,
    b.population,
    b.population_evolution,
    b.population_evolution_rate,
    RANK() OVER (
        PARTITION BY b.year, b.department_code
        ORDER BY b.population DESC NULLS LAST
    ) AS department_rank,
    RANK() OVER (
        PARTITION BY b.year, b.region_code
        ORDER BY b.population DESC NULLS LAST
    ) AS region_rank
FROM base b
