{% set codgeo_column = resolve_versioned_column(
    source('french_towns', 'criminality'), 'CODGEO'
) %}

WITH raw AS (
    SELECT
        {{ codgeo_column }}::VARCHAR(5) AS commune_id,
        annee::INTEGER                  AS year,
        indicateur::VARCHAR(100)        AS indicator_name,
        nombre::INTEGER                 AS offense_count,
        taux_pour_mille::DOUBLE         AS offense_per_thousand,
        est_diffuse::VARCHAR(5)         AS publication_status,
        complement_info_nombre::DOUBLE  AS additional_offense_count,
        complement_info_taux::DOUBLE    AS additional_offense_per_thousand,
        insee_pop::INTEGER              AS population_count,
        insee_log::INTEGER              AS dwelling_count
    FROM {{ source('french_towns', 'criminality') }}
),

mapped AS (
    SELECT
        *,
        {{ map_commune_code('commune_id') }} AS commune_id_mapped
    FROM raw
),

aggregated AS (
    SELECT
        commune_id_mapped                              AS commune_id,
        year,
        indicator_name,
        CAST(SUM(offense_count) AS BIGINT)             AS offense_count,
        ROUND(
            SUM(offense_count) * 1000.0 / NULLIF(SUM(population_count), 0),
            2
        )                                              AS offense_per_thousand,
        CASE
            WHEN MAX(CASE WHEN publication_status = 'diff' THEN 1 ELSE 0 END) = 1
            THEN 'diff'
            ELSE 'ndiff'
        END                                            AS publication_status,
        CAST(SUM(additional_offense_count) AS DOUBLE)  AS additional_offense_count,
        ROUND(
            SUM(additional_offense_count) * 1000.0 / NULLIF(SUM(population_count), 0),
            2
        )                                              AS additional_offense_per_thousand,
        CAST(SUM(population_count) AS BIGINT)          AS population_count,
        CAST(SUM(dwelling_count) AS BIGINT)            AS dwelling_count
    FROM mapped
    GROUP BY commune_id_mapped, year, indicator_name
)

SELECT
    c.commune_id,
    a.commune_id AS commune_entity_id,
    a.year,
    a.year * 10000 + 101 AS calendar_id,
    i.id AS criminality_indicator_id,
    i.criminality_indicator_entity_id,
    a.offense_count,
    a.offense_per_thousand,
    a.publication_status,
    a.additional_offense_count,
    a.additional_offense_per_thousand,
    a.population_count,
    a.dwelling_count
FROM aggregated a
JOIN (
    SELECT id, criminality_indicator_entity_id, name_fr
    FROM {{ ref('dim_criminality_indicator') }}
    WHERE is_current
) i
    ON a.indicator_name = i.name_fr
JOIN (
    SELECT commune_entity_id, id AS commune_id
    FROM {{ ref('dim_communes') }}
    WHERE is_current
) c
    ON a.commune_id = c.commune_entity_id
ORDER BY a.commune_id, a.year, i.criminality_indicator_entity_id
