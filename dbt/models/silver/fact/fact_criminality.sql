{% set codgeo_column = resolve_versioned_column(
    source('french_towns', 'criminality'), 'CODGEO'
) %}

WITH raw AS (
    SELECT
        {{ codgeo_column }}::VARCHAR(5) AS commune_id,
        annee::INTEGER            AS annee,
        indicateur::VARCHAR(100)  AS indicateur,
        nombre::INTEGER           AS nombre,
        taux_pour_mille::DOUBLE   AS taux_pour_mille,
        est_diffuse::VARCHAR(5)   AS est_diffuse,
        complement_info_nombre::DOUBLE AS complement_info_nombre,
        complement_info_taux::DOUBLE   AS complement_info_taux,
        insee_pop::INTEGER        AS insee_pop,
        insee_log::INTEGER        AS insee_log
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
        commune_id_mapped                            AS commune_id,
        annee,
        indicateur,
        CAST(SUM(nombre) AS BIGINT)                  AS nombre,
        ROUND(
            SUM(nombre) * 1000.0 / NULLIF(SUM(insee_pop), 0),
            2
        )                                            AS taux_pour_mille,
        CASE
            WHEN MAX(CASE WHEN est_diffuse = 'diff' THEN 1 ELSE 0 END) = 1
            THEN 'diff'
            ELSE 'ndiff'
        END                                          AS est_diffuse,
        CAST(SUM(complement_info_nombre) AS DOUBLE)  AS complement_info_nombre,
        ROUND(
            SUM(complement_info_nombre) * 1000.0 / NULLIF(SUM(insee_pop), 0),
            2
        )                                            AS complement_info_taux,
        CAST(SUM(insee_pop) AS BIGINT)               AS insee_pop,
        CAST(SUM(insee_log) AS BIGINT)               AS insee_log
    FROM mapped
    GROUP BY commune_id_mapped, annee, indicateur
)

SELECT
    c.commune_id,
    a.commune_id AS commune_entity_id,
    a.annee,
    a.annee * 10000 + 101 AS calendar_id,
    i.id AS criminality_indicateur_id,
    i.criminality_indicateur_entity_id,
    a.nombre,
    a.taux_pour_mille,
    a.est_diffuse,
    a.complement_info_nombre,
    a.complement_info_taux,
    a.insee_pop,
    a.insee_log
FROM aggregated a
JOIN (
    SELECT id, criminality_indicateur_entity_id, name_fr
    FROM {{ ref('dim_criminality_indicateur') }}
    WHERE is_current
) i
    ON a.indicateur = i.name_fr
JOIN (
    SELECT commune_entity_id, id AS commune_id
    FROM {{ ref('dim_communes') }}
    WHERE is_current
) c
    ON a.commune_id = c.commune_entity_id
ORDER BY a.commune_id, a.annee, i.criminality_indicateur_entity_id
