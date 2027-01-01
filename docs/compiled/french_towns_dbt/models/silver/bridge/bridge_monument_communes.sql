WITH source AS (
    SELECT
        reference::VARCHAR(10) AS monument_entity_id,
        cog_insee_lors_de_la_protection AS raw_insee_codes
    FROM ST_Read(
        
    
    
        's3://staging-current/cultural_heritage/monuments_historiques_*.geojson'
    

    )
),

exploded AS (
    SELECT
        monument_entity_id,
        UNNEST(raw_insee_codes) AS raw_code
    FROM source
),

cleaned AS (
    SELECT
        monument_entity_id,
        CASE
            WHEN raw_code LIKE '%:%'
                THEN trim(split_part(raw_code, ':', 1))
            ELSE trim(raw_code, ' "')
        END AS raw_commune_code
    FROM exploded
    WHERE trim(raw_code, ' "') != ''
),

mapped AS (
    SELECT DISTINCT
        monument_entity_id,
        
    
    CASE
        WHEN raw_commune_code ~ '^751[0-9]{2}$' THEN '75056'
        WHEN raw_commune_code ~ '^6938[0-9]$'  THEN '69123'
        WHEN raw_commune_code ~ '^132[0-9]{2}$' THEN '13055'
        ELSE raw_commune_code
    END
 AS commune_entity_id
    FROM cleaned
    WHERE raw_commune_code ~ '^[0-9A-B]{5}$'
),

ranked AS (
    SELECT
        monument_entity_id,
        commune_entity_id,
        ROW_NUMBER() OVER (
            PARTITION BY monument_entity_id ORDER BY commune_entity_id
        ) = 1 AS is_primary
    FROM mapped
),

monuments_current AS (
    SELECT
        monument_entity_id,
        id AS monument_id
    FROM "polaris"."lakehouse"."dim_monument"
    WHERE is_current
),

communes_current AS (
    SELECT
        commune_entity_id,
        id AS commune_id
    FROM "polaris"."lakehouse"."dim_communes"
    WHERE is_current
)

SELECT
    md5(r.monument_entity_id || '|' || r.commune_entity_id) AS id,
    m.monument_id,
    r.monument_entity_id,
    c.commune_id,
    r.commune_entity_id,
    r.is_primary,
    c.commune_entity_id IS NOT NULL AS is_commune_known
FROM ranked r
JOIN monuments_current m
    ON r.monument_entity_id = m.monument_entity_id
LEFT JOIN communes_current c
    ON r.commune_entity_id = c.commune_entity_id