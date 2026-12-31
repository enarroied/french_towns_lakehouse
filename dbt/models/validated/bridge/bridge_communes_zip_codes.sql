{{ config(
    materialized='external',
    location='s3://validated/' ~ this.name ~ '.parquet'
) }}

WITH mapped AS (
    SELECT
        CASE
            -- Paris, Marseille and Lyon have several codes in post office records
            WHEN Code_postal::INTEGER BETWEEN 75000 AND 75999 THEN '75056'
            WHEN Code_postal::INTEGER BETWEEN 13000 AND 13020 THEN '13055'
            WHEN Code_postal::INTEGER BETWEEN 69001 AND 69010 THEN '69123'
            ELSE "#Code_commune_INSEE"::CHAR(5)
        END AS commune_entity_id,
        Code_postal::INTEGER AS zip_code_entity_id,
        Code_postal::CHAR(5) AS zip_code_char
    FROM {{ source('french_towns', 'zip_codes') }}
)

SELECT DISTINCT
    m.commune_entity_id,
    m.zip_code_entity_id,
    m.zip_code_char
FROM mapped m
JOIN (
    SELECT DISTINCT commune_entity_id
    FROM {{ ref('dim_communes') }}
    WHERE is_current
) c
    ON m.commune_entity_id = c.commune_entity_id
JOIN (
    SELECT DISTINCT zip_code_entity_id
    FROM {{ ref('dim_zip_codes') }}
    WHERE is_current
) z
    ON m.zip_code_entity_id = z.zip_code_entity_id
