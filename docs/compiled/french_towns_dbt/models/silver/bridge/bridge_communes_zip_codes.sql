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
    FROM read_csv_auto('s3://staging-current/geography/zip_codes_*.csv', sample_size=-1, encoding='latin-1', delim=';')
),
communes_current AS (
    SELECT
        commune_entity_id,
        id AS commune_id
    FROM "polaris"."lakehouse"."dim_communes"
    WHERE is_current
),
zip_codes_current AS (
    SELECT
        zip_code_entity_id,
        id AS zip_code_id
    FROM "polaris"."lakehouse"."dim_zip_codes"
    WHERE is_current
)
SELECT DISTINCT
    md5(m.commune_entity_id || '|' || CAST(m.zip_code_entity_id AS VARCHAR)) AS id,
    c.commune_id,
    m.commune_entity_id,
    z.zip_code_id,
    m.zip_code_entity_id,
    m.zip_code_char
FROM mapped m
JOIN communes_current c
    ON m.commune_entity_id = c.commune_entity_id
JOIN zip_codes_current z
    ON m.zip_code_entity_id = z.zip_code_entity_id