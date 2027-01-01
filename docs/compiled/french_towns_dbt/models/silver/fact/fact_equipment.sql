WITH equipment_base AS (
    SELECT
        GEO::CHAR(5)            AS id,
        TIME_PERIOD::INTEGER    AS year,
        FACILITY_TYPE           AS equipment_code,
        CAST(SUM(OBS_VALUE::INTEGER) AS BIGINT) AS count
    FROM read_csv_auto('s3://staging-current/equipment/bpe_*.csv', sample_size=-1, delim=';')
    WHERE GEO_OBJECT = 'COM'
      AND FACILITY_TYPE != '_T'
    GROUP BY GEO, TIME_PERIOD, FACILITY_TYPE
),
communes_current AS (
    SELECT commune_entity_id, id AS commune_id
    FROM "polaris"."lakehouse"."dim_communes"
    WHERE is_current
)
SELECT
    c.commune_id,
    e.id                                    AS commune_entity_id,
    e.year,
    e.year * 10000 + 101                    AS date_id,
    eq.equipment_type_id,
    1                   AS source_id,
    e.count
FROM equipment_base e
JOIN communes_current c
    ON e.id = c.commune_entity_id
LEFT JOIN "polaris"."lakehouse"."dim_equipment" eq
    ON e.equipment_code = eq.equipment_code
ORDER BY e.id, e.year, eq.equipment_type_id