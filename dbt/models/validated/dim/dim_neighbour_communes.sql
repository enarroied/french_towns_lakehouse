{{ config(
    materialized='iceberg_scd2',
    database='polaris',
    schema='lakehouse',
    alias='dim_neighbour_communes',
    scd_entity_key='neighbour_entity_id',
    tags=['scd2']
) }}

WITH prepare_join AS (
    SELECT
        g.geography_entity_id AS id,
        ST_GeomFromWKB(g.geometry_wkb) AS geometry,
        c.department_code,
        c.flag_corsica,
        c.flag_metropole,
        ST_Envelope(ST_GeomFromWKB(g.geometry_wkb)) AS bbox
    FROM {{ ref('dim_geography') }} g
    JOIN {{ ref('dim_communes') }} c
        ON g.geography_entity_id = c.commune_entity_id
    WHERE g.is_current
      AND c.is_current
),
suspected AS (
    SELECT
        a.id AS parcel_id,
        a.geometry AS geometry_a,
        b.id AS neighbor_id,
        b.geometry AS geometry_b
    FROM prepare_join a
    JOIN prepare_join b ON ST_Intersects(a.bbox, b.bbox)
    WHERE a.id != b.id
      AND a.flag_corsica = b.flag_corsica
      AND a.flag_metropole = b.flag_metropole
      AND CASE
              WHEN a.flag_metropole = 1 AND b.flag_metropole = 1
              THEN a.department_code = b.department_code
          END
)
SELECT
    parcel_id || '|' || neighbor_id AS neighbour_entity_id,
    parcel_id,
    neighbor_id
FROM suspected
WHERE ST_Intersects(geometry_a, geometry_b) IS TRUE
