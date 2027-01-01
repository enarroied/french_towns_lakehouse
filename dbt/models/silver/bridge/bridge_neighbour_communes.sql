{{ config(
    materialized='iceberg_scd2',
    scd_entity_key='neighbour_entity_id',
    tags=['scd2']
) }}

WITH prepare_join AS (
    SELECT
        g.geography_entity_id AS commune_entity_id,
        c.id AS commune_id,
        ST_GeomFromWKB(g.geometry_wkb) AS geometry,
        ST_Envelope(ST_GeomFromWKB(g.geometry_wkb)) AS bbox
    FROM {{ ref('dim_geography') }} g
    JOIN {{ ref('dim_communes') }} c
        ON g.geography_entity_id = c.commune_entity_id
    WHERE g.is_current
      AND c.is_current
),
suspected AS (
    SELECT
        a.commune_entity_id AS from_commune_entity_id,
        a.commune_id AS from_commune_id,
        a.geometry AS from_geometry,
        b.commune_entity_id AS to_commune_entity_id,
        b.commune_id AS to_commune_id,
        b.geometry AS to_geometry
    FROM prepare_join a
    JOIN prepare_join b
        ON ST_Intersects(a.bbox, b.bbox)
    WHERE a.commune_entity_id < b.commune_entity_id
)
SELECT
    from_commune_entity_id || '|' || to_commune_entity_id AS neighbour_entity_id,
    from_commune_entity_id,
    from_commune_id,
    to_commune_entity_id,
    to_commune_id
FROM suspected
WHERE ST_Intersects(from_geometry, to_geometry) IS TRUE
