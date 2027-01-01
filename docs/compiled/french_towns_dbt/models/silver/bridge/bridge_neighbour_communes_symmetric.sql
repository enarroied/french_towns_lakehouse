SELECT
    from_commune_id,
    from_commune_entity_id,
    to_commune_id,
    to_commune_entity_id
FROM "polaris"."lakehouse"."bridge_neighbour_communes"
WHERE is_current
UNION ALL
SELECT
    to_commune_id,
    to_commune_entity_id,
    from_commune_id,
    from_commune_entity_id
FROM "polaris"."lakehouse"."bridge_neighbour_communes"
WHERE is_current