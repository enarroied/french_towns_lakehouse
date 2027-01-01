


SELECT
    'dim_communes' AS model_name,
    id,
    CAST(commune_entity_id AS VARCHAR) AS entity_key,
    valid_from
FROM "polaris"."lakehouse"."dim_communes"
WHERE id IS NULL
   OR id <> md5(
        CAST(commune_entity_id AS VARCHAR) || '|' || CAST(valid_from AS VARCHAR)
   )

UNION ALL


SELECT
    'dim_geography' AS model_name,
    id,
    CAST(geography_entity_id AS VARCHAR) AS entity_key,
    valid_from
FROM "polaris"."lakehouse"."dim_geography"
WHERE id IS NULL
   OR id <> md5(
        CAST(geography_entity_id AS VARCHAR) || '|' || CAST(valid_from AS VARCHAR)
   )

UNION ALL


SELECT
    'dim_zip_codes' AS model_name,
    id,
    CAST(zip_code_entity_id AS VARCHAR) AS entity_key,
    valid_from
FROM "polaris"."lakehouse"."dim_zip_codes"
WHERE id IS NULL
   OR id <> md5(
        CAST(zip_code_entity_id AS VARCHAR) || '|' || CAST(valid_from AS VARCHAR)
   )

UNION ALL


SELECT
    'bridge_neighbour_communes' AS model_name,
    id,
    CAST(neighbour_entity_id AS VARCHAR) AS entity_key,
    valid_from
FROM "polaris"."lakehouse"."bridge_neighbour_communes"
WHERE id IS NULL
   OR id <> md5(
        CAST(neighbour_entity_id AS VARCHAR) || '|' || CAST(valid_from AS VARCHAR)
   )

UNION ALL


SELECT
    'dim_monument' AS model_name,
    id,
    CAST(monument_entity_id AS VARCHAR) AS entity_key,
    valid_from
FROM "polaris"."lakehouse"."dim_monument"
WHERE id IS NULL
   OR id <> md5(
        CAST(monument_entity_id AS VARCHAR) || '|' || CAST(valid_from AS VARCHAR)
   )

UNION ALL


SELECT
    'dim_criminality_indicator' AS model_name,
    id,
    CAST(criminality_indicator_entity_id AS VARCHAR) AS entity_key,
    valid_from
FROM "polaris"."lakehouse"."dim_criminality_indicator"
WHERE id IS NULL
   OR id <> md5(
        CAST(criminality_indicator_entity_id AS VARCHAR) || '|' || CAST(valid_from AS VARCHAR)
   )

