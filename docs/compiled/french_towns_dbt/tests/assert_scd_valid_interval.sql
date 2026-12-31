


SELECT
    'dim_communes' AS model_name,
    CAST(commune_entity_id AS VARCHAR) AS entity_key,
    valid_from,
    valid_to,
    is_current
FROM "polaris"."lakehouse"."dim_communes"
WHERE valid_to <= valid_from

UNION ALL


SELECT
    'dim_geography' AS model_name,
    CAST(geography_entity_id AS VARCHAR) AS entity_key,
    valid_from,
    valid_to,
    is_current
FROM "polaris"."lakehouse"."dim_geography"
WHERE valid_to <= valid_from

UNION ALL


SELECT
    'dim_zip_codes' AS model_name,
    CAST(zip_code_entity_id AS VARCHAR) AS entity_key,
    valid_from,
    valid_to,
    is_current
FROM "polaris"."lakehouse"."dim_zip_codes"
WHERE valid_to <= valid_from

UNION ALL


SELECT
    'dim_neighbour_communes' AS model_name,
    CAST(neighbour_entity_id AS VARCHAR) AS entity_key,
    valid_from,
    valid_to,
    is_current
FROM "polaris"."lakehouse"."dim_neighbour_communes"
WHERE valid_to <= valid_from

UNION ALL


SELECT
    'dim_monument' AS model_name,
    CAST(monument_entity_id AS VARCHAR) AS entity_key,
    valid_from,
    valid_to,
    is_current
FROM "polaris"."lakehouse"."dim_monument"
WHERE valid_to <= valid_from

UNION ALL


SELECT
    'dim_criminality_indicateur' AS model_name,
    CAST(criminality_indicateur_entity_id AS VARCHAR) AS entity_key,
    valid_from,
    valid_to,
    is_current
FROM "polaris"."lakehouse"."dim_criminality_indicateur"
WHERE valid_to <= valid_from

