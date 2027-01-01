


SELECT
    'dim_communes' AS model_name,
    CAST(commune_entity_id AS VARCHAR) AS entity_key,
    valid_from,
    valid_to,
    is_current
FROM "polaris"."lakehouse"."dim_communes"
WHERE (is_current AND valid_to <> DATE '9999-12-31')
   OR (NOT is_current AND valid_to = DATE '9999-12-31')

UNION ALL


SELECT
    'dim_geography' AS model_name,
    CAST(geography_entity_id AS VARCHAR) AS entity_key,
    valid_from,
    valid_to,
    is_current
FROM "polaris"."lakehouse"."dim_geography"
WHERE (is_current AND valid_to <> DATE '9999-12-31')
   OR (NOT is_current AND valid_to = DATE '9999-12-31')

UNION ALL


SELECT
    'dim_zip_codes' AS model_name,
    CAST(zip_code_entity_id AS VARCHAR) AS entity_key,
    valid_from,
    valid_to,
    is_current
FROM "polaris"."lakehouse"."dim_zip_codes"
WHERE (is_current AND valid_to <> DATE '9999-12-31')
   OR (NOT is_current AND valid_to = DATE '9999-12-31')

UNION ALL


SELECT
    'bridge_neighbour_communes' AS model_name,
    CAST(neighbour_entity_id AS VARCHAR) AS entity_key,
    valid_from,
    valid_to,
    is_current
FROM "polaris"."lakehouse"."bridge_neighbour_communes"
WHERE (is_current AND valid_to <> DATE '9999-12-31')
   OR (NOT is_current AND valid_to = DATE '9999-12-31')

UNION ALL


SELECT
    'dim_monument' AS model_name,
    CAST(monument_entity_id AS VARCHAR) AS entity_key,
    valid_from,
    valid_to,
    is_current
FROM "polaris"."lakehouse"."dim_monument"
WHERE (is_current AND valid_to <> DATE '9999-12-31')
   OR (NOT is_current AND valid_to = DATE '9999-12-31')

UNION ALL


SELECT
    'dim_criminality_indicator' AS model_name,
    CAST(criminality_indicator_entity_id AS VARCHAR) AS entity_key,
    valid_from,
    valid_to,
    is_current
FROM "polaris"."lakehouse"."dim_criminality_indicator"
WHERE (is_current AND valid_to <> DATE '9999-12-31')
   OR (NOT is_current AND valid_to = DATE '9999-12-31')

