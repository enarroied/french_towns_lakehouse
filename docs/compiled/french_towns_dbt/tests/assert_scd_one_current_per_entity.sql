


SELECT
    'dim_communes' AS model_name,
    CAST(commune_entity_id AS VARCHAR) AS entity_key,
    COUNT(*) FILTER (WHERE is_current) AS current_version_count
FROM "polaris"."lakehouse"."dim_communes"
GROUP BY 1, 2
HAVING SUM(CASE WHEN is_current THEN 1 ELSE 0 END) <> 1

UNION ALL


SELECT
    'dim_geography' AS model_name,
    CAST(geography_entity_id AS VARCHAR) AS entity_key,
    COUNT(*) FILTER (WHERE is_current) AS current_version_count
FROM "polaris"."lakehouse"."dim_geography"
GROUP BY 1, 2
HAVING SUM(CASE WHEN is_current THEN 1 ELSE 0 END) <> 1

UNION ALL


SELECT
    'dim_zip_codes' AS model_name,
    CAST(zip_code_entity_id AS VARCHAR) AS entity_key,
    COUNT(*) FILTER (WHERE is_current) AS current_version_count
FROM "polaris"."lakehouse"."dim_zip_codes"
GROUP BY 1, 2
HAVING SUM(CASE WHEN is_current THEN 1 ELSE 0 END) <> 1

UNION ALL


SELECT
    'bridge_neighbour_communes' AS model_name,
    CAST(neighbour_entity_id AS VARCHAR) AS entity_key,
    COUNT(*) FILTER (WHERE is_current) AS current_version_count
FROM "polaris"."lakehouse"."bridge_neighbour_communes"
GROUP BY 1, 2
HAVING SUM(CASE WHEN is_current THEN 1 ELSE 0 END) <> 1

UNION ALL


SELECT
    'dim_monument' AS model_name,
    CAST(monument_entity_id AS VARCHAR) AS entity_key,
    COUNT(*) FILTER (WHERE is_current) AS current_version_count
FROM "polaris"."lakehouse"."dim_monument"
GROUP BY 1, 2
HAVING SUM(CASE WHEN is_current THEN 1 ELSE 0 END) <> 1

UNION ALL


SELECT
    'dim_criminality_indicator' AS model_name,
    CAST(criminality_indicator_entity_id AS VARCHAR) AS entity_key,
    COUNT(*) FILTER (WHERE is_current) AS current_version_count
FROM "polaris"."lakehouse"."dim_criminality_indicator"
GROUP BY 1, 2
HAVING SUM(CASE WHEN is_current THEN 1 ELSE 0 END) <> 1

