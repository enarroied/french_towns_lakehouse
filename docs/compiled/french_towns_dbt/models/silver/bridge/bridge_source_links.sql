WITH links AS (


SELECT
    'fact_population' AS target_table,
    commune_entity_id || '|' || year AS target_key,
    s.source_id
FROM "polaris"."lakehouse"."fact_population" t
CROSS JOIN (
    SELECT source_id FROM "polaris"."lakehouse"."dim_source"
    WHERE source_name IN ('historical_population', 'family', 'migration', 'births', 'deaths')
) s



UNION ALL


SELECT
    'fact_salaries' AS target_table,
    commune_entity_id || '|' || year AS target_key,
    s.source_id
FROM "polaris"."lakehouse"."fact_salaries" t
CROSS JOIN (
    SELECT source_id FROM "polaris"."lakehouse"."dim_source"
    WHERE source_name IN ('salaries')
) s



UNION ALL


SELECT
    'fact_equipment' AS target_table,
    commune_entity_id || '|' || year || '|' || equipment_type_id AS target_key,
    s.source_id
FROM "polaris"."lakehouse"."fact_equipment" t
CROSS JOIN (
    SELECT source_id FROM "polaris"."lakehouse"."dim_source"
    WHERE source_name IN ('bpe')
) s



UNION ALL


SELECT
    'dim_communes' AS target_table,
    commune_entity_id AS target_key,
    s.source_id
FROM "polaris"."lakehouse"."dim_communes" t
CROSS JOIN (
    SELECT source_id FROM "polaris"."lakehouse"."dim_source"
    WHERE source_name IN ('cog_ensemble')
) s

WHERE t.is_current



UNION ALL


SELECT
    'dim_geography' AS target_table,
    geography_entity_id AS target_key,
    s.source_id
FROM "polaris"."lakehouse"."dim_geography" t
CROSS JOIN (
    SELECT source_id FROM "polaris"."lakehouse"."dim_source"
    WHERE source_name IN ('french_communes')
) s

WHERE t.is_current



UNION ALL


SELECT
    'dim_zip_codes' AS target_table,
    zip_code_entity_id::VARCHAR AS target_key,
    s.source_id
FROM "polaris"."lakehouse"."dim_zip_codes" t
CROSS JOIN (
    SELECT source_id FROM "polaris"."lakehouse"."dim_source"
    WHERE source_name IN ('zip_codes')
) s

WHERE t.is_current



UNION ALL


SELECT
    'dim_equipment' AS target_table,
    equipment_type_id::VARCHAR AS target_key,
    s.source_id
FROM "polaris"."lakehouse"."dim_equipment" t
CROSS JOIN (
    SELECT source_id FROM "polaris"."lakehouse"."dim_source"
    WHERE source_name IN ('dim_equipment')
) s



UNION ALL



SELECT
    'dim_labels' AS target_table,
    id || '|' || COALESCE(label_type, '') AS target_key,
    m.source_id
FROM "polaris"."lakehouse"."dim_labels" t
JOIN (
    
    SELECT 'petites_cites' AS match_value, source_id FROM "polaris"."lakehouse"."dim_source" WHERE source_name = 'petites_cites'
    UNION ALL
    
    SELECT 'villes_fleuries' AS match_value, source_id FROM "polaris"."lakehouse"."dim_source" WHERE source_name = 'villes_fleuries'
    UNION ALL
    
    SELECT 'plus_beaux_villages' AS match_value, source_id FROM "polaris"."lakehouse"."dim_source" WHERE source_name = 'plus_beaux_villages'
    UNION ALL
    
    SELECT 'villes_prudentes' AS match_value, source_id FROM "polaris"."lakehouse"."dim_source" WHERE source_name = 'villes_prudentes'
    UNION ALL
    
    SELECT 'village_etape' AS match_value, source_id FROM "polaris"."lakehouse"."dim_source" WHERE source_name = 'village_etape'
    UNION ALL
    
    SELECT 'famille_plus' AS match_value, source_id FROM "polaris"."lakehouse"."dim_source" WHERE source_name = 'famille_plus'
    UNION ALL
    
    SELECT 'ville_sportive' AS match_value, source_id FROM "polaris"."lakehouse"."dim_source" WHERE source_name = 'ville_sportive'
    
    
) m ON t.label_type = m.match_value


UNION ALL


SELECT
    'bridge_communes_zip_codes' AS target_table,
    commune_entity_id || '|' || zip_code_entity_id::VARCHAR AS target_key,
    s.source_id
FROM "polaris"."lakehouse"."bridge_communes_zip_codes" t
CROSS JOIN (
    SELECT source_id FROM "polaris"."lakehouse"."dim_source"
    WHERE source_name IN ('zip_codes')
) s



UNION ALL


SELECT
    'dim_neighbour_communes' AS target_table,
    neighbour_entity_id AS target_key,
    s.source_id
FROM "polaris"."lakehouse"."dim_neighbour_communes" t
CROSS JOIN (
    SELECT source_id FROM "polaris"."lakehouse"."dim_source"
    WHERE source_name IN ('french_communes')
) s

WHERE t.is_current



UNION ALL


SELECT
    'dim_criminality_indicateur' AS target_table,
    criminality_indicateur_entity_id::VARCHAR AS target_key,
    s.source_id
FROM "polaris"."lakehouse"."dim_criminality_indicateur" t
CROSS JOIN (
    SELECT source_id FROM "polaris"."lakehouse"."dim_source"
    WHERE source_name IN ('criminality')
) s

WHERE t.is_current



UNION ALL


SELECT
    'fact_criminality' AS target_table,
    commune_entity_id || '|' || annee || '|' || criminality_indicateur_entity_id AS target_key,
    s.source_id
FROM "polaris"."lakehouse"."fact_criminality" t
CROSS JOIN (
    SELECT source_id FROM "polaris"."lakehouse"."dim_source"
    WHERE source_name IN ('criminality')
) s



)

SELECT
    ROW_NUMBER() OVER (
        ORDER BY target_table, target_key, source_id
    ) AS source_link_id,
    target_table,
    target_key,
    source_id
FROM links