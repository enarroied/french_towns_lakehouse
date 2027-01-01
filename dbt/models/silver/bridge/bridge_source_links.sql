WITH links AS (
{{ bridge_source_links_simple('fact_population', "commune_entity_id || '|' || year", ['historical_population', 'family', 'migration', 'births', 'deaths']) }}
UNION ALL
{{ bridge_source_links_simple('fact_salaries', "commune_entity_id || '|' || year", ['salaries']) }}
UNION ALL
{{ bridge_source_links_simple('fact_equipment', "commune_entity_id || '|' || year || '|' || equipment_type_id", ['bpe']) }}
UNION ALL
{{ bridge_source_links_simple('fact_income', "commune_entity_id || '|' || year", ['filosofi_income']) }}
UNION ALL
{{ bridge_source_links_simple('fact_unemployment', "commune_entity_id || '|' || year", ['unemployment']) }}
UNION ALL
{{ bridge_source_links_simple('dim_communes', "commune_entity_id", ['cog_ensemble'], where_clause='t.is_current') }}
UNION ALL
{{ bridge_source_links_simple('dim_geography', "geography_entity_id", ['french_communes', 'mountain_zones', 'littoral', 'altitude', 'island_communes'], where_clause='t.is_current') }}
UNION ALL
{{ bridge_source_links_simple('dim_zip_codes', "zip_code_entity_id::VARCHAR", ['zip_codes'], where_clause='t.is_current') }}
UNION ALL
{{ bridge_source_links_simple('dim_equipment', "equipment_type_id::VARCHAR", ['dim_equipment']) }}
UNION ALL
{{ bridge_source_links_simple('dim_monument', "monument_entity_id", ['monuments_historiques'], where_clause='t.is_current') }}
UNION ALL
{{ bridge_source_links_simple('dim_calendar', "id::VARCHAR", ['dim_calendar']) }}
UNION ALL
{{ bridge_source_links_mapped('dim_labels', "id || '|' || COALESCE(label_type, '')", 'label_type', {
    'petites_cites': 'petites_cites',
    'villes_fleuries': 'villes_fleuries',
    'plus_beaux_villages': 'plus_beaux_villages',
    'villes_prudentes': 'villes_prudentes',
    'village_etape': 'village_etape',
    'famille_plus': 'famille_plus',
    'ville_sportive': 'ville_sportive',
}) }}
UNION ALL
{{ bridge_source_links_simple('dim_commune_monument_stats', "commune_entity_id", ['monuments_historiques']) }}
UNION ALL
{{ bridge_source_links_simple('bridge_communes_zip_codes', "commune_entity_id || '|' || zip_code_entity_id::VARCHAR", ['zip_codes']) }}
UNION ALL
{{ bridge_source_links_simple('bridge_monument_communes', "monument_reference || '|' || commune_code", ['monuments_historiques']) }}
UNION ALL
{{ bridge_source_links_simple('bridge_neighbour_communes', "neighbour_entity_id", ['french_communes'], where_clause='t.is_current') }}
UNION ALL
{{ bridge_source_links_simple('dim_criminality_indicateur', 'criminality_indicateur_entity_id::VARCHAR', ['criminality'], where_clause='t.is_current') }}
UNION ALL
{{ bridge_source_links_simple('fact_criminality', "commune_entity_id || '|' || annee || '|' || criminality_indicateur_entity_id", ['criminality']) }}
UNION ALL
{{ bridge_source_links_simple('fact_classification_history', "monument_entity_id || '|' || event_date || '|' || COALESCE(new_protection_level, '')", ['monuments_historiques']) }}
UNION ALL
{{ bridge_source_links_simple('mart_population_evolution', "commune_entity_id || '|' || year", ['historical_population', 'family', 'migration', 'births', 'deaths']) }}
)

SELECT
    ROW_NUMBER() OVER (
        ORDER BY target_table, target_key, source_id
    ) AS source_link_id,
    target_table,
    target_key,
    source_id
FROM links
