-- Ensure Paris (75056), Lyon (69123), Marseille (13055) survive mapping in
-- current dim_communes and in every commune-scoped model that requires them.
-- Models opt down via meta.plm_communes (warning|not_required) with a reason;
-- metadata errors also fail this test.

-- depends_on: "polaris"."lakehouse"."dim_communes"

-- depends_on: "polaris"."lakehouse"."dim_geography"

-- depends_on: "polaris"."lakehouse"."dim_monument"

-- depends_on: "polaris"."lakehouse"."fact_population"

-- depends_on: "polaris"."lakehouse"."fact_salaries"

-- depends_on: "polaris"."lakehouse"."fact_equipment"

-- depends_on: "polaris"."lakehouse"."fact_income"

-- depends_on: "polaris"."lakehouse"."fact_unemployment"

-- depends_on: "polaris"."lakehouse"."fact_criminality"

-- depends_on: "polaris"."lakehouse"."bridge_communes_zip_codes"

-- depends_on: "polaris"."lakehouse"."bridge_monument_communes"

-- depends_on: "polaris"."lakehouse"."bridge_neighbour_communes"

-- depends_on: "polaris"."lakehouse"."bridge_neighbour_communes_symmetric"

-- depends_on: "polaris"."lakehouse"."mart_population_evolution"

-- depends_on: "polaris"."lakehouse"."mart_commune_monument_stats"

WITH dim_check AS (
    
    
    SELECT
        'dim_communes' AS model_name,
        '75056' AS commune_code,
        'Paris' AS commune_name,
        'missing current dim_communes row' AS failure_reason
    WHERE NOT EXISTS (
        SELECT 1
        FROM "polaris"."lakehouse"."dim_communes"
        WHERE is_current
          AND commune_entity_id = '75056'
    )
    UNION ALL
    
    
    SELECT
        'dim_communes' AS model_name,
        '69123' AS commune_code,
        'Lyon' AS commune_name,
        'missing current dim_communes row' AS failure_reason
    WHERE NOT EXISTS (
        SELECT 1
        FROM "polaris"."lakehouse"."dim_communes"
        WHERE is_current
          AND commune_entity_id = '69123'
    )
    UNION ALL
    
    
    SELECT
        'dim_communes' AS model_name,
        '13055' AS commune_code,
        'Marseille' AS commune_name,
        'missing current dim_communes row' AS failure_reason
    WHERE NOT EXISTS (
        SELECT 1
        FROM "polaris"."lakehouse"."dim_communes"
        WHERE is_current
          AND commune_entity_id = '13055'
    )
    
    
),
model_check AS (
    
    
    
    

    
        
        
        
        
        
        
            
                
            
                
                    
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
        

        
        
            
            
            
            
            

            

            

            

            
                
                    
                    
                    
                        
                    
                    
                    
                    
                
                    
                    
                    
                        
                    
                    
                    
                    
                
                    
                    
                    
                        
                    
                    
                    
                    
                
            
        
    
        
        
        
        
        
        
            
                
            
                
                    
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
        

        
        
            
            
            
            
            

            

            

            

            
                
                    
                    
                    
                        
                    
                    
                    
                    
                
                    
                    
                    
                        
                    
                    
                    
                    
                
                    
                    
                    
                        
                    
                    
                    
                    
                
            
        
    
        
        
        
        
        
        
            
                
            
                
                    
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
        

        
        
            
            
            
            
            

            

            

            

            
                
                    
                    
                    
                        
                    
                    
                    
                    
                
                    
                    
                    
                        
                    
                    
                    
                    
                
                    
                    
                    
                        
                    
                    
                    
                    
                
            
        
    
        
        
        
        
        
        
            
                
            
                
                    
                
            
                
            
                
            
                
            
                
            
                
            
        

        
        
            
            
            
            
            

            

            

            

            
                
                    
                    
                    
                        
                    
                    
                    
                    
                
                    
                    
                    
                        
                    
                    
                    
                    
                
                    
                    
                    
                        
                    
                    
                    
                    
                
            
        
    
        
        
        
        
        
        
            
                
            
                
                    
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
        

        
        
            
            
            
            
            

            

            

            

            
                
                    
                    
                    
                        
                    
                    
                    
                    
                
                    
                    
                    
                        
                    
                    
                    
                    
                
                    
                    
                    
                        
                    
                    
                    
                    
                
            
        
    
        
        
        
        
        
        
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
        

        
        
    
        
        
        
        
        
        
            
                
            
                
                    
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
        

        
        
            
            
            
            
            

            

            

            

            
                
                    
                    
                    
                        
                    
                    
                    
                    
                
                    
                    
                    
                        
                    
                    
                    
                    
                
                    
                    
                    
                        
                    
                    
                    
                    
                
            
        
    
        
        
        
        
        
        
            
                
            
                
            
                
                    
                
            
                
            
                
            
                
            
        

        
        
            
            
            
            
            

            

            

            

            
                
                    
                    
                    
                        
                    
                    
                    
                    
                
                    
                    
                    
                        
                    
                    
                    
                    
                
                    
                    
                    
                        
                    
                    
                    
                    
                
            
        
    
        
        
        
        
        
        
            
                
            
                
            
                
            
                
            
                
            
                
            
                
                    
                
            
                
            
                
                    
                
            
                
            
        

        
        
            
            
            
            
            

            

            

            

            
                
                    
                    
                    
                        
                    
                        
                    
                    
                    
                    
                
                    
                    
                    
                        
                    
                        
                    
                    
                    
                    
                
                    
                    
                    
                        
                    
                        
                    
                    
                    
                    
                
            
        
    
        
        
        
        
        
        
            
                
            
                
            
                
            
                
            
        

        
        
    
        
        
        
        
        
        
            
                
            
                
                    
                
            
                
            
                
                    
                
            
        

        
        
            
            
            
            
            

            

            

            

            
                
                    
                    
                    
                        
                    
                        
                    
                    
                    
                    
                
                    
                    
                    
                        
                    
                        
                    
                    
                    
                    
                
                    
                    
                    
                        
                    
                        
                    
                    
                    
                    
                
            
        
    
        
        
        
        
        
        
            
                
            
                
            
                
            
                
            
                
                    
                
            
                
            
                
            
        

        
        
            
            
            
            
            

            

            

            

            
                
                    
                    
                    
                        
                    
                    
                    
                    
                
                    
                    
                    
                        
                    
                    
                    
                    
                
                    
                    
                    
                        
                    
                    
                    
                    
                
            
        
    
        
        
        
        
        
        
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
        

        
        
    
        
        
        
        
        
        
            
                
            
        

        
        
            
            
            
            
            

            

            

            

            
        
    
        
        
        
        
        
        
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
        

        
        
    
        
        
        
        
        
        
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
        

        
        
    
        
        
        
        
        
        
            
                
            
                
            
                
            
        

        
        
    
        
        
        
        
        
        
            
                
            
                
                    
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
        

        
        
    
        
        
        
        
        
        
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
        

        
        
    
        
        
        
        
        
        
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
        

        
        
    
        
        
        
        
        
        
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
                    
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
        

        
        
            
            
            
            
            

            

            

            

            
                
                    
                    
                    
                        
                    
                    
                    
                    
                
                    
                    
                    
                        
                    
                    
                    
                    
                
                    
                    
                    
                        
                    
                    
                    
                    
                
            
        
    
        
        
        
        
        
        
            
                
            
                
            
                
                    
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
        

        
        
            
            
            
            
            

            

            

            

            
                
                    
                    
                    
                        
                    
                    
                    
                    
                
                    
                    
                    
                        
                    
                    
                    
                    
                
                    
                    
                    
                        
                    
                    
                    
                    
                
            
        
    
        
        
        
        
        
        
            
                
            
                
            
                
                    
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
                
            
        

        
        
            
            
            
            
            

            

            

            

            
                
                    
                    
                    
                        
                    
                    
                    
                    
                
                    
                    
                    
                        
                    
                    
                    
                    
                
                    
                    
                    
                        
                    
                    
                    
                    
                
            
        
    

    

SELECT
    'fact_income' AS model_name,
    '75056' AS commune_code,
    'Paris' AS commune_name,
    'missing required PLM commune' AS failure_reason
WHERE NOT EXISTS (
    SELECT 1
    FROM "polaris"."lakehouse"."fact_income"
    WHERE ((commune_entity_id = '75056'))
    
)
                    
UNION ALL

SELECT
    'fact_income' AS model_name,
    '69123' AS commune_code,
    'Lyon' AS commune_name,
    'missing required PLM commune' AS failure_reason
WHERE NOT EXISTS (
    SELECT 1
    FROM "polaris"."lakehouse"."fact_income"
    WHERE ((commune_entity_id = '69123'))
    
)
                    
UNION ALL

SELECT
    'fact_income' AS model_name,
    '13055' AS commune_code,
    'Marseille' AS commune_name,
    'missing required PLM commune' AS failure_reason
WHERE NOT EXISTS (
    SELECT 1
    FROM "polaris"."lakehouse"."fact_income"
    WHERE ((commune_entity_id = '13055'))
    
)
                    
UNION ALL

SELECT
    'fact_unemployment' AS model_name,
    '75056' AS commune_code,
    'Paris' AS commune_name,
    'missing required PLM commune' AS failure_reason
WHERE NOT EXISTS (
    SELECT 1
    FROM "polaris"."lakehouse"."fact_unemployment"
    WHERE ((commune_entity_id = '75056'))
    
)
                    
UNION ALL

SELECT
    'fact_unemployment' AS model_name,
    '69123' AS commune_code,
    'Lyon' AS commune_name,
    'missing required PLM commune' AS failure_reason
WHERE NOT EXISTS (
    SELECT 1
    FROM "polaris"."lakehouse"."fact_unemployment"
    WHERE ((commune_entity_id = '69123'))
    
)
                    
UNION ALL

SELECT
    'fact_unemployment' AS model_name,
    '13055' AS commune_code,
    'Marseille' AS commune_name,
    'missing required PLM commune' AS failure_reason
WHERE NOT EXISTS (
    SELECT 1
    FROM "polaris"."lakehouse"."fact_unemployment"
    WHERE ((commune_entity_id = '13055'))
    
)
                    
UNION ALL

SELECT
    'fact_criminality' AS model_name,
    '75056' AS commune_code,
    'Paris' AS commune_name,
    'missing required PLM commune' AS failure_reason
WHERE NOT EXISTS (
    SELECT 1
    FROM "polaris"."lakehouse"."fact_criminality"
    WHERE ((commune_entity_id = '75056'))
    
)
                    
UNION ALL

SELECT
    'fact_criminality' AS model_name,
    '69123' AS commune_code,
    'Lyon' AS commune_name,
    'missing required PLM commune' AS failure_reason
WHERE NOT EXISTS (
    SELECT 1
    FROM "polaris"."lakehouse"."fact_criminality"
    WHERE ((commune_entity_id = '69123'))
    
)
                    
UNION ALL

SELECT
    'fact_criminality' AS model_name,
    '13055' AS commune_code,
    'Marseille' AS commune_name,
    'missing required PLM commune' AS failure_reason
WHERE NOT EXISTS (
    SELECT 1
    FROM "polaris"."lakehouse"."fact_criminality"
    WHERE ((commune_entity_id = '13055'))
    
)
                    
UNION ALL

SELECT
    'fact_equipment' AS model_name,
    '75056' AS commune_code,
    'Paris' AS commune_name,
    'missing required PLM commune' AS failure_reason
WHERE NOT EXISTS (
    SELECT 1
    FROM "polaris"."lakehouse"."fact_equipment"
    WHERE ((commune_entity_id = '75056'))
    
)
                    
UNION ALL

SELECT
    'fact_equipment' AS model_name,
    '69123' AS commune_code,
    'Lyon' AS commune_name,
    'missing required PLM commune' AS failure_reason
WHERE NOT EXISTS (
    SELECT 1
    FROM "polaris"."lakehouse"."fact_equipment"
    WHERE ((commune_entity_id = '69123'))
    
)
                    
UNION ALL

SELECT
    'fact_equipment' AS model_name,
    '13055' AS commune_code,
    'Marseille' AS commune_name,
    'missing required PLM commune' AS failure_reason
WHERE NOT EXISTS (
    SELECT 1
    FROM "polaris"."lakehouse"."fact_equipment"
    WHERE ((commune_entity_id = '13055'))
    
)
                    
UNION ALL

SELECT
    'fact_population' AS model_name,
    '75056' AS commune_code,
    'Paris' AS commune_name,
    'missing required PLM commune' AS failure_reason
WHERE NOT EXISTS (
    SELECT 1
    FROM "polaris"."lakehouse"."fact_population"
    WHERE ((commune_entity_id = '75056'))
    
)
                    
UNION ALL

SELECT
    'fact_population' AS model_name,
    '69123' AS commune_code,
    'Lyon' AS commune_name,
    'missing required PLM commune' AS failure_reason
WHERE NOT EXISTS (
    SELECT 1
    FROM "polaris"."lakehouse"."fact_population"
    WHERE ((commune_entity_id = '69123'))
    
)
                    
UNION ALL

SELECT
    'fact_population' AS model_name,
    '13055' AS commune_code,
    'Marseille' AS commune_name,
    'missing required PLM commune' AS failure_reason
WHERE NOT EXISTS (
    SELECT 1
    FROM "polaris"."lakehouse"."fact_population"
    WHERE ((commune_entity_id = '13055'))
    
)
                    
UNION ALL

SELECT
    'fact_salaries' AS model_name,
    '75056' AS commune_code,
    'Paris' AS commune_name,
    'missing required PLM commune' AS failure_reason
WHERE NOT EXISTS (
    SELECT 1
    FROM "polaris"."lakehouse"."fact_salaries"
    WHERE ((commune_entity_id = '75056'))
    
)
                    
UNION ALL

SELECT
    'fact_salaries' AS model_name,
    '69123' AS commune_code,
    'Lyon' AS commune_name,
    'missing required PLM commune' AS failure_reason
WHERE NOT EXISTS (
    SELECT 1
    FROM "polaris"."lakehouse"."fact_salaries"
    WHERE ((commune_entity_id = '69123'))
    
)
                    
UNION ALL

SELECT
    'fact_salaries' AS model_name,
    '13055' AS commune_code,
    'Marseille' AS commune_name,
    'missing required PLM commune' AS failure_reason
WHERE NOT EXISTS (
    SELECT 1
    FROM "polaris"."lakehouse"."fact_salaries"
    WHERE ((commune_entity_id = '13055'))
    
)
                    
UNION ALL

SELECT
    'bridge_communes_zip_codes' AS model_name,
    '75056' AS commune_code,
    'Paris' AS commune_name,
    'missing required PLM commune' AS failure_reason
WHERE NOT EXISTS (
    SELECT 1
    FROM "polaris"."lakehouse"."bridge_communes_zip_codes"
    WHERE ((commune_entity_id = '75056'))
    
)
                    
UNION ALL

SELECT
    'bridge_communes_zip_codes' AS model_name,
    '69123' AS commune_code,
    'Lyon' AS commune_name,
    'missing required PLM commune' AS failure_reason
WHERE NOT EXISTS (
    SELECT 1
    FROM "polaris"."lakehouse"."bridge_communes_zip_codes"
    WHERE ((commune_entity_id = '69123'))
    
)
                    
UNION ALL

SELECT
    'bridge_communes_zip_codes' AS model_name,
    '13055' AS commune_code,
    'Marseille' AS commune_name,
    'missing required PLM commune' AS failure_reason
WHERE NOT EXISTS (
    SELECT 1
    FROM "polaris"."lakehouse"."bridge_communes_zip_codes"
    WHERE ((commune_entity_id = '13055'))
    
)
                    
UNION ALL

SELECT
    'bridge_neighbour_communes' AS model_name,
    '75056' AS commune_code,
    'Paris' AS commune_name,
    'missing required PLM commune' AS failure_reason
WHERE NOT EXISTS (
    SELECT 1
    FROM "polaris"."lakehouse"."bridge_neighbour_communes"
    WHERE ((from_commune_entity_id = '75056') OR (to_commune_entity_id = '75056'))
    AND is_current
)
                    
UNION ALL

SELECT
    'bridge_neighbour_communes' AS model_name,
    '69123' AS commune_code,
    'Lyon' AS commune_name,
    'missing required PLM commune' AS failure_reason
WHERE NOT EXISTS (
    SELECT 1
    FROM "polaris"."lakehouse"."bridge_neighbour_communes"
    WHERE ((from_commune_entity_id = '69123') OR (to_commune_entity_id = '69123'))
    AND is_current
)
                    
UNION ALL

SELECT
    'bridge_neighbour_communes' AS model_name,
    '13055' AS commune_code,
    'Marseille' AS commune_name,
    'missing required PLM commune' AS failure_reason
WHERE NOT EXISTS (
    SELECT 1
    FROM "polaris"."lakehouse"."bridge_neighbour_communes"
    WHERE ((from_commune_entity_id = '13055') OR (to_commune_entity_id = '13055'))
    AND is_current
)
                    
UNION ALL

SELECT
    'bridge_neighbour_communes_symmetric' AS model_name,
    '75056' AS commune_code,
    'Paris' AS commune_name,
    'missing required PLM commune' AS failure_reason
WHERE NOT EXISTS (
    SELECT 1
    FROM "polaris"."lakehouse"."bridge_neighbour_communes_symmetric"
    WHERE ((from_commune_entity_id = '75056') OR (to_commune_entity_id = '75056'))
    
)
                    
UNION ALL

SELECT
    'bridge_neighbour_communes_symmetric' AS model_name,
    '69123' AS commune_code,
    'Lyon' AS commune_name,
    'missing required PLM commune' AS failure_reason
WHERE NOT EXISTS (
    SELECT 1
    FROM "polaris"."lakehouse"."bridge_neighbour_communes_symmetric"
    WHERE ((from_commune_entity_id = '69123') OR (to_commune_entity_id = '69123'))
    
)
                    
UNION ALL

SELECT
    'bridge_neighbour_communes_symmetric' AS model_name,
    '13055' AS commune_code,
    'Marseille' AS commune_name,
    'missing required PLM commune' AS failure_reason
WHERE NOT EXISTS (
    SELECT 1
    FROM "polaris"."lakehouse"."bridge_neighbour_communes_symmetric"
    WHERE ((from_commune_entity_id = '13055') OR (to_commune_entity_id = '13055'))
    
)
                    
UNION ALL

SELECT
    'bridge_monument_communes' AS model_name,
    '75056' AS commune_code,
    'Paris' AS commune_name,
    'missing required PLM commune' AS failure_reason
WHERE NOT EXISTS (
    SELECT 1
    FROM "polaris"."lakehouse"."bridge_monument_communes"
    WHERE ((commune_entity_id = '75056'))
    
)
                    
UNION ALL

SELECT
    'bridge_monument_communes' AS model_name,
    '69123' AS commune_code,
    'Lyon' AS commune_name,
    'missing required PLM commune' AS failure_reason
WHERE NOT EXISTS (
    SELECT 1
    FROM "polaris"."lakehouse"."bridge_monument_communes"
    WHERE ((commune_entity_id = '69123'))
    
)
                    
UNION ALL

SELECT
    'bridge_monument_communes' AS model_name,
    '13055' AS commune_code,
    'Marseille' AS commune_name,
    'missing required PLM commune' AS failure_reason
WHERE NOT EXISTS (
    SELECT 1
    FROM "polaris"."lakehouse"."bridge_monument_communes"
    WHERE ((commune_entity_id = '13055'))
    
)
                    
UNION ALL

SELECT
    'dim_geography' AS model_name,
    '75056' AS commune_code,
    'Paris' AS commune_name,
    'missing required PLM commune' AS failure_reason
WHERE NOT EXISTS (
    SELECT 1
    FROM "polaris"."lakehouse"."dim_geography"
    WHERE ((commune_entity_id = '75056'))
    AND is_current
)
                    
UNION ALL

SELECT
    'dim_geography' AS model_name,
    '69123' AS commune_code,
    'Lyon' AS commune_name,
    'missing required PLM commune' AS failure_reason
WHERE NOT EXISTS (
    SELECT 1
    FROM "polaris"."lakehouse"."dim_geography"
    WHERE ((commune_entity_id = '69123'))
    AND is_current
)
                    
UNION ALL

SELECT
    'dim_geography' AS model_name,
    '13055' AS commune_code,
    'Marseille' AS commune_name,
    'missing required PLM commune' AS failure_reason
WHERE NOT EXISTS (
    SELECT 1
    FROM "polaris"."lakehouse"."dim_geography"
    WHERE ((commune_entity_id = '13055'))
    AND is_current
)
                    
UNION ALL

SELECT
    'mart_population_evolution' AS model_name,
    '75056' AS commune_code,
    'Paris' AS commune_name,
    'missing required PLM commune' AS failure_reason
WHERE NOT EXISTS (
    SELECT 1
    FROM "polaris"."lakehouse"."mart_population_evolution"
    WHERE ((commune_entity_id = '75056'))
    
)
                    
UNION ALL

SELECT
    'mart_population_evolution' AS model_name,
    '69123' AS commune_code,
    'Lyon' AS commune_name,
    'missing required PLM commune' AS failure_reason
WHERE NOT EXISTS (
    SELECT 1
    FROM "polaris"."lakehouse"."mart_population_evolution"
    WHERE ((commune_entity_id = '69123'))
    
)
                    
UNION ALL

SELECT
    'mart_population_evolution' AS model_name,
    '13055' AS commune_code,
    'Marseille' AS commune_name,
    'missing required PLM commune' AS failure_reason
WHERE NOT EXISTS (
    SELECT 1
    FROM "polaris"."lakehouse"."mart_population_evolution"
    WHERE ((commune_entity_id = '13055'))
    
)
                    
UNION ALL

SELECT
    'mart_commune_monument_stats' AS model_name,
    '75056' AS commune_code,
    'Paris' AS commune_name,
    'missing required PLM commune' AS failure_reason
WHERE NOT EXISTS (
    SELECT 1
    FROM "polaris"."lakehouse"."mart_commune_monument_stats"
    WHERE ((commune_entity_id = '75056'))
    
)
                    
UNION ALL

SELECT
    'mart_commune_monument_stats' AS model_name,
    '69123' AS commune_code,
    'Lyon' AS commune_name,
    'missing required PLM commune' AS failure_reason
WHERE NOT EXISTS (
    SELECT 1
    FROM "polaris"."lakehouse"."mart_commune_monument_stats"
    WHERE ((commune_entity_id = '69123'))
    
)
                    
UNION ALL

SELECT
    'mart_commune_monument_stats' AS model_name,
    '13055' AS commune_code,
    'Marseille' AS commune_name,
    'missing required PLM commune' AS failure_reason
WHERE NOT EXISTS (
    SELECT 1
    FROM "polaris"."lakehouse"."mart_commune_monument_stats"
    WHERE ((commune_entity_id = '13055'))
    
)
                    
    

)
SELECT * FROM dim_check
UNION ALL
SELECT * FROM model_check