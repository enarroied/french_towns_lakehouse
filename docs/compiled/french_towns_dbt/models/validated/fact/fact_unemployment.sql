

WITH source AS (
    SELECT
        CODGEO::CHAR(5)                                            AS commune_entity_id,
        year::INTEGER                                               AS year,

        
    
    CAST(
        CAST(FLOOR(CAST(ACT1564 AS DOUBLE) * 1000 + 0.5) AS BIGINT)::DOUBLE / 1000
        AS DECIMAL(18,3)
    )
                        AS labor_force_count_total_15_64,
        
    
    CAST(
        CAST(FLOOR(CAST(HACT1564 AS DOUBLE) * 1000 + 0.5) AS BIGINT)::DOUBLE / 1000
        AS DECIMAL(18,3)
    )
                       AS labor_force_count_men_15_64,
        
    
    CAST(
        CAST(FLOOR(CAST(FACT1564 AS DOUBLE) * 1000 + 0.5) AS BIGINT)::DOUBLE / 1000
        AS DECIMAL(18,3)
    )
                       AS labor_force_count_women_15_64,
        
    
    CAST(
        CAST(FLOOR(CAST(ACT1524 AS DOUBLE) * 1000 + 0.5) AS BIGINT)::DOUBLE / 1000
        AS DECIMAL(18,3)
    )
                        AS labor_force_count_total_15_24,
        
    
    CAST(
        CAST(FLOOR(CAST(HACT1524 AS DOUBLE) * 1000 + 0.5) AS BIGINT)::DOUBLE / 1000
        AS DECIMAL(18,3)
    )
                       AS labor_force_count_men_15_24,
        
    
    CAST(
        CAST(FLOOR(CAST(FACT1524 AS DOUBLE) * 1000 + 0.5) AS BIGINT)::DOUBLE / 1000
        AS DECIMAL(18,3)
    )
                       AS labor_force_count_women_15_24,
        
    
    CAST(
        CAST(FLOOR(CAST(ACT2554 AS DOUBLE) * 1000 + 0.5) AS BIGINT)::DOUBLE / 1000
        AS DECIMAL(18,3)
    )
                        AS labor_force_count_total_25_54,
        
    
    CAST(
        CAST(FLOOR(CAST(HACT2554 AS DOUBLE) * 1000 + 0.5) AS BIGINT)::DOUBLE / 1000
        AS DECIMAL(18,3)
    )
                       AS labor_force_count_men_25_54,
        
    
    CAST(
        CAST(FLOOR(CAST(FACT2554 AS DOUBLE) * 1000 + 0.5) AS BIGINT)::DOUBLE / 1000
        AS DECIMAL(18,3)
    )
                       AS labor_force_count_women_25_54,
        
    
    CAST(
        CAST(FLOOR(CAST(ACT5564 AS DOUBLE) * 1000 + 0.5) AS BIGINT)::DOUBLE / 1000
        AS DECIMAL(18,3)
    )
                        AS labor_force_count_total_55_64,
        
    
    CAST(
        CAST(FLOOR(CAST(HACT5564 AS DOUBLE) * 1000 + 0.5) AS BIGINT)::DOUBLE / 1000
        AS DECIMAL(18,3)
    )
                       AS labor_force_count_men_55_64,
        
    
    CAST(
        CAST(FLOOR(CAST(FACT5564 AS DOUBLE) * 1000 + 0.5) AS BIGINT)::DOUBLE / 1000
        AS DECIMAL(18,3)
    )
                       AS labor_force_count_women_55_64,

        CAST(
            COALESCE(
                
    
    CAST(
        CAST(FLOOR(CAST(CHOM1564 AS DOUBLE) * 1000 + 0.5) AS BIGINT)::DOUBLE / 1000
        AS DECIMAL(18,3)
    )
,
                
    
    CAST(
        CAST(FLOOR(CAST(HCHOM1564 AS DOUBLE) * 1000 + 0.5) AS BIGINT)::DOUBLE / 1000
        AS DECIMAL(18,3)
    )

                    + 
    
    CAST(
        CAST(FLOOR(CAST(FCHOM1564 AS DOUBLE) * 1000 + 0.5) AS BIGINT)::DOUBLE / 1000
        AS DECIMAL(18,3)
    )

            ) AS DECIMAL(18,3)
        )                                                           AS unemployed_count_total_15_64,
        
    
    CAST(
        CAST(FLOOR(CAST(HCHOM1564 AS DOUBLE) * 1000 + 0.5) AS BIGINT)::DOUBLE / 1000
        AS DECIMAL(18,3)
    )
                      AS unemployed_count_men_15_64,
        
    
    CAST(
        CAST(FLOOR(CAST(FCHOM1564 AS DOUBLE) * 1000 + 0.5) AS BIGINT)::DOUBLE / 1000
        AS DECIMAL(18,3)
    )
                      AS unemployed_count_women_15_64,
        CAST(
            COALESCE(
                
    
    CAST(
        CAST(FLOOR(CAST(CHOM1524 AS DOUBLE) * 1000 + 0.5) AS BIGINT)::DOUBLE / 1000
        AS DECIMAL(18,3)
    )
,
                
    
    CAST(
        CAST(FLOOR(CAST(HCHOM1524 AS DOUBLE) * 1000 + 0.5) AS BIGINT)::DOUBLE / 1000
        AS DECIMAL(18,3)
    )

                    + 
    
    CAST(
        CAST(FLOOR(CAST(FCHOM1524 AS DOUBLE) * 1000 + 0.5) AS BIGINT)::DOUBLE / 1000
        AS DECIMAL(18,3)
    )

            ) AS DECIMAL(18,3)
        )                                                           AS unemployed_count_total_15_24,
        
    
    CAST(
        CAST(FLOOR(CAST(HCHOM1524 AS DOUBLE) * 1000 + 0.5) AS BIGINT)::DOUBLE / 1000
        AS DECIMAL(18,3)
    )
                      AS unemployed_count_men_15_24,
        
    
    CAST(
        CAST(FLOOR(CAST(FCHOM1524 AS DOUBLE) * 1000 + 0.5) AS BIGINT)::DOUBLE / 1000
        AS DECIMAL(18,3)
    )
                      AS unemployed_count_women_15_24,
        CAST(
            COALESCE(
                
    
    CAST(
        CAST(FLOOR(CAST(CHOM2554 AS DOUBLE) * 1000 + 0.5) AS BIGINT)::DOUBLE / 1000
        AS DECIMAL(18,3)
    )
,
                
    
    CAST(
        CAST(FLOOR(CAST(HCHOM2554 AS DOUBLE) * 1000 + 0.5) AS BIGINT)::DOUBLE / 1000
        AS DECIMAL(18,3)
    )

                    + 
    
    CAST(
        CAST(FLOOR(CAST(FCHOM2554 AS DOUBLE) * 1000 + 0.5) AS BIGINT)::DOUBLE / 1000
        AS DECIMAL(18,3)
    )

            ) AS DECIMAL(18,3)
        )                                                           AS unemployed_count_total_25_54,
        
    
    CAST(
        CAST(FLOOR(CAST(HCHOM2554 AS DOUBLE) * 1000 + 0.5) AS BIGINT)::DOUBLE / 1000
        AS DECIMAL(18,3)
    )
                      AS unemployed_count_men_25_54,
        
    
    CAST(
        CAST(FLOOR(CAST(FCHOM2554 AS DOUBLE) * 1000 + 0.5) AS BIGINT)::DOUBLE / 1000
        AS DECIMAL(18,3)
    )
                      AS unemployed_count_women_25_54,
        CAST(
            COALESCE(
                
    
    CAST(
        CAST(FLOOR(CAST(CHOM5564 AS DOUBLE) * 1000 + 0.5) AS BIGINT)::DOUBLE / 1000
        AS DECIMAL(18,3)
    )
,
                
    
    CAST(
        CAST(FLOOR(CAST(HCHOM5564 AS DOUBLE) * 1000 + 0.5) AS BIGINT)::DOUBLE / 1000
        AS DECIMAL(18,3)
    )

                    + 
    
    CAST(
        CAST(FLOOR(CAST(FCHOM5564 AS DOUBLE) * 1000 + 0.5) AS BIGINT)::DOUBLE / 1000
        AS DECIMAL(18,3)
    )

            ) AS DECIMAL(18,3)
        )                                                           AS unemployed_count_total_55_64,
        
    
    CAST(
        CAST(FLOOR(CAST(HCHOM5564 AS DOUBLE) * 1000 + 0.5) AS BIGINT)::DOUBLE / 1000
        AS DECIMAL(18,3)
    )
                      AS unemployed_count_men_55_64,
        
    
    CAST(
        CAST(FLOOR(CAST(FCHOM5564 AS DOUBLE) * 1000 + 0.5) AS BIGINT)::DOUBLE / 1000
        AS DECIMAL(18,3)
    )
                      AS unemployed_count_women_55_64

    FROM read_csv_auto('s3://staging-current/demographics/unemployment_*.csv', sample_size=-1)
),

with_rates AS (
    SELECT
        *,

        unemployed_count_total_15_64
            / NULLIF(labor_force_count_total_15_64, 0) * 100
            AS unemployment_rate_total_15_64,
        unemployed_count_men_15_64
            / NULLIF(labor_force_count_men_15_64, 0) * 100
            AS unemployment_rate_men_15_64,
        unemployed_count_women_15_64
            / NULLIF(labor_force_count_women_15_64, 0) * 100
            AS unemployment_rate_women_15_64,

        unemployed_count_total_15_24
            / NULLIF(labor_force_count_total_15_24, 0) * 100
            AS unemployment_rate_total_15_24,
        unemployed_count_men_15_24
            / NULLIF(labor_force_count_men_15_24, 0) * 100
            AS unemployment_rate_men_15_24,
        unemployed_count_women_15_24
            / NULLIF(labor_force_count_women_15_24, 0) * 100
            AS unemployment_rate_women_15_24,

        unemployed_count_total_25_54
            / NULLIF(labor_force_count_total_25_54, 0) * 100
            AS unemployment_rate_total_25_54,
        unemployed_count_men_25_54
            / NULLIF(labor_force_count_men_25_54, 0) * 100
            AS unemployment_rate_men_25_54,
        unemployed_count_women_25_54
            / NULLIF(labor_force_count_women_25_54, 0) * 100
            AS unemployment_rate_women_25_54,

        unemployed_count_total_55_64
            / NULLIF(labor_force_count_total_55_64, 0) * 100
            AS unemployment_rate_total_55_64,
        unemployed_count_men_55_64
            / NULLIF(labor_force_count_men_55_64, 0) * 100
            AS unemployment_rate_men_55_64,
        unemployed_count_women_55_64
            / NULLIF(labor_force_count_women_55_64, 0) * 100
            AS unemployment_rate_women_55_64,

        CASE
            WHEN labor_force_count_total_15_64 >= 500 THEN 'reliable'
            WHEN labor_force_count_total_15_64 >= 200 THEN 'caution'
            ELSE 'unreliable'
        END AS reliability_flag

    FROM source
),

prev AS (
    SELECT * FROM with_rates
),
communes_current AS (
    SELECT commune_entity_id, id AS commune_id
    FROM "polaris"."lakehouse"."dim_communes"
    WHERE is_current
)

SELECT
    dc.commune_id,
    c.commune_entity_id,
    c.year,

    c.labor_force_count_total_15_64,
    c.labor_force_count_men_15_64,
    c.labor_force_count_women_15_64,
    c.labor_force_count_total_15_24,
    c.labor_force_count_men_15_24,
    c.labor_force_count_women_15_24,
    c.labor_force_count_total_25_54,
    c.labor_force_count_men_25_54,
    c.labor_force_count_women_25_54,
    c.labor_force_count_total_55_64,
    c.labor_force_count_men_55_64,
    c.labor_force_count_women_55_64,

    c.unemployed_count_total_15_64,
    c.unemployed_count_men_15_64,
    c.unemployed_count_women_15_64,
    c.unemployed_count_total_15_24,
    c.unemployed_count_men_15_24,
    c.unemployed_count_women_15_24,
    c.unemployed_count_total_25_54,
    c.unemployed_count_men_25_54,
    c.unemployed_count_women_25_54,
    c.unemployed_count_total_55_64,
    c.unemployed_count_men_55_64,
    c.unemployed_count_women_55_64,

    c.unemployment_rate_total_15_64,
    c.unemployment_rate_men_15_64,
    c.unemployment_rate_women_15_64,
    c.unemployment_rate_total_15_24,
    c.unemployment_rate_men_15_24,
    c.unemployment_rate_women_15_24,
    c.unemployment_rate_total_25_54,
    c.unemployment_rate_men_25_54,
    c.unemployment_rate_women_25_54,
    c.unemployment_rate_total_55_64,
    c.unemployment_rate_men_55_64,
    c.unemployment_rate_women_55_64,

    c.reliability_flag,

    p.labor_force_count_total_15_64  AS prev_labor_force_count_total_15_64,
    p.unemployed_count_total_15_64   AS prev_unemployed_count_total_15_64,
    p.unemployment_rate_total_15_64  AS prev_unemployment_rate_total_15_64,

    CAST(
        c.labor_force_count_total_15_64 - p.labor_force_count_total_15_64
        AS DECIMAL(18,3)
    ) AS labor_force_evolution_total_15_64,
    CAST(
        c.unemployed_count_total_15_64 - p.unemployed_count_total_15_64
        AS DECIMAL(18,3)
    ) AS unemployed_evolution_total_15_64,
    c.unemployment_rate_total_15_64 - p.unemployment_rate_total_15_64
        AS unemployment_rate_evolution_total_15_64

FROM with_rates c
LEFT JOIN prev p
    ON c.commune_entity_id = p.commune_entity_id AND c.year = p.year + 1
LEFT JOIN communes_current dc
    ON c.commune_entity_id = dc.commune_entity_id
ORDER BY c.commune_entity_id, c.year