WITH income_base AS (
    SELECT
        id::CHAR(5)                     AS id,
        year::INTEGER                   AS year,
        methodology_version::VARCHAR    AS methodology_version,
        nb_tax_households::INTEGER      AS tax_household_count,
        nb_persons::INTEGER AS person_count,
        median_income::FLOAT            AS median_income,
        poverty_rate::FLOAT             AS poverty_percent,
        decile1::FLOAT                  AS decile1,
        decile9::FLOAT                  AS decile9,
        gini::FLOAT                     AS gini,
        s80_s20::FLOAT                  AS s80_s20,
        activity_income_share::FLOAT    AS activity_income_percent,
        salary_share::FLOAT             AS salary_percent,
        unemployment_share::FLOAT       AS unemployment_percent,
        pension_share::FLOAT            AS pension_percent,
        property_income_share::FLOAT    AS property_income_percent,
        social_benefits_share::FLOAT    AS social_benefits_percent,
        family_benefits_share::FLOAT    AS family_benefits_percent,
        minimum_social_share::FLOAT     AS minimum_social_percent,
        housing_benefits_share::FLOAT   AS housing_benefits_percent,
        tax_share::FLOAT                AS tax_percent
    FROM read_csv_auto('s3://staging-current/income/filosofi_income_*.csv', sample_size=-1)
),

filtered AS (
    SELECT
        *,
        
    
    CASE
        WHEN id ~ '^751[0-9]{2}$' THEN '75056'
        WHEN id ~ '^6938[0-9]$'  THEN '69123'
        WHEN id ~ '^132[0-9]{2}$' THEN '13055'
        ELSE id
    END
 AS id_mapped
    FROM income_base
),
communes_current AS (
    SELECT commune_entity_id, id AS commune_id
    FROM "polaris"."lakehouse"."dim_communes"
    WHERE is_current
)

SELECT
    c.commune_id,
    id_mapped                                   AS commune_entity_id,
    year,
    methodology_version,
    tax_household_count,
    person_count,
    median_income,
    poverty_percent,
    decile1,
    decile9,
    gini,
    s80_s20,
    activity_income_percent,
    salary_percent,
    unemployment_percent,
    pension_percent,
    property_income_percent,
    social_benefits_percent,
    family_benefits_percent,
    minimum_social_percent,
    housing_benefits_percent,
    tax_percent,
    year * 10000 + 101                          AS calendar_id
FROM filtered f
LEFT JOIN communes_current c
    ON f.id_mapped = c.commune_entity_id
WHERE f.id = f.id_mapped
ORDER BY f.id_mapped, f.year