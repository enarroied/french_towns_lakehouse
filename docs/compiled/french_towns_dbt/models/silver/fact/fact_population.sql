WITH population_base AS (
    SELECT DISTINCT
        GEO::CHAR(5)            AS id,
        TIME_PERIOD::INTEGER    AS year,
        OBS_VALUE::INTEGER      AS population
    FROM read_csv_auto('s3://staging-current/demographics/historical_population_*.csv', sample_size=-1)
    WHERE GEO_OBJECT = 'COM'
),
overseas_base AS (
    SELECT
        commune_id::CHAR(5)     AS id,
        year::INTEGER           AS year,
        population::INTEGER     AS population
    FROM read_csv_auto('s3://staging-current/demographics/overseas_population_*.csv')
),
unified_population_base AS (
    SELECT id, year, MAX(population) AS population
    FROM (
        SELECT id, year, population FROM population_base
        UNION ALL
        SELECT id, year, population FROM overseas_base
    )
    GROUP BY id, year
),
births_base AS (
    SELECT DISTINCT
        GEO::CHAR(5)            AS id,
        TIME_PERIOD::INTEGER    AS year,
        OBS_VALUE::INTEGER      AS births
    FROM read_csv_auto('s3://staging-current/demographics/births_*.csv', sample_size=-1)
    WHERE GEO_OBJECT = 'COM' AND EC_MEASURE = 'LVB'
),
deaths_base AS (
    SELECT DISTINCT
        GEO::CHAR(5)            AS id,
        TIME_PERIOD::INTEGER    AS year,
        OBS_VALUE::INTEGER      AS deaths
    FROM read_csv_auto('s3://staging-current/demographics/deaths_*.csv', sample_size=-1)
    WHERE GEO_OBJECT = 'COM' AND EC_MEASURE = 'DTH' AND OBS_STATUS = 'A'
),
family_base AS (
    SELECT
        GEO::CHAR(5)            AS id,
        TIME_PERIOD::INTEGER    AS year,
        MAX(CASE WHEN NCH = 'CH0_Y_LT25' AND TFN = '_T' THEN OBS_VALUE::INTEGER END) AS no_children_u24,
        MAX(CASE WHEN NCH = 'CH1_Y_LT25' AND TFN = '_T' THEN OBS_VALUE::INTEGER END) AS one_child_u24,
        MAX(CASE WHEN NCH = 'CH2_Y_LT25' AND TFN = '_T' THEN OBS_VALUE::INTEGER END) AS two_children_u24,
        MAX(CASE WHEN NCH = 'CH3_Y_LT25' AND TFN = '_T' THEN OBS_VALUE::INTEGER END) AS three_children_u24,
        MAX(CASE WHEN NCH = 'CH_GE4_Y_LT25' AND TFN = '_T' THEN OBS_VALUE::INTEGER END) AS four_or_more_children_u24,
        MAX(CASE WHEN TFN = '11' AND NCH = '_T' THEN OBS_VALUE::INTEGER END) AS single_father_family_count,
        MAX(CASE WHEN TFN = '12' AND NCH = '_T' THEN OBS_VALUE::INTEGER END) AS single_mother_family_count,
        MAX(CASE WHEN TFN = '223' AND NCH = '_T' THEN OBS_VALUE::INTEGER END) AS traditional_family_count,
        MAX(CASE WHEN TFN = '21' AND NCH = '_T' THEN OBS_VALUE::INTEGER END) AS couple_no_children_home_count,
        MAX(CASE WHEN TFN = '22' AND NCH = '_T' THEN OBS_VALUE::INTEGER END) AS couple_children_home_count
    FROM read_csv_auto('s3://staging-current/demographics/family_*.csv', sample_size=-1)
    WHERE GEO_OBJECT = 'COM'
    GROUP BY GEO, TIME_PERIOD
),
migration_base AS (
    SELECT
        CODGEO::CHAR(5)         AS id,
        2022                    AS year,
        SUM(CASE WHEN IMMI = '1' AND SEXE = '1' THEN NB::DOUBLE END) AS migrant_male_count,
        SUM(CASE WHEN IMMI = '1' AND SEXE = '2' THEN NB::DOUBLE END) AS migrant_female_count,
        SUM(CASE WHEN IMMI = '2' AND SEXE = '1' THEN NB::DOUBLE END) AS french_male_count,
        SUM(CASE WHEN IMMI = '2' AND SEXE = '2' THEN NB::DOUBLE END) AS french_female_count,
        SUM(CASE WHEN IMMI = '1' THEN NB::DOUBLE END) AS migrant_resident_count,
        SUM(CASE WHEN IMMI = '2' THEN NB::DOUBLE END) AS french_resident_count,
        SUM(CASE WHEN SEXE = '1' THEN NB::DOUBLE END) AS male_resident_count,
        SUM(CASE WHEN SEXE = '2' THEN NB::DOUBLE END) AS female_resident_count,
        SUM(NB::DOUBLE) AS total_resident_count
    FROM read_csv_auto('s3://staging-current/demographics/migration_*.csv', sample_size=-1)
    WHERE NIVGEO = 'COM'
    GROUP BY CODGEO
),
all_years AS (
    SELECT DISTINCT id, year FROM (
        SELECT id, year FROM unified_population_base
        UNION
        SELECT id, year FROM births_base
        UNION
        SELECT id, year FROM deaths_base
        UNION
        SELECT id, year FROM family_base
        UNION
        SELECT id, year FROM migration_base
    )
),
communes_current AS (
    SELECT commune_entity_id, id AS commune_id
    FROM "polaris"."lakehouse"."dim_communes"
    WHERE is_current
)
SELECT
    c.commune_id,
    a.id AS commune_entity_id,
    a.year,
    a.year * 10000 + 101 AS calendar_id,
    p.population,
    (p.population - pp.population) AS year_evolution,
    CASE
        WHEN pp.population IS NOT NULL AND pp.population != 0
        THEN ((p.population - pp.population) * 100.0 / pp.population)
        ELSE NULL
    END AS year_evolution_percent,
    br.births,
    de.deaths,
    (br.births - de.deaths) AS birth_death_diff,
    fa.no_children_u24,
    fa.one_child_u24,
    fa.two_children_u24,
    fa.three_children_u24,
    fa.four_or_more_children_u24,
    fa.single_father_family_count,
    fa.single_mother_family_count,
    fa.traditional_family_count,
    fa.couple_no_children_home_count,
    fa.couple_children_home_count,
    mg.french_resident_count,
    mg.migrant_resident_count,
    mg.migrant_male_count,
    mg.migrant_female_count,
    mg.french_male_count,
    mg.french_female_count,
    mg.male_resident_count,
    mg.female_resident_count,
    mg.total_resident_count
FROM all_years a
JOIN communes_current c
    ON a.id = c.commune_entity_id
LEFT JOIN unified_population_base p
    ON a.id = p.id AND a.year = p.year
LEFT JOIN unified_population_base pp
    ON a.id = pp.id AND a.year = pp.year + 1
LEFT JOIN births_base br
    ON a.id = br.id AND a.year = br.year
LEFT JOIN deaths_base de
    ON a.id = de.id AND a.year = de.year
LEFT JOIN family_base fa
    ON a.id = fa.id AND a.year = fa.year
LEFT JOIN migration_base mg
    ON a.id = mg.id AND a.year = mg.year
ORDER BY a.id, a.year