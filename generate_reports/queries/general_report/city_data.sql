WITH ranked_pop AS (
    SELECT *,
        ROW_NUMBER() OVER (PARTITION BY commune_entity_id ORDER BY year DESC) AS rn
    FROM gold.mart_population_evolution
    WHERE population IS NOT NULL
),
latest_pop AS (
    SELECT
        commune_entity_id,
        year,
        population,
        population_evolution_percent AS population_growth_percent
    FROM ranked_pop
    WHERE rn = 1
),
ranked_inc AS (
    SELECT *,
        ROW_NUMBER() OVER (PARTITION BY commune_entity_id ORDER BY year DESC) AS rn
    FROM gold.fact_income
    WHERE median_income IS NOT NULL
),
latest_inc AS (
    SELECT commune_entity_id, year, median_income
    FROM ranked_inc
    WHERE rn = 1
),
dept_avg AS (
    SELECT
        AVG(lp.population) AS dept_avg_population,
        AVG(li.median_income) AS dept_avg_income
    FROM gold.dim_communes c
    LEFT JOIN latest_pop lp ON c.commune_entity_id = lp.commune_entity_id
    LEFT JOIN latest_inc li ON c.commune_entity_id = li.commune_entity_id
    WHERE c.department_code = ?
)
SELECT
    c.commune_entity_id AS id,
    c.name,
    c.department_code,
    c.department_name,
    lp.population,
    lp.year AS latest_population_year,
    lp.population_growth_percent,
    da.dept_avg_population,
    lp.population / NULLIF(da.dept_avg_population, 0) AS population_ratio,
    li.median_income,
    li.year AS latest_income_year,
    da.dept_avg_income,
    li.median_income / NULLIF(da.dept_avg_income, 0) AS income_ratio
FROM gold.dim_communes c
LEFT JOIN latest_pop lp ON c.commune_entity_id = lp.commune_entity_id
LEFT JOIN latest_inc li ON c.commune_entity_id = li.commune_entity_id
CROSS JOIN dept_avg da
WHERE c.department_code = ?
ORDER BY lp.population DESC NULLS LAST
