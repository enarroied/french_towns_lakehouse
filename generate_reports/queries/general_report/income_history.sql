SELECT year, median_income
FROM gold.fact_income
WHERE commune_entity_id = ?
ORDER BY year DESC
