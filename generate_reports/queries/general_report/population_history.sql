SELECT
    year,
    population,
    population_evolution AS year_evolution,
    population_evolution_rate * 100 AS year_evolution_percent
FROM gold.mart_population_evolution
WHERE commune_entity_id = ?
ORDER BY year DESC
