{{ config(
    materialized='external',
    location='s3://validated/' ~ this.name ~ '.parquet'
) }}

WITH base AS (
    SELECT
        GEO::CHAR(5)                                          AS commune_entity_id,
        TIME_PERIOD::INTEGER                                  AS year,
        TIME_PERIOD::INTEGER * 10000 + 101                     AS date_id,
        MAX(CASE WHEN SEX = 'M' AND PCS_ESE = '_T' THEN OBS_VALUE::INTEGER END) AS mean_salary_men,
        MAX(CASE WHEN SEX = 'F' AND PCS_ESE = '_T' THEN OBS_VALUE::INTEGER END) AS mean_salary_women,
        MAX(CASE WHEN SEX = '_T' AND PCS_ESE = '1T3' THEN OBS_VALUE::INTEGER END) AS mean_salary_management_position,
        MAX(CASE WHEN SEX = '_T' AND PCS_ESE = '4' THEN OBS_VALUE::INTEGER END) AS mean_salary_intermediate_position,
        MAX(CASE WHEN SEX = '_T' AND PCS_ESE = '5' THEN OBS_VALUE::INTEGER END) AS mean_salary_service_workers,
        MAX(CASE WHEN SEX = '_T' AND PCS_ESE = '6' THEN OBS_VALUE::INTEGER END) AS mean_salary_manual_workers,
        MAX(CASE WHEN SEX = 'M' AND PCS_ESE = '1T3' THEN OBS_VALUE::INTEGER END) AS mean_salary_management_position_men,
        MAX(CASE WHEN SEX = 'M' AND PCS_ESE = '4' THEN OBS_VALUE::INTEGER END) AS mean_salary_intermediate_position_men,
        MAX(CASE WHEN SEX = 'M' AND PCS_ESE = '5' THEN OBS_VALUE::INTEGER END) AS mean_salary_service_workers_men,
        MAX(CASE WHEN SEX = 'M' AND PCS_ESE = '6' THEN OBS_VALUE::INTEGER END) AS mean_salary_manual_workers_men,
        MAX(CASE WHEN SEX = 'F' AND PCS_ESE = '1T3' THEN OBS_VALUE::INTEGER END) AS mean_salary_management_position_women,
        MAX(CASE WHEN SEX = 'F' AND PCS_ESE = '4' THEN OBS_VALUE::INTEGER END) AS mean_salary_intermediate_position_women,
        MAX(CASE WHEN SEX = 'F' AND PCS_ESE = '5' THEN OBS_VALUE::INTEGER END) AS mean_salary_service_workers_women,
        MAX(CASE WHEN SEX = 'F' AND PCS_ESE = '6' THEN OBS_VALUE::INTEGER END) AS mean_salary_manual_workers_women,
        MAX(CASE WHEN SEX = 'F' AND PCS_ESE = '_T' THEN OBS_VALUE::INTEGER END) AS mean_salary
    FROM {{ source('french_towns', 'salaries') }}
    WHERE
        GEO_OBJECT = 'COM'

    GROUP BY GEO, TIME_PERIOD
),
communes_current AS (
    SELECT commune_entity_id, id AS commune_id
    FROM {{ ref('dim_communes') }}
    WHERE is_current
)
SELECT
    c.commune_id,
    b.commune_entity_id,
    b.year,
    b.date_id,
    b.mean_salary_men,
    b.mean_salary_women,
    b.mean_salary,
    b.mean_salary_management_position,
    b.mean_salary_intermediate_position,
    b.mean_salary_service_workers,
    b.mean_salary_manual_workers,
    b.mean_salary_management_position_men,
    b.mean_salary_intermediate_position_men,
    b.mean_salary_service_workers_men,
    b.mean_salary_manual_workers_men,
    b.mean_salary_management_position_women,
    b.mean_salary_intermediate_position_women,
    b.mean_salary_service_workers_women,
    b.mean_salary_manual_workers_women
FROM base b
JOIN communes_current c
    ON b.commune_entity_id = c.commune_entity_id
ORDER BY b.commune_entity_id, b.year
