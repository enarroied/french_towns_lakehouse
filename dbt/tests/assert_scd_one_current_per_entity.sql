{% set scd_models = var('scd_models') %}

{% for model in scd_models %}
SELECT
    '{{ model.name }}' AS model_name,
    CAST({{ model.entity_key }} AS VARCHAR) AS entity_key,
    COUNT(*) FILTER (WHERE is_current) AS current_version_count
FROM {{ ref(model.name) }}
GROUP BY 1, 2
HAVING SUM(CASE WHEN is_current THEN 1 ELSE 0 END) <> 1
{% if not loop.last %}
UNION ALL
{% endif %}
{% endfor %}
