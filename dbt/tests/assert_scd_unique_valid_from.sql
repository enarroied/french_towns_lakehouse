{% set scd_models = var('scd_models') %}

{% for model in scd_models %}
SELECT
    '{{ model.name }}' AS model_name,
    CAST({{ model.entity_key }} AS VARCHAR) AS entity_key,
    valid_from,
    COUNT(*) AS version_count
FROM {{ ref(model.name) }}
GROUP BY 1, 2, 3
HAVING COUNT(*) > 1
{% if not loop.last %}
UNION ALL
{% endif %}
{% endfor %}
