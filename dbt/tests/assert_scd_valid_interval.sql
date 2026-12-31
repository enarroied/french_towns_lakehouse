{% set scd_models = var('scd_models') %}

{% for model in scd_models %}
SELECT
    '{{ model.name }}' AS model_name,
    CAST({{ model.entity_key }} AS VARCHAR) AS entity_key,
    valid_from,
    valid_to,
    is_current
FROM {{ ref(model.name) }}
WHERE valid_to <= valid_from
{% if not loop.last %}
UNION ALL
{% endif %}
{% endfor %}
