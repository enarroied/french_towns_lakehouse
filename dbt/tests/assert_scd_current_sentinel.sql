{% set scd_models = var('scd_models') %}

{% for model in scd_models %}
SELECT
    '{{ model.name }}' AS model_name,
    CAST({{ model.entity_key }} AS VARCHAR) AS entity_key,
    valid_from,
    valid_to,
    is_current
FROM {{ ref(model.name) }}
WHERE (is_current AND valid_to <> DATE '9999-12-31')
   OR (NOT is_current AND valid_to = DATE '9999-12-31')
{% if not loop.last %}
UNION ALL
{% endif %}
{% endfor %}
