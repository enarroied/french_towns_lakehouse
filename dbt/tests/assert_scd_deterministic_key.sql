{% set scd_models = var('scd_models') %}

{% for model in scd_models %}
SELECT
    '{{ model.name }}' AS model_name,
    id,
    CAST({{ model.entity_key }} AS VARCHAR) AS entity_key,
    valid_from
FROM {{ ref(model.name) }}
WHERE id IS NULL
   OR id <> md5(
        CAST({{ model.entity_key }} AS VARCHAR) || '|' || CAST(valid_from AS VARCHAR)
   )
{% if not loop.last %}
UNION ALL
{% endif %}
{% endfor %}
