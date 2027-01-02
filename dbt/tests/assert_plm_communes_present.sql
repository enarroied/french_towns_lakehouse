-- Ensure Paris (75056), Lyon (69123), Marseille (13055) survive mapping in
-- current dim_communes and in every commune-scoped model that requires them.
-- Models opt down via meta.plm_communes (warning|not_required) with a reason;
-- metadata errors also fail this test.
{% for model_name in var('commune_scoped_models') %}
-- depends_on: {{ ref(model_name) }}
{% endfor %}
WITH dim_check AS (
    {% for code in var('plm_communes') %}
    {% set code_name = {'75056': 'Paris', '69123': 'Lyon', '13055': 'Marseille'}.get(code, code) %}
    SELECT
        'dim_communes' AS model_name,
        '{{ code }}' AS commune_code,
        '{{ code_name }}' AS commune_name,
        'missing current dim_communes row' AS failure_reason
    WHERE NOT EXISTS (
        SELECT 1
        FROM {{ ref('dim_communes') }}
        WHERE is_current
          AND commune_entity_id = '{{ code }}'
    )
    {% if not loop.last %}UNION ALL{% endif %}
    {% endfor %}
),
model_check AS (
    {{ plm_communes_missing('required', graph.nodes.values(), include_metadata_errors=true) }}
)
SELECT * FROM dim_check
UNION ALL
SELECT * FROM model_check
