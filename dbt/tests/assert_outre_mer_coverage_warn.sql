{{ config(severity='warn') }}

-- Warning-level overseas coverage check for models marked
-- meta.overseas_coverage: warning.
{% for model_name in var('commune_scoped_models') %}
-- depends_on: {{ ref(model_name) }}
{% endfor %}
{{ overseas_communes_missing('warning', graph.nodes.values(), include_metadata_errors=false) }}
