-- Verify expected overseas communes/territories are present in every
-- commune-scoped model. Each model declares its perimeter through
-- meta.overseas_coverage and meta.overseas_departments.
{% for model_name in var('commune_scoped_models') %}
-- depends_on: {{ ref(model_name) }}
{% endfor %}
{{ overseas_communes_missing('required', graph.nodes.values(), include_metadata_errors=true) }}
