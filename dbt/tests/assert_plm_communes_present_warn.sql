{{ config(severity='warn') }}

-- Warning-level PLM coverage check for models marked meta.plm_communes: warning.
-- Missing PLM rows surface as dbt WARN rather than failing the pipeline.
{% for model_name in var('commune_scoped_models') %}
-- depends_on: {{ ref(model_name) }}
{% endfor %}
{{ plm_communes_missing('warning', graph.nodes.values(), include_metadata_errors=false) }}
