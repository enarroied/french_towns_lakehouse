{% macro plm_communes_missing(level, nodes, include_metadata_errors=false) %}
{#-
    Return one row per in-scope model/code pair where a PLM commune is missing.
    In-scope models are dim_/fact_/bridge_/mart_ models with a commune entity
    column (`commune_entity_id` or `*_commune_entity_id`), or models declaring
    `meta.commune_entity_column` for a non-standard commune reference.
    Models without metadata default to `plm_communes: required`.
-#}
    {% set plm_codes = var('plm_communes', ['75056', '69123', '13055']) %}
    {% set plm_names = {'75056': 'Paris', '69123': 'Lyon', '13055': 'Marseille'} %}
    {% set allowed_levels = ['required', 'warning', 'not_required'] %}
    {% set branches = [] %}

    {% for node in nodes if node.resource_type == 'model' %}
        {% set model_name = node.name %}
        {% set prefix_scope = (
            model_name.startswith('dim_')
            or model_name.startswith('fact_')
            or model_name.startswith('bridge_')
            or model_name.startswith('mart_')
        ) %}
        {% set meta = node.config.get('meta', {}) or {} %}
        {% set column_override = meta.get('commune_entity_column') %}
        {% set detected_columns = [] %}
        {% if column_override %}
            {% if column_override is string and column_override in node.columns %}
                {% do detected_columns.append(column_override) %}
            {% endif %}
        {% else %}
            {% for col in node.columns.keys() %}
                {% if col == 'commune_entity_id' or col.endswith('_commune_entity_id') %}
                    {% do detected_columns.append(col) %}
                {% endif %}
            {% endfor %}
        {% endif %}

        {% set is_in_scope = (
            prefix_scope
            and model_name != 'dim_communes'
            and (detected_columns | length > 0 or column_override)
        ) %}
        {% if is_in_scope %}
            {% set effective_level = meta.get('plm_communes', 'required') %}
            {% set reason = meta.get('plm_communes_reason') %}
            {% set invalid_level = effective_level not in allowed_levels %}
            {% set missing_reason = (
                effective_level in ['warning', 'not_required']
                and (reason is none or (reason | string | trim) == '')
            ) %}
            {% set invalid_override = (
                column_override is not none
                and (
                    column_override is not string
                    or column_override not in node.columns
                )
            ) %}

            {% if include_metadata_errors and invalid_level %}
                {% set message = "invalid plm_communes level '" ~ effective_level ~ "' (expected required, warning, or not_required)" %}
                {% set violation %}
SELECT
    '{{ model_name }}' AS model_name,
    CAST(NULL AS VARCHAR) AS commune_code,
    CAST(NULL AS VARCHAR) AS commune_name,
    '{{ message | replace("'", "''") }}' AS failure_reason
                {% endset %}
                {% do branches.append(violation) %}
            {% endif %}

            {% if include_metadata_errors and not invalid_level and missing_reason %}
                {% set message = "plm_communes: " ~ effective_level ~ " requires plm_communes_reason" %}
                {% set violation %}
SELECT
    '{{ model_name }}' AS model_name,
    CAST(NULL AS VARCHAR) AS commune_code,
    CAST(NULL AS VARCHAR) AS commune_name,
    '{{ message | replace("'", "''") }}' AS failure_reason
                {% endset %}
                {% do branches.append(violation) %}
            {% endif %}

            {% if include_metadata_errors and invalid_override %}
                {% set message = "invalid commune_entity_column '" ~ column_override ~ "'" %}
                {% set violation %}
SELECT
    '{{ model_name }}' AS model_name,
    CAST(NULL AS VARCHAR) AS commune_code,
    CAST(NULL AS VARCHAR) AS commune_name,
    '{{ message | replace("'", "''") }}' AS failure_reason
                {% endset %}
                {% do branches.append(violation) %}
            {% endif %}

            {% if not invalid_level and not invalid_override and effective_level == level %}
                {% for code in plm_codes %}
                    {% set code_name = plm_names[code] if code in plm_names else code %}
                    {% set conditions = [] %}
                    {% for col in detected_columns %}
                        {% do conditions.append("(" ~ col ~ " = '" ~ code ~ "')") %}
                    {% endfor %}
                    {% set missing_label = "missing " ~ effective_level ~ " PLM commune" %}
                    {% set branch %}
SELECT
    '{{ model_name }}' AS model_name,
    '{{ code }}' AS commune_code,
    '{{ code_name }}' AS commune_name,
    '{{ missing_label }}' AS failure_reason
WHERE NOT EXISTS (
    SELECT 1
    FROM {{ ref(model_name) }}
    WHERE ({{ conditions | join(' OR ') }})
    {% if 'is_current' in node.columns %}AND is_current{% endif %}
)
                    {% endset %}
                    {% do branches.append(branch) %}
                {% endfor %}
            {% endif %}
        {% endif %}
    {% endfor %}

    {% if branches %}
{{ branches | join('\nUNION ALL\n') }}
    {% else %}
SELECT
    CAST(NULL AS VARCHAR) AS model_name,
    CAST(NULL AS VARCHAR) AS commune_code,
    CAST(NULL AS VARCHAR) AS commune_name,
    CAST(NULL AS VARCHAR) AS failure_reason
WHERE false
    {% endif %}
{% endmacro %}
