{% macro overseas_communes_missing(level, nodes, include_metadata_errors=false) %}
{#-
    Return one row per in-scope model/department pair where expected overseas
    coverage is missing. Each commutative model declares its perimeter via:
      meta.overseas_coverage: required | warning | not_required
      meta.overseas_departments: [expected department codes]
    Models without metadata are reported as metadata errors (required test).
-#}
    {% set canonical_departments = var(
        'overseas_departments',
        ['971', '972', '973', '974', '975', '976', '977', '978', '981', '984', '986', '987', '988', '989']
    ) %}
    {% set department_names = {
        '971': 'Guadeloupe',
        '972': 'Martinique',
        '973': 'Guyane',
        '974': 'La Réunion',
        '975': 'Saint-Pierre-et-Miquelon',
        '976': 'Mayotte',
        '977': 'Saint-Barthélemy',
        '978': 'Saint-Martin',
        '981': 'Île des Faisans',
        '984': 'Terres australes et antarctiques françaises',
        '986': 'Wallis-et-Futuna',
        '987': 'Polynésie française',
        '988': 'Nouvelle-Calédonie',
        '989': 'Clipperton'
    } %}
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
            and (detected_columns | length > 0 or column_override)
        ) %}
        {% if is_in_scope %}
            {% set declared = 'overseas_coverage' in meta %}
            {% set effective_level = meta.get('overseas_coverage') %}
            {% set departments = meta.get('overseas_departments') %}
            {% set reason = meta.get('overseas_coverage_reason') %}
            {% set invalid_level = effective_level not in allowed_levels %}
            {% set invalid_departments = (
                effective_level in ['required', 'warning']
                and (
                    departments is not sequence
                    or departments is string
                    or (departments | length) == 0
                )
            ) %}
            {% set invalid_codes = [] %}
            {% if effective_level in ['required', 'warning'] and not invalid_departments %}
                {% for dept in departments %}
                    {% if dept not in canonical_departments %}
                        {% do invalid_codes.append(dept) %}
                    {% endif %}
                {% endfor %}
            {% endif %}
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

            {% if include_metadata_errors and not declared %}
                {% set message = "missing overseas_coverage metadata (required, warning, or not_required)" %}
                {% set violation %}
SELECT
    '{{ model_name }}' AS model_name,
    CAST(NULL AS VARCHAR) AS department_code,
    CAST(NULL AS VARCHAR) AS department_name,
    '{{ message }}' AS failure_reason
                {% endset %}
                {% do branches.append(violation) %}
            {% endif %}

            {% if include_metadata_errors and declared and invalid_level %}
                {% set message = "invalid overseas_coverage '" ~ effective_level ~ "' (expected required, warning, or not_required)" %}
                {% set violation %}
SELECT
    '{{ model_name }}' AS model_name,
    CAST(NULL AS VARCHAR) AS department_code,
    CAST(NULL AS VARCHAR) AS department_name,
    '{{ message | replace("'", "''") }}' AS failure_reason
                {% endset %}
                {% do branches.append(violation) %}
            {% endif %}

            {% if include_metadata_errors and declared and not invalid_level and missing_reason %}
                {% set message = "overseas_coverage: " ~ effective_level ~ " requires overseas_coverage_reason" %}
                {% set violation %}
SELECT
    '{{ model_name }}' AS model_name,
    CAST(NULL AS VARCHAR) AS department_code,
    CAST(NULL AS VARCHAR) AS department_name,
    '{{ message }}' AS failure_reason
                {% endset %}
                {% do branches.append(violation) %}
            {% endif %}

            {% if include_metadata_errors and declared and not invalid_level and invalid_departments %}
                {% set message = "overseas_coverage: " ~ effective_level ~ " requires a non-empty overseas_departments list" %}
                {% set violation %}
SELECT
    '{{ model_name }}' AS model_name,
    CAST(NULL AS VARCHAR) AS department_code,
    CAST(NULL AS VARCHAR) AS department_name,
    '{{ message }}' AS failure_reason
                {% endset %}
                {% do branches.append(violation) %}
            {% endif %}

            {% if include_metadata_errors and declared and not invalid_level and invalid_codes | length > 0 %}
                {% set message = "invalid overseas_departments codes: " ~ (invalid_codes | join(', ')) %}
                {% set violation %}
SELECT
    '{{ model_name }}' AS model_name,
    CAST(NULL AS VARCHAR) AS department_code,
    CAST(NULL AS VARCHAR) AS department_name,
    '{{ message }}' AS failure_reason
                {% endset %}
                {% do branches.append(violation) %}
            {% endif %}

            {% if include_metadata_errors and invalid_override %}
                {% set message = "invalid commune_entity_column '" ~ column_override ~ "'" %}
                {% set violation %}
SELECT
    '{{ model_name }}' AS model_name,
    CAST(NULL AS VARCHAR) AS department_code,
    CAST(NULL AS VARCHAR) AS department_name,
    '{{ message | replace("'", "''") }}' AS failure_reason
                {% endset %}
                {% do branches.append(violation) %}
            {% endif %}

            {% if (
                declared
                and not invalid_level
                and not invalid_departments
                and invalid_codes | length == 0
                and not invalid_override
                and effective_level == level
            ) %}
                {% set missing_label = "missing " ~ effective_level ~ " overseas coverage" %}
                {% for dept in departments %}
                    {% set dept_name = department_names[dept] if dept in department_names else dept %}
                    {% set conditions = [] %}
                    {% for col in detected_columns %}
                        {% set condition %}
EXISTS (
    SELECT 1
    FROM {{ ref('dim_communes') }} AS c
    WHERE c.is_current
      AND c.department_code = '{{ dept }}'
      AND c.commune_entity_id = m.{{ col }}
)
                        {% endset %}
                        {% do conditions.append(condition) %}
                    {% endfor %}
                    {% set branch %}
SELECT
    '{{ model_name }}' AS model_name,
    '{{ dept }}' AS department_code,
    '{{ dept_name }}' AS department_name,
    '{{ missing_label }}' AS failure_reason
WHERE NOT EXISTS (
    SELECT 1
    FROM {{ ref(model_name) }} AS m
    WHERE ({{ conditions | join(' OR ') }})
    {% if 'is_current' in node.columns %}AND m.is_current{% endif %}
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
    CAST(NULL AS VARCHAR) AS department_code,
    CAST(NULL AS VARCHAR) AS department_name,
    CAST(NULL AS VARCHAR) AS failure_reason
WHERE false
    {% endif %}
{% endmacro %}
