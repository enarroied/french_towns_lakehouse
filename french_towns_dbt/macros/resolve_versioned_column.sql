{% macro resolve_versioned_column(relation, base_name, digits=4) %}
    {# Docs/CI may run without warehouse source relations; use a safe placeholder. #}
    {% if not execute or env_var('CI', 'false') == 'true' %}
        {{ return(base_name.upper() ~ '_0000') }}
    {% endif %}

    {% set describe_query %}
        DESCRIBE SELECT * FROM {{ relation }}
    {% endset %}
    {% set result = run_query(describe_query) %}
    {% set matches = [] %}
    {% set prefix = base_name.upper() ~ '_' %}
    {% set prefix_len = prefix | length %}

    {% for name in result.columns[0].values() %}
        {% set upper_name = name.upper() %}
        {% if upper_name.startswith(prefix) %}
            {% set suffix = upper_name[prefix_len:] %}
            {% if suffix | length == digits and suffix.isdigit() %}
                {% do matches.append(name) %}
            {% endif %}
        {% endif %}
    {% endfor %}

    {% if matches | length != 1 %}
        {% do exceptions.raise_compiler_error(
            "Expected exactly one column matching " ~ prefix
            ~ "[0-9]{" ~ digits ~ "} on " ~ relation
            ~ ", found " ~ (matches | length) ~ ": " ~ matches
        ) %}
    {% endif %}

    {{ return(matches[0]) }}
{% endmacro %}
