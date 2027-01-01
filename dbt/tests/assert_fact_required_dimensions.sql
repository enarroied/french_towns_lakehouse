{% set scd_entity_keys = {} %}
{% for scd in var('scd_models', []) %}
    {% if scd.name.startswith('dim_') %}
        {% do scd_entity_keys.update({scd.name: scd.entity_key}) %}
    {% endif %}
{% endfor %}

{% set violations = [] %}
{% for node in graph.nodes.values() if node.resource_type == 'model' %}
    {% if node.name.startswith('fact_') %}
        {% set meta = node.config.get('meta', {}) or {} %}
        {% set col_names = node.columns.keys() | list %}
        {% set required_dims = meta.get('required_dimensions', []) %}
        {% if not required_dims %}
            {% do violations.append(node.name ~ ': missing meta.required_dimensions') %}
        {% endif %}
        {% for dim in required_dims %}
            {% set base = dim %}
            {% for dim_name, entity_key in scd_entity_keys.items() %}
                {% if dim_name == 'dim_' ~ dim %}
                    {% set base = entity_key | replace('_entity_id', '') %}
                {% endif %}
            {% endfor %}
            {% if (base ~ '_id') not in col_names %}
                {% do violations.append(node.name ~ ': missing required FK ' ~ base ~ '_id for ' ~ dim) %}
            {% endif %}
            {% set scd_key = 'dim_' ~ dim %}
            {% if scd_key in scd_entity_keys %}
                {% if (base ~ '_entity_id') not in col_names %}
                    {% do violations.append(node.name ~ ': missing required entity FK ' ~ base ~ '_entity_id for ' ~ dim) %}
                {% endif %}
            {% endif %}
        {% endfor %}
    {% endif %}
{% endfor %}

{% if violations %}
{% for violation in violations %}
SELECT '{{ violation | replace("'", "''") }}' AS violation{% if not loop.last %} UNION ALL{% endif %}
{% endfor %}
{% else %}
SELECT CAST(NULL AS VARCHAR) AS violation WHERE false
{% endif %}
