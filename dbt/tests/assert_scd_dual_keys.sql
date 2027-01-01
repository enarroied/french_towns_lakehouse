{% set scd_entity_keys = {} %}
{% for scd in var('scd_models', []) %}
    {% if scd.name.startswith('dim_') %}
        {% do scd_entity_keys.update({scd.name: scd.entity_key}) %}
    {% endif %}
{% endfor %}
{% set versions = [] %}
{% for dim_name, entity_key in scd_entity_keys.items() %}
    {% set base = entity_key | replace('_entity_id', '') %}
    {% do versions.append({'dim': dim_name, 'base': base, 'entity_key': entity_key}) %}
{% endfor %}

{% set violations = [] %}
{% for node in graph.nodes.values() if node.resource_type == 'model' %}
    {% set col_names = node.columns.keys() | list %}
    {% for item in versions %}
        {% set suffix = '_' ~ item.base ~ '_id' %}
        {% for col in col_names %}
            {% if col == item.base ~ '_id' or (col.endswith(suffix) and col != item.base ~ '_id') %}
                {% set counterpart = col[:-3] ~ '_entity_id' %}
                {% if counterpart not in col_names %}
                    {% do violations.append(node.name ~ '.' ~ col ~ ': missing counterpart ' ~ counterpart ~ ' for ' ~ item.dim) %}
                {% endif %}
            {% endif %}
        {% endfor %}
    {% endfor %}
{% endfor %}

{% if violations %}
{% for violation in violations %}
SELECT '{{ violation | replace("'", "''") }}' AS violation{% if not loop.last %} UNION ALL{% endif %}
{% endfor %}
{% else %}
SELECT CAST(NULL AS VARCHAR) AS violation WHERE false
{% endif %}
