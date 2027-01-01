{% set violations = [] %}
{% set model_names = [] %}
{% for node in graph.nodes.values() if node.resource_type == 'model' %}
    {% do model_names.append(node.name) %}
{% endfor %}

{% for node in graph.nodes.values() if node.resource_type == 'model' %}
    {% set meta = node.config.get('meta', {}) or {} %}
    {% set col_names = node.columns.keys() | list %}
    {% if not meta.get('grain') %}
        {% do violations.append(node.name ~ ': missing meta.grain') %}
    {% endif %}
    {% if node.name.startswith('fact_') and not meta.get('required_dimensions') %}
        {% do violations.append(node.name ~ ': fact missing meta.required_dimensions') %}
    {% endif %}
    {% if (node.name.startswith('dim_') or node.name.startswith('bridge_')) and not meta.get('symmetric') and 'id' not in col_names %}
        {% do violations.append(node.name ~ ': dim/bridge missing id column') %}
    {% endif %}
    {% if node.name.startswith('mart_') and 'id' not in col_names and not meta.get('no_id_reason') %}
        {% do violations.append(node.name ~ ': mart missing id and meta.no_id_reason') %}
    {% endif %}
    {% if meta.get('scd_type') == 2 %}
        {% for required in ['id', 'valid_from', 'valid_to', 'is_current', 'inserted_at'] %}
            {% if required not in col_names %}
                {% do violations.append(node.name ~ ': SCD missing column ' ~ required) %}
            {% endif %}
        {% endfor %}
        {% set entity_cols = [] %}
        {% for col in col_names %}
            {% if col.endswith('_entity_id') %}
                {% do entity_cols.append(col) %}
            {% endif %}
        {% endfor %}
        {% if not entity_cols %}
            {% do violations.append(node.name ~ ': SCD missing <entity>_entity_id column') %}
        {% endif %}
    {% endif %}
    {% if meta.get('bridge') and not meta.get('heterogeneous') and not meta.get('technical') and not meta.get('symmetric') %}
        {% if (node.name ~ '_symmetric') not in model_names %}
            {% do violations.append(node.name ~ ': bridge missing companion ' ~ node.name ~ '_symmetric') %}
        {% endif %}
    {% endif %}
{% endfor %}

{% if violations %}
{% for violation in violations %}
SELECT '{{ violation | replace("'", "''") }}' AS violation{% if not loop.last %} UNION ALL{% endif %}
{% endfor %}
{% else %}
SELECT CAST(NULL AS VARCHAR) AS violation WHERE false
{% endif %}
