{% macro map_commune_code(expression) %}
    {# Map Paris/Lyon/Marseille arrondissement codes to their parent commune. #}
    CASE
        WHEN {{ expression }} ~ '^751[0-9]{2}$' THEN '75056'
        WHEN {{ expression }} ~ '^6938[0-9]$'  THEN '69123'
        WHEN {{ expression }} ~ '^132[0-9]{2}$' THEN '13055'
        ELSE {{ expression }}
    END
{% endmacro %}
