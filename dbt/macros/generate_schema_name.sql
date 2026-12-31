{# Use custom schemas verbatim so Iceberg models can target
   `polaris.lakehouse.<model>` while Parquet models keep the default schema. #}
{% macro generate_schema_name(custom_schema_name, node) -%}
  {%- if custom_schema_name is none -%}
    {{ target.schema }}
  {%- else -%}
    {{ custom_schema_name | trim }}
  {%- endif -%}
{%- endmacro %}
