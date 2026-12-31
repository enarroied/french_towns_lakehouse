{# Full-rebuild Iceberg table in the attached Polaris catalog.

   dbt-duckdb's built-in table materialization uses rename/backup DDL inside a
   transaction, which the Iceberg REST catalog rejects. This materialization
   rebuilds the target with explicit autocommit statements instead. #}
{% materialization iceberg_table, adapter='duckdb' %}
  {%- set target_relation = this.incorporate(type='table') -%}

  {% call statement('drop_if_exists', auto_begin=False) %}
    DROP TABLE IF EXISTS {{ target_relation }}
  {% endcall %}

  {% call statement('main', auto_begin=False) %}
    CREATE TABLE {{ target_relation }} AS (
      {{ compiled_code }}
    )
  {% endcall %}

  {{ return({'relations': [target_relation]}) }}
{% endmaterialization %}
