{# Full-rebuild Iceberg table in the attached Polaris catalog.

   dbt-duckdb's built-in table materialization uses rename/backup DDL inside a
   transaction, which the Iceberg REST catalog rejects. This materialization
   rebuilds the target with explicit autocommit statements instead and adds the
   canonical `inserted_at` audit column to non-SCD tables. #}
{% materialization iceberg_table, adapter='duckdb' %}
  {%- set target_relation = this.incorporate(type='table') -%}

  {% call statement('drop_if_exists', auto_begin=False) %}
    DROP TABLE IF EXISTS {{ target_relation }}
  {% endcall %}

  {% call statement('main', auto_begin=False) %}
    CREATE TABLE {{ target_relation }} AS
    SELECT
      _dbt_model.*,
      now() AS inserted_at
    FROM (
      {{ compiled_code }}
    ) AS _dbt_model
  {% endcall %}

  {{ return({'relations': [target_relation]}) }}
{% endmaterialization %}
