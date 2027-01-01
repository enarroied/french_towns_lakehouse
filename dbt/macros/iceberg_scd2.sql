{# SCD Type 2 merge into an Iceberg table in the attached Polaris catalog.

   The model SQL provides the current source rows (one row per entity) with a
   stable entity-key column named by `scd_entity_key` config. The materialization
   owns validity metadata and performs an idempotent merge:
     - new entity -> insert a current version with deterministic `id`;
     - changed current version from a prior day -> expire it and insert a new
       version dated CURRENT_DATE;
     - changed current version created today -> update it in place, since a
       daily DATE-granularity SCD cannot represent two distinct valid days on
       the same calendar date;
     - entity missing from source -> expire its current version.

   `id` is deterministic: md5(<entity_key> || '|' || valid_from). All DDL/DML
   runs with auto_begin=False because the Iceberg REST catalog cannot mix
   table updates and rename/drop operations in one DuckDB transaction. #}
{% materialization iceberg_scd2, adapter='duckdb' %}
  {%- set target_relation = this.incorporate(type='table') -%}
  {%- set entity_key = config.get('scd_entity_key') -%}
  {%- if not entity_key -%}
    {% do exceptions.raise_compiler_error("iceberg_scd2 requires scd_entity_key config") %}
  {%- endif -%}
  {%- set configured_effective_date = config.get('scd_effective_date') -%}
  {%- if configured_effective_date -%}
    {%- set scd_effective_date = "DATE '" ~ configured_effective_date ~ "'" -%}
  {%- else -%}
    {%- set scd_effective_date = 'CURRENT_DATE' -%}
  {%- endif -%}
  {%- set temp_name = 'scd_source__' ~ target_relation.identifier -%}

  {% call statement('load_scd_source', auto_begin=False) %}
    CREATE OR REPLACE TEMP TABLE "{{ temp_name }}" AS (
      {{ compiled_code }}
    )
  {% endcall %}

  {% set describe = run_query('DESCRIBE "' ~ temp_name ~ '"') %}
  {% if execute %}
    {% set col_names = describe.columns[0].values() %}
    {% set col_types = describe.columns[1].values() %}
  {% else %}
    {% set col_names = [] %}
    {% set col_types = [] %}
  {% endif %}
  {% if entity_key not in col_names %}
    {% do exceptions.raise_compiler_error(
      "iceberg_scd2: entity key column '" ~ entity_key
      ~ "' is missing from model output on " ~ target_relation
    ) %}
  {% endif %}

  {% set entity_idx = col_names.index(entity_key) %}
  {% set entity_type = col_types[entity_idx] %}
  {% set business_names = [] %}
  {% set business_types = [] %}
  {% for name in col_names %}
    {% if name != entity_key %}
      {% do business_names.append(name) %}
      {% do business_types.append(col_types[loop.index0]) %}
    {% endif %}
  {% endfor %}

  {% set inc_hash_parts = [] %}
  {% set cur_hash_parts = [] %}
  {% for name in business_names %}
    {% do inc_hash_parts.append(
      'COALESCE(CAST(inc."' ~ name ~ '" AS VARCHAR), \'<NULL>\')'
    ) %}
    {% do cur_hash_parts.append(
      'COALESCE(CAST(cur."' ~ name ~ '" AS VARCHAR), \'<NULL>\')'
    ) %}
  {% endfor %}
  {% set inc_hash = "md5(CONCAT_WS('|', " ~ (inc_hash_parts | join(', ')) ~ "))" %}
  {% set cur_hash = "md5(CONCAT_WS('|', " ~ (cur_hash_parts | join(', ')) ~ "))" %}

  {% set update_assigns = [] %}
  {% for name in business_names %}
    {% do update_assigns.append('"' ~ name ~ '" = inc."' ~ name ~ '"') %}
  {% endfor %}
  {% do update_assigns.append('inserted_at = now()') %}

  {% call statement('create_scd_table', auto_begin=False) %}
    CREATE TABLE IF NOT EXISTS {{ target_relation }} AS
    SELECT
      CAST(NULL AS VARCHAR) AS id,
      CAST(NULL AS {{ entity_type }}) AS "{{ entity_key }}",
      CAST(NULL AS DATE) AS valid_from,
      CAST(NULL AS DATE) AS valid_to,
      CAST(NULL AS BOOLEAN) AS is_current,
      CAST(NULL AS TIMESTAMP WITH TIME ZONE) AS inserted_at
      {% for name in business_names %},
      CAST(NULL AS {{ business_types[loop.index0] }}) AS "{{ name }}"
      {% endfor %}
    FROM "{{ temp_name }}"
    WHERE false
  {% endcall %}

  {% call statement('update_same_day_scd', auto_begin=False) %}
    UPDATE {{ target_relation }} AS cur
    SET {{ update_assigns | join(', ') }}
    FROM "{{ temp_name }}" AS inc
    WHERE cur.is_current = true
      AND cur.valid_from >= {{ scd_effective_date }}
      AND cur."{{ entity_key }}" = inc."{{ entity_key }}"
      AND {{ cur_hash }} != {{ inc_hash }}
  {% endcall %}

  {% call statement('expire_scd', auto_begin=False) %}
    UPDATE {{ target_relation }} AS cur
    SET
      is_current = false,
      valid_to = CASE
        WHEN {{ scd_effective_date }} > cur.valid_from THEN {{ scd_effective_date }}
        ELSE CAST(cur.valid_from + INTERVAL 1 DAY AS DATE)
      END
    WHERE cur.is_current = true
      AND (
        NOT EXISTS (
          SELECT 1 FROM "{{ temp_name }}" AS inc
          WHERE inc."{{ entity_key }}" = cur."{{ entity_key }}"
        )
        OR EXISTS (
          SELECT 1 FROM "{{ temp_name }}" AS inc
          WHERE inc."{{ entity_key }}" = cur."{{ entity_key }}"
            AND {{ cur_hash }} != {{ inc_hash }}
        )
      )
  {% endcall %}

  {% call statement('main', auto_begin=False) %}
    INSERT INTO {{ target_relation }} (
      id, "{{ entity_key }}", valid_from, valid_to, is_current, inserted_at
      {% for name in business_names %}, "{{ name }}"{% endfor %}
    )
    SELECT
      md5(
        CAST(inc."{{ entity_key }}" AS VARCHAR) || '|' ||
        CAST({{ scd_effective_date }} AS VARCHAR)
      ),
      inc."{{ entity_key }}",
      {{ scd_effective_date }},
      DATE '9999-12-31',
      true,
      now()
      {% for name in business_names %}, inc."{{ name }}"{% endfor %}
    FROM "{{ temp_name }}" AS inc
    WHERE NOT EXISTS (
      SELECT 1 FROM {{ target_relation }} AS cur
      WHERE cur.is_current = true
        AND cur."{{ entity_key }}" = inc."{{ entity_key }}"
    )
  {% endcall %}

  {% call statement('drop_scd_source', auto_begin=False) %}
    DROP TABLE IF EXISTS "{{ temp_name }}"
  {% endcall %}

  {{ return({'relations': [target_relation]}) }}
{% endmaterialization %}
