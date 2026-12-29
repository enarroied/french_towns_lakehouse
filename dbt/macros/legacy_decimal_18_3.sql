{% macro legacy_decimal_18_3(expression) %}
    {# DuckDB 2.x changed DOUBLE->DECIMAL cast rounding and inferred widths.
       This reproduces the pre-2.0 DECIMAL(18,3) conversion used in the
       existing validated Parquet data without changing model semantics. #}
    CAST(
        CAST(FLOOR(CAST({{ expression }} AS DOUBLE) * 1000 + 0.5) AS BIGINT)::DOUBLE / 1000
        AS DECIMAL(18,3)
    )
{% endmacro %}
