{#-
    Override `duckdb__snapshot_get_time()` so snapshot hard-delete timestamps emit
    `TIMESTAMPTZ` (matching `stg_customers.updated_at`), satisfying dbt 2.0's
    strict static type check (`SnapshotTimestampMismatch` / dbt1075).
-#}

{% macro duckdb__snapshot_get_time() -%}
    current_timestamp
{%- endmacro %}
