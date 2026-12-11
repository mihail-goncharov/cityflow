{% macro silver_month_files(filename) %}
{#-
    The list of one file per month in source_months, in each month's Silver
    folder: ['<CITYFLOW_SILVER_ROOT>/year=2025/month=01/<filename>', ...].

    The staging models of the transform's metadata (quality_summary.json and
    manifest.json) read their files with it. They are not dbt sources, because
    in Dagster they belong to the silver/yellow_trips asset, and dagster-dbt
    gives every dbt source an asset key of its own.

    The root goes inside a SQL string literal, so each ' in it is doubled to ''.
-#}
    {%- set root = env_var('CITYFLOW_SILVER_ROOT', 'CITYFLOW_SILVER_ROOT_is_not_set').rstrip('/').replace("'", "''") -%}
    [{%- for month in var('source_months') -%}
        '{{ root }}/year={{ month[:4] }}/month={{ month[5:] }}/{{ filename }}'{{ ', ' if not loop.last }}
    {%- endfor -%}]
{% endmacro %}
