{#-
    The transform's quality summary of every month in source_months, one row
    per month (docs/medallion.md section 7.5): quality_summary.json in each
    month's Silver folder. rule_counts is read as a map from reject rule to
    rows; pipeline_rule_counts turns it into rows. Only the listed fields are
    read.
-#}

{%- do check_source_months() %}

-- The transform writes this file with the month's Silver data.
-- depends_on: {{ source('silver', 'yellow_trips') }}

select
    source_month,
    input_rows,
    accepted_rows,
    rejected_rows,
    rule_counts
from read_json(
    {{ silver_month_files('quality_summary.json') }},
    columns = {
        'source_month': 'varchar',
        'input_rows': 'bigint',
        'accepted_rows': 'bigint',
        'rejected_rows': 'bigint',
        'rule_counts': 'map(varchar, bigint)'
    }
)
