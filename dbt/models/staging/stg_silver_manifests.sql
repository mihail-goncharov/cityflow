{#-
    The Silver manifest of every month in source_months, one row per month
    (docs/medallion.md section 2): manifest.json in each month's Silver folder,
    with when the transform wrote the month and how many rows it has.
-#}

{%- do check_source_months() %}

-- The transform writes this file with the month's Silver data.
-- depends_on: {{ source('silver', 'yellow_trips') }}

select
    source_month,
    row_count,
    processed_at,
    publication_status
from read_json(
    {{ silver_month_files('manifest.json') }},
    columns = {
        'source_month': 'varchar',
        'row_count': 'bigint',
        'processed_at': 'timestamptz',
        'publication_status': 'varchar'
    }
)
