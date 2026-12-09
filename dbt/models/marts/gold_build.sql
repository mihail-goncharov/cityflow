{#-
    One row: the last successful Gold build (docs/gold.md section 3).

    It depends on every other Gold table, so dbt builds it last. If a test of
    any of them fails, dbt skips this model and the row of the previous
    successful build stays, so built_at is always the time of the last build
    whose checks all passed.
-#}

-- depends_on: {{ ref('mart_daily_trips') }}
-- depends_on: {{ ref('mart_hourly_demand') }}
-- depends_on: {{ ref('mart_pickup_zone_daily') }}
-- depends_on: {{ ref('pipeline_rule_counts') }}

select
    current_timestamp as built_at,
    (select string_agg(source_month, ', ' order by source_month) from {{ ref('pipeline_months') }})
        as source_months,
    count(*) as trips,
    min(pickup_date) as first_pickup_date,
    max(pickup_date) as last_pickup_date
from {{ ref('fct_trips') }}
