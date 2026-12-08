-- fct_trips must add up to Silver, month by month (docs/gold.md section 5).
-- Silver is read straight from the Parquet files (the silver source), not
-- through stg_silver_trips, so a mistake in staging cannot make both sides
-- wrong in the same way. A row in the result is a month whose totals differ,
-- or a month that exists on only one side.
-- This test reads two nodes, so Dagster is told which model it checks.
{{ config(meta={'dagster': {'ref': {'name': 'fct_trips'}}}) }}
{%- do check_source_months() %}

with silver as (

    select
        source_month,
        count(*) as trip_count,
        sum(fare_amount_cents)::bigint as total_fare_cents,
        sum(tip_amount_cents)::bigint as total_tip_cents,
        sum(total_amount_cents)::bigint as total_charged_cents
    from {{ source('silver', 'yellow_trips') }}
    group by source_month

),

fact as (

    select
        source_month,
        count(*) as trip_count,
        sum(fare_amount_cents)::bigint as total_fare_cents,
        sum(tip_amount_cents)::bigint as total_tip_cents,
        sum(total_amount_cents)::bigint as total_charged_cents
    from {{ ref('fct_trips') }}
    group by source_month

)

select
    coalesce(silver.source_month, fact.source_month) as source_month,
    silver.trip_count as silver_trips,
    fact.trip_count as fact_trips,
    silver.total_fare_cents as silver_fare_cents,
    fact.total_fare_cents as fact_fare_cents,
    silver.total_tip_cents as silver_tip_cents,
    fact.total_tip_cents as fact_tip_cents,
    silver.total_charged_cents as silver_charged_cents,
    fact.total_charged_cents as fact_charged_cents
from silver
full join fact
    on fact.source_month = silver.source_month
where silver.source_month is null
    or fact.source_month is null
    or silver.trip_count != fact.trip_count
    or silver.total_fare_cents != fact.total_fare_cents
    or silver.total_tip_cents != fact.total_tip_cents
    or silver.total_charged_cents != fact.total_charged_cents
