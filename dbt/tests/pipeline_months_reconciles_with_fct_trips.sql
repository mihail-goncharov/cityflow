-- For each month, the rows the transform accepted must be the trips in Gold:
-- the quality summary's accepted_rows, the Silver manifest's row_count and the
-- fct_trips count are three independent records of the same number, and
-- accepted + rejected must be the input. A row in the result is a month where
-- they disagree, or a month that exists on only one side.
-- This test reads several nodes, so Dagster is told which model it checks.
{{ config(meta={'dagster': {'ref': {'name': 'pipeline_months'}}}) }}

with fact as (

    select source_month, count(*) as trips
    from {{ ref('fct_trips') }}
    group by source_month

)

select
    coalesce(months.source_month, fact.source_month) as source_month,
    months.input_rows,
    months.accepted_rows,
    months.rejected_rows,
    manifests.row_count as silver_rows,
    fact.trips as gold_trips
from {{ ref('pipeline_months') }} as months
join {{ ref('stg_silver_manifests') }} as manifests using (source_month)
full join fact on fact.source_month = months.source_month
where months.source_month is null
    or months.accepted_rows != manifests.row_count
    or months.accepted_rows != coalesce(fact.trips, 0)
    or months.accepted_rows + months.rejected_rows != months.input_rows
