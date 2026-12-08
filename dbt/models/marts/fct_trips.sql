{#-
    One row per accepted trip, keyed by (source_month, source_row_id)
    (docs/gold.md section 3). The table the dashboard queries.

    The marts are summed by one dimension each, so they cannot answer a question
    that combines filters, such as cash trips from one zone to another. This
    table keeps every trip with the columns the dashboard filters and measures
    on, and each query sums only what it needs.

    No join, no filtering, no DISTINCT: every Silver trip is one row, exactly as
    in stg_silver_trips. Zone and payment type names are not copied here; join
    dim_zone on the location IDs and dim_payment_type on payment_type.
-#}

select
    source_month,
    source_row_id,
    pickup_date,
    pickup_hour,
    pickup_location_id,
    dropoff_location_id,
    payment_type,
    trip_distance_miles,
    trip_duration_seconds,
    fare_amount_cents,
    tip_amount_cents,
    total_amount_cents
from {{ ref('stg_silver_trips') }}
