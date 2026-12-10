"""Gold queries behind the nine charts (docs/kpi_dictionary.md, section 7).

Each function sums fct_trips over the trips that match the filters and returns
only the small table a chart draws. The results are cached until the next
Gold build (queries.cached_query).

where_clause builds only fixed column names and ? placeholders, so pasting it
into the SQL text is safe; the filter values travel as parameters.
"""

from pathlib import Path

import polars as pl

from cityflow.dashboard.filters import Filters, where_clause
from cityflow.dashboard.queries import cached_query


def daily_trips(database: Path, filters: Filters) -> pl.DataFrame:
    """Trips and total charged per pickup date."""
    where, params = where_clause(filters)
    sql = f"""
        select pickup_date,
               count(*) as trips,
               sum(total_amount_cents)::bigint as total_charged_cents
        from fct_trips {where}
        group by pickup_date
        order by pickup_date
    """  # noqa: S608
    return cached_query(database, sql, params)


def monthly_trips(database: Path, filters: Filters) -> pl.DataFrame:
    """Trips per pickup month; month is the first day of the month."""
    where, params = where_clause(filters)
    sql = f"""
        select date_trunc('month', pickup_date)::date as month,
               count(*) as trips
        from fct_trips {where}
        group by month
        order by month
    """  # noqa: S608
    return cached_query(database, sql, params)


def hourly_trips(database: Path, filters: Filters) -> pl.DataFrame:
    """Trips per pickup hour, 0 to 23."""
    where, params = where_clause(filters)
    sql = f"""
        select pickup_hour, count(*) as trips
        from fct_trips {where}
        group by pickup_hour
        order by pickup_hour
    """  # noqa: S608
    return cached_query(database, sql, params)


def weekday_trips(database: Path, filters: Filters) -> pl.DataFrame:
    """Average trips per day for each weekday, Monday first.

    A month can hold five Wednesdays and four Mondays, so the total is divided
    by the number of dates of that weekday, not shown as it is.
    """
    where, params = where_clause(filters)
    sql = f"""
        select isodow(pickup_date) as day_number,
               dayname(pickup_date) as weekday,
               count(*) as trips,
               count(distinct pickup_date) as days,
               count(*) / count(distinct pickup_date) as avg_trips_per_day
        from fct_trips {where}
        group by day_number, weekday
        order by day_number
    """  # noqa: S608
    return cached_query(database, sql, params)


def payment_type_totals(database: Path, filters: Filters) -> pl.DataFrame:
    """Trips and total charged per payment type, largest total first."""
    where, params = where_clause(filters)
    # With USING there is a single payment_type column, so the filter on it works.
    sql = f"""
        select payment_type_name,
               count(*) as trips,
               sum(total_amount_cents)::bigint as total_charged_cents
        from fct_trips
        join dim_payment_type using (payment_type)
        {where}
        group by payment_type_name
        order by total_charged_cents desc
    """  # noqa: S608
    return cached_query(database, sql, params)


def top_pickup_zones(database: Path, filters: Filters) -> pl.DataFrame:
    """The 10 pickup zones with most trips."""
    return _top_zones(database, filters, "pickup_location_id")


def top_dropoff_zones(database: Path, filters: Filters) -> pl.DataFrame:
    """The 10 drop-off zones with most trips."""
    return _top_zones(database, filters, "dropoff_location_id")


def _top_zones(database: Path, filters: Filters, zone_column: str) -> pl.DataFrame:
    """Zones 264 (Unknown) and 265 (Outside of NYC) are left out of the ranking."""
    where, params = where_clause(filters)
    sql = f"""
        select zone, borough, count(*) as trips
        from fct_trips
        join dim_zone on location_id = {zone_column} and not is_unknown_zone
        {where}
        group by location_id, zone, borough
        order by trips desc, location_id
        limit 10
    """  # noqa: S608
    return cached_query(database, sql, params)


def fare_by_distance(database: Path, filters: Filters) -> pl.DataFrame:
    """Average fare per distance band, shortest band first."""
    where, params = where_clause(filters)
    sql = f"""
        select case
                   when trip_distance_miles < 1 then '0–1 mi'
                   when trip_distance_miles < 2 then '1–2 mi'
                   when trip_distance_miles < 3 then '2–3 mi'
                   when trip_distance_miles < 5 then '3–5 mi'
                   when trip_distance_miles < 10 then '5–10 mi'
                   when trip_distance_miles < 20 then '10–20 mi'
                   else '20+ mi'
               end as distance_band,
               count(*) as trips,
               round(avg(fare_amount_cents))::bigint as avg_fare_cents
        from fct_trips {where}
        group by distance_band
        order by min(trip_distance_miles)
    """  # noqa: S608
    return cached_query(database, sql, params)
