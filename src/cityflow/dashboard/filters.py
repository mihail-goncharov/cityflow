"""The dashboard's filters and the SQL WHERE clause they become (docs/dashboard.md).

Every KPI and chart query on fct_trips uses where_clause, so a filter means
the same thing everywhere on the page. The chosen values travel as ?
parameters, never inside the SQL text.
"""

from dataclasses import dataclass
from datetime import date


@dataclass(frozen=True)
class Filters:
    """The sidebar's choices. An empty tuple means "all", not "none".

    Frozen and made of tuples, so it can be hashed: st.cache_data uses the
    arguments of a cached function as its cache key.
    """

    start_date: date | None = None
    end_date: date | None = None
    pickup_location_ids: tuple[int, ...] = ()
    dropoff_location_ids: tuple[int, ...] = ()
    payment_types: tuple[int, ...] = ()


def where_clause(filters: Filters) -> tuple[str, list[object]]:
    """Return the WHERE clause on fct_trips columns and its parameters.

    Returns ("", []) when nothing is filtered. Both dates are inclusive. The
    column names are unqualified, so a query that joins a dim_* table must
    leave them unambiguous: join dim_payment_type with USING (payment_type),
    which keeps a single payment_type column; dim_zone shares no column name
    with fct_trips.
    """
    conditions: list[str] = []
    params: list[object] = []
    if filters.start_date is not None:
        conditions.append("pickup_date >= ?")
        params.append(filters.start_date)
    if filters.end_date is not None:
        conditions.append("pickup_date <= ?")
        params.append(filters.end_date)
    for column, values in (
        ("pickup_location_id", filters.pickup_location_ids),
        ("dropoff_location_id", filters.dropoff_location_ids),
        ("payment_type", filters.payment_types),
    ):
        if values:
            placeholders = ", ".join("?" for _ in values)
            conditions.append(f"{column} in ({placeholders})")
            params.extend(values)
    if not conditions:
        return "", []
    return "where " + " and ".join(conditions), params
