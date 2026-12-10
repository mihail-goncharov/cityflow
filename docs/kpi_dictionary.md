# KPI dictionary

**Status:** implemented for AB#5; the dashboard KPIs (section 6) were added for
AB#7. Every metric in the Gold marts ([`gold.md`](gold.md), section 3) and on
the dashboard is defined here. A metric that is not in this document must not
appear in a mart or on the dashboard.

All metrics are computed from Silver ([`medallion.md`](medallion.md), section
4), so every counted trip has already passed the quality rules.


## 1. Common rules

- **Grain.** Every metric is computed per row of its mart: per `pickup_date`,
  per `pickup_date` + `pickup_hour`, or per `pickup_date` +
  `pickup_location_id`.
- **Denominator.** Every average divides by `trip_count` of the same mart row.
  A mart row exists only if it has at least one trip, so the denominator is
  never 0.
- **Nulls.** All input columns used below are not null in Silver
  (`medallion.md` section 4.4), so no metric has to skip or replace nulls. The
  staging model tests this with `not_null`, so a broken assumption fails the
  build instead of silently changing an average.
- **Money is exact.** Money is summed as integer cents (`BIGINT`), so totals
  have no floating-point error and reconcile exactly with Silver.
- **Rounding of money averages:** to whole cents, half away from zero, from the
  exact value `sum / count` (not from a float). The result is `BIGINT` cents.
- **Rounding of other averages:** distance to 2 decimals (miles), duration to 1
  decimal (seconds), `DOUBLE`. Ties are not meaningful for these measures.
- **Units.** Money is in US cents (divide by 100 for dollars, which is a
  display decision for the dashboard). Distance is in miles as reported by the
  taximeter. Time is in seconds.
- **Unknown zones** (IDs 264 and 265) are included in every metric. They are
  excluded only where a consumer filters on `is_unknown_pickup_zone`
  explicitly.


## 2. What the money columns mean

| Term | Silver column | Meaning |
|---|---|---|
| **Metered fare** | `fare_amount_cents` | The time-and-distance fare calculated by the meter. Excludes surcharges, taxes, tolls and tips. |
| **Total charged** | `total_amount_cents` | Everything charged to the passenger: fare, surcharges, taxes, tolls and card tips. |
| **Tip** | `tip_amount_cents` | The tip recorded by the meter. Card tips only: a cash trip shows 0 even if the passenger tipped. |

- Neither is **net revenue or profit**. They are amounts charged to passengers,
  before driver pay, fees and costs, which the data does not contain. They must
  not be labelled as revenue in the dashboard.
- **Cash tips are not recorded** by TLC (`dataset.md`). `total_amount`
  includes card tips only, so total charged is lower than what passengers
  really paid on cash trips.
- In accepted trips `fare_amount` is above 0 and at most 1,000 dollars. Other
  money columns, including `total_amount`, can be negative (refunds and
  adjustments, `medallion.md` section 4.1), so a total charged can include
  negative trips.


## 3. Metrics

### `trip_count`

| | |
|---|---|
| Meaning | Number of accepted trips at the grain. |
| SQL | `count(*)` |
| Input | Silver rows (one row = one trip; duplicates are separate trips) |
| Type, unit | `BIGINT`, trips |
| Used in | all three marts |
| Limitations | Counts accepted trips only; rejected trips are in Quarantine. |

### `total_fare_cents`

| | |
|---|---|
| Meaning | Sum of the metered fare. |
| SQL | `sum(fare_amount_cents)` |
| Input | `fare_amount_cents` |
| Type, unit | `BIGINT`, US cents |
| Used in | all three marts |
| Limitations | Not revenue (section 2). |

### `total_charged_cents`

| | |
|---|---|
| Meaning | Sum of the total amount charged to passengers. |
| SQL | `sum(total_amount_cents)` |
| Input | `total_amount_cents` |
| Type, unit | `BIGINT`, US cents |
| Used in | `mart_daily_trips` |
| Limitations | Not revenue; excludes cash tips; can include negative adjustments (section 2). |

### `avg_fare_cents`

| | |
|---|---|
| Meaning | Average metered fare per trip. |
| SQL | `sum(fare_amount_cents) / count(*)`, rounded to whole cents, half away from zero, with integer arithmetic only: `sign(s) * ((2 * abs(s) + n) // (2 * n))` where `s` is the fare sum and `n` the trip count (`//` is integer division). For 2,001 cents over 2 trips this gives 1,001. |
| Input | `fare_amount_cents` |
| Type, unit | `BIGINT`, US cents |
| Denominator | `trip_count` of the same row |
| Used in | `mart_hourly_demand` |
| Limitations | Rounded, so `avg_fare_cents * trip_count` is close to but not always equal to `total_fare_cents`. Reconcile with the total, not the average. |

### `avg_trip_distance_miles`

| | |
|---|---|
| Meaning | Average trip distance. |
| SQL | `round(avg(trip_distance), 2)` |
| Input | `trip_distance` |
| Type, unit | `DOUBLE`, miles |
| Denominator | `trip_count` of the same row |
| Used in | `mart_daily_trips`, `mart_pickup_zone_daily` |
| Limitations | Distance is the taximeter's value; accepted trips have 0 < distance <= 200. |

### `avg_trip_duration_seconds`

| | |
|---|---|
| Meaning | Average time from pickup to dropoff. |
| SQL | `round(avg(trip_duration_seconds), 1)` |
| Input | `trip_duration_seconds` |
| Type, unit | `DOUBLE`, seconds |
| Denominator | `trip_count` of the same row |
| Used in | `mart_daily_trips`, `mart_pickup_zone_daily` |
| Limitations | Timestamps have no time zone, so a duration on a daylight-saving changeover night can be off by one hour (`medallion.md` section 5). Accepted trips last 1 to 18,000 seconds. |


## 4. Zone attributes (not metrics)

`mart_pickup_zone_daily` also carries the pickup zone's descriptive columns
from `dim_zone`. They are labels, not measures, and are never aggregated.

| Column | Source | Notes |
|---|---|---|
| `pickup_borough` | `Borough` | `Unknown` for ID 264 |
| `pickup_zone` | `Zone` | `Outside of NYC` for ID 265; names are not unique |
| `pickup_service_zone` | `service_zone` | |
| `is_unknown_pickup_zone` | ID is 264 or 265 | Filter on this to exclude unknown zones from a ranking |


## 5. Reconciliation

For each month in the build, these must hold (tested, `gold.md` section 5):

- `sum(trip_count)` of each mart = number of Silver rows.
- `sum(total_fare_cents)` of each mart = `sum(fare_amount_cents)` of Silver.
- `sum(total_charged_cents)` of `mart_daily_trips` =
  `sum(total_amount_cents)` of Silver.
- `fct_trips` has one row per Silver row, and its sums of
  `fare_amount_cents`, `tip_amount_cents` and `total_amount_cents` equal
  Silver's.

Averages are not reconciled, because rounding makes them inexact by design.


## 6. Dashboard KPIs

`fct_trips` ([`gold.md`](gold.md), section 3) holds no metrics: it has one row
per trip at trip grain. The dashboard ([`dashboard.md`](dashboard.md)) computes
these six KPIs from it, over the trips that match the sidebar filters, with the
rules of sections 1 and 2 (money summed in integer cents, unknown zones
included unless filtered out, averages from totals).

| KPI (label on the page) | SQL over the filtered trips | Unit, rounding | Notes |
|---|---|---|---|
| **Trips** | `count(*)` | trips | |
| **Total charged** | `sum(total_amount_cents)` | US cents, shown in dollars | The issue's "total revenue". Not revenue (section 2): excludes cash tips, can include negative adjustments. The page says so next to the value. |
| **Average distance** | `avg(trip_distance_miles)` | miles, 2 decimals | |
| **Average duration** | `avg(trip_duration_seconds)` | seconds, shown in minutes with 1 decimal | |
| **Average fare** | `sum(fare_amount_cents) / count(*)` | whole cents, half away from zero, as `avg_fare_cents` (section 3) | Metered fare only. |
| **Average card tip** | `sum(tip_amount_cents) / count(*)` over the trips with `payment_type = 1` (credit card) | whole cents, half away from zero | Card trips only, see below. No value when the filters leave no card trip. |

**Why "Total charged" and not "revenue".** `total_amount` is what passengers
were charged, before driver pay, fees and costs, and without cash tips. Section
2 forbids labelling it revenue, so the page uses "Total charged" for the
issue's "total revenue", and the charts that the issue calls revenue (revenue
trend, revenue by payment type) use the same measure and label.

**Why the tip is averaged over card trips.** TLC records tips only for card
payments: a cash trip always has a tip of 0. Averaging over all trips mixes
those zeros in and looks like a real average when it is not. Measured on
January and February 2025:

| Payment type | Trips | Average tip | Trips with a tip |
|---|---|---|---|
| 1 Credit card | 4,735,111 | $4.08 | 94.2% |
| 0 Flex Fare trip | 1,041,509 | $0.45 | 10.4% |
| 2 Cash | 685,403 | $0.00 | 0.0% |
| 3, 4 No charge, Dispute | 94,205 | $0.01 to $0.02 | 0.1% |

Over all trips the average would be $3.02. Flex Fare trips (code 0) are left
out too: the payment method of a Flex Fare trip is not recorded, and only
10.4% of them have a tip.

**Empty result.** When the filters match no trip, the page shows "No trips
match these filters" instead of the KPIs; no average is computed from zero
trips.


## 7. Chart measures

The nine dashboard charts use only the measures above, grouped differently.
Each is computed over the trips that match the sidebar filters
(`src/cityflow/dashboard/chart_queries.py`).

| Chart | Grouped by | Measure | Notes |
|---|---|---|---|
| Daily trips | `pickup_date` | trips | A date without trips has no point. |
| Monthly trips | month of `pickup_date` (`date_trunc('month', ...)`) | trips | The pickup month, as for every Gold date (New York local time), not `source_month`. A date filter that starts or ends inside a month shows only the part of the month it covers. |
| Total charged over time | `pickup_date` | total charged | The issue's "revenue trend"; not revenue (section 2). |
| Trips by hour | `pickup_hour`, 0 to 23 | trips | An hour without trips has no bar. |
| Trips by day of week | ISO weekday, Monday first | average trips per day: trips / days | `days` is the number of dates of that weekday among the filtered trips. January 2025 has five Wednesdays, Thursdays and Fridays and four of every other day, so raw totals would make those days look busier. A date on which the filters match no trip is not counted. |
| Total charged by payment type | `payment_type`, named from `dim_payment_type` | total charged, and trips | The issue's "revenue by payment type". |
| Top 10 pickup zones | `pickup_location_id`, named from `dim_zone` | trips | Zones 264 and 265 are left out of the ranking ([`gold.md`](gold.md), section 3). Ties go to the lower zone ID. |
| Top 10 drop-off zones | `dropoff_location_id` | trips | As for pickups. |
| Average fare by distance | distance band: 0–1, 1–2, 2–3, 3–5, 5–10, 10–20, 20+ miles, lower bound included | average fare in whole cents, half away from zero | A band without trips is not listed. |
