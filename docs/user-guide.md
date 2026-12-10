# User guide

How to use the CityFlow dashboard to explore NYC yellow taxi trips, and how to
read its numbers correctly. For running and deploying the dashboard, see the
README ("Dashboard") and [`dashboard.md`](dashboard.md).

## 1. Opening the dashboard

| Where it runs | Address |
|---|---|
| On your machine (`uv run streamlit run src/cityflow/dashboard/app.py` or Docker) | http://localhost:8501 |
| On the CityFlow VM | open a tunnel first: `ssh -L 8501:127.0.0.1:8501 <user>@cityflow-dev`, then http://localhost:8501 |

The dashboard only reads the Gold database. It never changes data, so you can
click, filter and reload freely.

The sidebar has two pages: **Trips** for the analysis and **Pipeline status**
for where the data came from and how much of it was rejected.

## 2. Trips page

![Trips page](images/dashboard-trips.png)

Under the title, the page shows the period Gold covers, for example
"Gold covers 1 Jan 2025 to 28 Feb 2025."

### Filters (sidebar)

| Filter | What it does | Empty means |
|---|---|---|
| Pickup dates | a start and an end date within the covered period; while only the start is picked, it means "from that date on" | the whole period |
| Pickup zones | one or more zones, shown as "Zone (Borough) #ID" | all zones |
| Drop-off zones | the same list | all zones |
| Payment types | Credit card, Cash, Flex Fare trip, No charge, Dispute, Unknown, Voided trip | all payment types |

Filters combine: "Pickup zone JFK Airport" and "Payment type Cash" shows cash
trips that started at JFK. **Reset filters** clears every choice. Every card
and chart on the page uses the same filters.

### KPI cards

| Card | Meaning |
|---|---|
| Trips | number of accepted trips |
| Total charged | sum of the amount charged to passengers, in whole dollars; **not revenue** (see section 4) |
| Average distance | miles per trip |
| Average duration | minutes per trip, from pickup to drop-off |
| Average fare | the metered fare per trip, without tips, tolls and surcharges |
| Average card tip | average tip on credit card trips only; `–` when no card trip matches |

### Charts

| Chart | Answers |
|---|---|
| Daily trips, Monthly trips | how demand changes over days and months |
| Total charged per day | how the amount charged changes over days |
| Trips by hour of day | the busiest and quietest hours |
| Average trips per day by day of week | which weekdays are busiest, fair to weeks with missing days |
| Top 10 pickup zones, Top 10 drop-off zones | where trips start and end; Unknown and Outside of NYC are left out |
| Total charged by payment type | how passengers pay |
| Average fare by trip distance | how fares grow with distance |

Hover over a point or bar to see its exact value. Charts can be zoomed by
dragging and reset by double-clicking.

![Trips page charts](images/dashboard-trips-charts.png)

## 3. Pipeline status page

![Pipeline status page](images/dashboard-pipeline-status.png)

Use it to check that the numbers are complete and current:

- **Last successful build:** when Gold was last built with every data test
  passing, in UTC. A failed build never appears here.
- **Months in Gold** and **Trips in Gold:** what the Trips page can show.
- **Rows rejected:** rows the quality rules removed, out of all input rows.
- **Rows per month:** for each month, when it was processed and its input,
  accepted and rejected rows, with the rejected share.
- **Rows rejected by each quality rule:** which rules removed the most rows,
  for example zero or negative fares, zero distance or trips longer than
  5 hours. Rule names such as `fare_not_positive` are explained in
  [`medallion.md`](medallion.md), section 7.

The filters of the Trips page do not apply here.

## 4. Reading the numbers correctly

- **Only accepted trips are counted.** About 6–7% of source rows fail a quality
  rule and are kept aside in Quarantine; the status page shows how many and why.
- **Total charged is not revenue.** It is what the meter recorded as charged,
  can include negative adjustments, and does not include cash tips.
- **Tips are recorded only for card trips.** A cash trip always shows a tip of
  0, which is why the tip card averages card trips only.
- **Times are New York local time**, as TLC publishes them. On the two
  daylight-saving nights a trip duration can be off by an hour.
- **Identical trips are both counted.** TLC has no trip ID, so two identical
  rows can be two real trips.
- **New months appear about two months late**, when TLC publishes them; the
  pipeline picks them up weekly.

Every metric, with its exact formula, is defined in
[`kpi_dictionary.md`](kpi_dictionary.md).

## 5. Messages

Instead of data, the page may show a message:

| Message | What it means | What to do |
|---|---|---|
| "No Gold data yet. Build Gold with Dagster first." | the pipeline has not run yet | ask the operator to run the pipeline |
| "Gold cannot be opened right now, most likely because Dagster is rebuilding it." | a build is in progress | wait a minute and reload |
| "Gold is out of date: a table the dashboard needs is missing." | Gold was built by an older version | ask the operator to rebuild Gold |
| "Gold has no trips yet." | no published month yet | ask the operator to process a month |
| "No trips match these filters." | the filter combination is too narrow | change the filters or press **Reset filters** |

## 6. Examples

| Question | How |
|---|---|
| How busy was JFK Airport in January? | Pickup dates 1–31 January, Pickup zones "JFK Airport (Queens)"; read **Trips** and the daily chart |
| When do most trips start? | no filters; **Trips by hour of day** |
| Do cash trips have lower fares than card trips? | select Payment types Cash, note **Average fare**, then switch to Credit card |
| Was a month fully processed? | **Pipeline status**, table "Rows per month" |
