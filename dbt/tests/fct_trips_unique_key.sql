-- (source_month, source_row_id) is the key of fct_trips: one row per trip. A
-- row in the result is a trip that appears more than once.
select
    source_month,
    source_row_id,
    count(*) as row_count
from {{ ref('fct_trips') }}
group by source_month, source_row_id
having count(*) > 1
