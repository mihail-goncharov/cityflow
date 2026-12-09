-- (source_month, rule) is the key of pipeline_rule_counts. A row in the result
-- is a key that appears more than once.
select
    source_month,
    rule,
    count(*) as row_count
from {{ ref('pipeline_rule_counts') }}
group by source_month, rule
having count(*) > 1
