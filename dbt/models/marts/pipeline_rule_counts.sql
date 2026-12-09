{#-
    One row per month and reject rule: how many rows the rule rejected
    (docs/gold.md section 3). Every rule is listed, with 0 when it did not
    fire. A row that broke two rules counts under both, so the counts of a
    month can add up to more than its rejected rows.
-#}

select
    source_month,
    unnest(map_keys(rule_counts)) as rule,
    unnest(map_values(rule_counts)) as rejected_rows
from {{ ref('stg_quality_summaries') }}
