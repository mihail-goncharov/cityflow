{#-
    One row per month in Gold: when Silver was processed and how many rows the
    quality rules accepted and rejected (docs/gold.md section 3). The pipeline
    status page shows it.
-#}

select
    summaries.source_month,
    manifests.processed_at,
    summaries.input_rows,
    summaries.accepted_rows,
    summaries.rejected_rows
from {{ ref('stg_quality_summaries') }} as summaries
join {{ ref('stg_silver_manifests') }} as manifests using (source_month)
