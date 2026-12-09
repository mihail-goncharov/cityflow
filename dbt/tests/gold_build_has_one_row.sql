-- gold_build describes the last build, so it has exactly one row. A row in the
-- result means it has none or several.
select count(*) as row_count
from {{ ref('gold_build') }}
having count(*) != 1
