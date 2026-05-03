-- Returns rows where cost_eur is negative — should return 0 rows
select *
from {{ ref('fct_comic_metrics') }}
where cost_eur < 0