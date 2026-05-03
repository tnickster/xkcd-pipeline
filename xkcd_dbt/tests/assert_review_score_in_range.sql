-- Returns rows where views are outside 0-10000 — should return 0 rows
select *
from {{ ref('fct_comic_metrics') }}
where views < 0 or views > 10000