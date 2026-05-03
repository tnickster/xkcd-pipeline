-- Returns rows where review score is outside 1.0-10.0 — should return 0 rows
select *
from {{ ref('fct_comic_metrics') }}
where customer_review_score < 1.0 or customer_review_score > 10.0