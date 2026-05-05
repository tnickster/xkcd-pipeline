-- Returns rows where review score is outside 1.0-10.0 — should return 0 rows
SELECT *
FROM {{ ref('fct_comic_metrics') }}
WHERE customer_review_score < 1.0 or customer_review_score > 10.0