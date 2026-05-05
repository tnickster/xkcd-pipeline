-- Returns rows where cost_eur is negative, should return 0 rows
SELECT *
FROM {{ ref('fct_comic_metrics') }}
WHERE cost_eur < 0