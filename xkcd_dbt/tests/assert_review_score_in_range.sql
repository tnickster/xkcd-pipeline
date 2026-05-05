-- Returns rows where views are outside 0-10000, should return 0 rows
SELECT *
FROM {{ ref('fct_comic_metrics') }}
WHERE views < 0 or views > 10000