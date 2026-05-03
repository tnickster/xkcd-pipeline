WITH dates AS (
    SELECT DISTINCT publish_date
    FROM {{ ref('stg_comics') }}
),

final AS (
    SELECT
        CAST(FORMAT_DATE('%Y%m%d', publish_date) AS INT64)  AS date_id,
        publish_date                                         AS full_date,
        EXTRACT(year FROM publish_date)                      AS year,
        EXTRACT(quarter FROM publish_date)                   AS quarter,
        EXTRACT(month FROM publish_date)                     AS month,
        FORMAT_DATE('%B', publish_date)                      AS month_name,
        EXTRACT(day FROM publish_date)                       AS day_of_month,
        EXTRACT(dayofweek FROM publish_date)                 AS day_of_week,
        FORMAT_DATE('%A', publish_date)                      AS day_name,
        EXTRACT(isoweek FROM publish_date)                   AS iso_week,
        FORMAT_DATE('%A', publish_date)
            IN ('Monday', 'Wednesday', 'Friday')             AS is_xkcd_publish_day
    FROM dates
)

SELECT * FROM final
