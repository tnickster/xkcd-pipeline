{{
    config(
        materialized='incremental',
        unique_key='comic_key'
    )
}}

WITH stg AS (
    SELECT * FROM {{ ref('stg_comics') }}
),

final AS (
    SELECT
        {{ dbt_utils.generate_surrogate_key(['comic_num']) }}   AS comic_key,
        comic_num,
        CAST(FORMAT_DATE('%Y%m%d', publish_date) AS INT64)      AS date_id,
        title_letter_count,
        5                                                        AS eur_per_letter,
        title_letter_count * 5                                   AS cost_eur,
        CAST(RAND() * 10000 AS INT64)                           AS views,
        ROUND(1.0 + (RAND() * 9.0), 1)                         AS customer_review_score
    FROM stg

    {% if is_incremental() %}
        WHERE comic_num NOT IN (SELECT comic_num FROM {{ this }})
    {% endif %}
)

SELECT * FROM final
