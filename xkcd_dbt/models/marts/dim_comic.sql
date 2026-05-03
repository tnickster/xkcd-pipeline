WITH stg AS (
    SELECT * FROM {{ ref('stg_comics') }}
),

final AS (
    SELECT
        {{ dbt_utils.generate_surrogate_key(['comic_num']) }} as comic_key,
        comic_num,
        title,
        safe_title,
        alt_text,
        img_url,
        transcript,
        title_letter_count,
        title_total_char_count,
        has_transcript,
        CAST(FORMAT_DATE('%Y%m%d', publish_date) AS INT64)  AS date_id
    FROM stg
)

SELECT * FROM final