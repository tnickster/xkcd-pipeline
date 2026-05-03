WITH source AS (
    SELECT * FROM {{ source('xkcd_raw', 'raw_comics') }}
),

renamed AS (
    SELECT
        num                                                    AS comic_num,
        title,
        safe_title,
        alt                                                    AS alt_text,
        img                                                    AS img_url,
        transcript,
        DATE(CAST(year AS INT64),
             CAST(month AS INT64),
             CAST(day AS INT64))                               AS publish_date,
        transcript IS NOT NULL
            AND transcript != ''                               AS has_transcript,
        LENGTH(REGEXP_REPLACE(title, r'[^a-zA-Z]', ''))       AS title_letter_count,
        LENGTH(title)                                          AS title_total_char_count,
        ingested_at
    FROM source
)

SELECT * FROM renamed
