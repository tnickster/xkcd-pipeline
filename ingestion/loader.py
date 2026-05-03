"""BigQuery helpers, table creation, state check, and comic upserts."""

import logging
import os

from dotenv import load_dotenv
from google.api_core.exceptions import Conflict, NotFound
from google.cloud import bigquery

load_dotenv()

logger = logging.getLogger(__name__)

os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = os.getenv("GOOGLE_APPLICATION_CREDENTIALS")
PROJECT_ID = os.getenv("PROJECT_ID")
DATASET = os.getenv("DATASET")
TABLE = os.getenv("TABLE")

_client = None


def get_client():
    """Initialize BigQuery client lazily — only when first needed."""
    global _client
    if _client is None:
        _client = bigquery.Client(project=PROJECT_ID)
    return _client


def create_raw_table():
    """Create the raw_comics table in BigQuery if it doesn't exist yet."""
    table_ref = f"{PROJECT_ID}.{DATASET}.{TABLE}"

    schema = [
        bigquery.SchemaField("num", "INTEGER"),
        bigquery.SchemaField("title", "STRING"),
        bigquery.SchemaField("safe_title", "STRING"),
        bigquery.SchemaField("alt", "STRING"),
        bigquery.SchemaField("img", "STRING"),
        bigquery.SchemaField("transcript", "STRING"),
        bigquery.SchemaField("year", "STRING"),
        bigquery.SchemaField("month", "STRING"),
        bigquery.SchemaField("day", "STRING"),
        bigquery.SchemaField("news", "STRING"),
        bigquery.SchemaField("link", "STRING"),
        bigquery.SchemaField("ingested_at", "TIMESTAMP"),
    ]

    table = bigquery.Table(table_ref, schema=schema)

    try:
        get_client().create_table(table)
        logger.info(f"Created table {table_ref}")
    except Conflict:
        logger.info("Table already exists, skipping creation")
    except Exception as e:
        logger.error(f"Unexpected error creating table: {e}")
        raise


def get_latest_comic_in_bq():
    """Check BigQuery for the highest comic number already loaded.
    Returns 0 if the table is empty or doesn't exist yet.
    """
    query = f"""
        SELECT MAX(num) AS max_num
        FROM `{PROJECT_ID}.{DATASET}.{TABLE}`
    """

    try:
        result = get_client().query(query).result()
        for row in result:
            latest = row.max_num if row.max_num else 0
            logger.info(f"Latest comic in BigQuery: {latest}")
            return latest
    except NotFound:
        logger.info("Table not found, starting from 0")
        return 0
    except Exception as e:
        logger.error(f"Failed to query BigQuery: {e}")
        raise


def insert_comic(comic):
    """Upserts a comic via MERGE. Safe to re-run."""
    merge_query = f"""
        MERGE `{PROJECT_ID}.{DATASET}.{TABLE}` AS target
        USING (
            SELECT
                @num AS num,
                @title AS title,
                @safe_title AS safe_title,
                @alt AS alt,
                @img AS img,
                @transcript AS transcript,
                @year AS year,
                @month AS month,
                @day AS day,
                @news AS news,
                @link AS link,
                CURRENT_TIMESTAMP() AS ingested_at
        ) AS source
        ON target.num = source.num

        WHEN MATCHED THEN
            UPDATE SET
                title = source.title,
                safe_title = source.safe_title,
                alt = source.alt,
                img = source.img,
                transcript = source.transcript,
                year = source.year,
                month = source.month,
                day = source.day,
                news = source.news,
                link = source.link

        WHEN NOT MATCHED THEN
            INSERT (num, title, safe_title, alt, img, transcript, year, month, day, news, link, ingested_at)
            VALUES (source.num, source.title, source.safe_title, source.alt, source.img,
                    source.transcript, source.year, source.month, source.day, source.news, source.link, source.ingested_at)
    """

    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("num", "INTEGER", comic['num']),
            bigquery.ScalarQueryParameter("title", "STRING", comic['title']),
            bigquery.ScalarQueryParameter("safe_title", "STRING", comic['safe_title']),
            bigquery.ScalarQueryParameter("alt", "STRING", comic['alt']),
            bigquery.ScalarQueryParameter("img", "STRING", comic['img']),
            bigquery.ScalarQueryParameter("transcript", "STRING", comic['transcript']),
            bigquery.ScalarQueryParameter("year", "STRING", comic['year']),
            bigquery.ScalarQueryParameter("month", "STRING", comic['month']),
            bigquery.ScalarQueryParameter("day", "STRING", comic['day']),
            bigquery.ScalarQueryParameter("news", "STRING", comic.get('news', '')),
            bigquery.ScalarQueryParameter("link", "STRING", comic.get('link', '')),
        ]
    )

    try:
        get_client().query(merge_query, job_config=job_config).result()
        logger.info(f"Successfully upserted comic {comic['num']}: {comic['title']}")
    except Exception as e:
        logger.error(f"Error upserting comic {comic['num']}: {e}")
        raise