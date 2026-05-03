"""Picks up from the last loaded comic in BigQuery and fetches forward."""
import logging
import os
import time

from dotenv import load_dotenv

from api import fetch_comic, fetch_comic_with_retry, API_DELAY
from loader import create_raw_table, get_latest_comic_in_bq, insert_comic

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s = %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)


def main():
    """Fetch all comics missing from BigQuery and load them into the raw table."""
    logger.info("Starting XKCD comic ingestion")

    create_raw_table()

    try:
        latest_comic = fetch_comic()
    except Exception as e:
        logger.error(f"Could not fetch latest comic from XKCD API: {e}")
        return

    latest_num = latest_comic["num"]
    logger.info(f"Latest comic on XKCD: {latest_num}")

    latest_in_bq = get_latest_comic_in_bq()
    logger.info(f"Latest comic in BigQuery: {latest_in_bq}")

    inserted = skipped = failed = 0

    for comic_num in range(latest_in_bq + 1, latest_num + 1):
        if comic_num == 404:
            logger.warning("Skipping comic 404, known missing comic")
            skipped += 1
            continue

        comic = fetch_comic_with_retry(comic_num)

        if comic:
            try:
                insert_comic(comic)
                inserted += 1
            except Exception:
                failed += 1
            time.sleep(API_DELAY)
        else:
            logger.warning(f"Skipping comic {comic_num}, could not fetch after all retries")
            skipped += 1

    logger.info(f"Ingestion complete: {inserted} inserted, {skipped} skipped, {failed} failed")


if __name__ == "__main__":
    main()