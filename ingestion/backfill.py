"""Fetches all comics from #1 to the latest. Safe to re-run."""

import logging
import time

from dotenv import load_dotenv

from api import API_DELAY, fetch_comic, fetch_comic_with_retry
from loader import create_raw_table, insert_comic

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s = %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)


def main():
    """Fetch all XKCD comics from #1 to the latest and upsert them into BigQuery."""
    logger.info("Starting XKCD comic backfill")

    create_raw_table()

    try:
        latest_comic = fetch_comic()
    except Exception as e:
        logger.error(f"Could not fetch latest comic from XKCD API: {e}")
        return

    latest_num = latest_comic["num"]
    logger.info(f"Latest comic on XKCD: {latest_num}, backfilling from #1")

    inserted = skipped = failed = 0

    for comic_num in range(1, latest_num + 1):
        if comic_num == 404:
            logger.warning("Skipping comic 404, known missing comic")
            skipped += 1
            continue

        if comic_num % 100 == 0:
            logger.info(f"Progress: {comic_num}/{latest_num}")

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

    logger.info(f"Backfill complete: {inserted} inserted, {skipped} skipped, {failed} failed")


if __name__ == "__main__":
    main()
