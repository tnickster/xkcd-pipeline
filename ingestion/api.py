"""XKCD API client, fetch individual comics with optional retry logic."""

import logging
import time
import requests

logger = logging.getLogger(__name__)

MAX_RETRIES = 3
BACKOFF_BASE = 2
API_DELAY = 0.1


def fetch_comic(comic_num=None):
    """Fetches a single comic by number. Omit comic_num to get the latest."""
    if comic_num is None:
        url = "https://xkcd.com/info.0.json"
    else:
        url = f"https://xkcd.com/{comic_num}/info.0.json"

    response = requests.get(url, timeout=10)
    response.raise_for_status()
    logger.info(f"Successfully fetched comic {comic_num}")

    return response.json()


def fetch_comic_with_retry(comic_num=None, max_retries=MAX_RETRIES, backoff=BACKOFF_BASE):
    """Same as fetch_comic but retries up to max_retries times
    with exponential backoff between attempts.
    """
    for attempt in range(1, max_retries + 1):
        try:
            comic = fetch_comic(comic_num)
            if comic:
                return comic
        except requests.RequestException as e:
            wait = backoff ** attempt
            logger.warning(
                f"Attempt {attempt}/{max_retries} failed for comic "
                f"{comic_num}: {e}, retrying in {wait}s"
            )
            time.sleep(wait)
    logger.error(f"All {max_retries} attempts failed for comic {comic_num}")
    return None
