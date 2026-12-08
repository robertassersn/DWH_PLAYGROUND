"""Everything that talks to autoplius.lt: HTTP, retries, rate limiting and parsing.

No dlt here: autoplius_claude.py imports these and turns the results into resources.
"""
import logging
import math
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

import requests
import xmltodict
from tenacity import (
    retry, retry_if_exception, stop_after_attempt,
    wait_exponential, before_sleep_log,
)

log = logging.getLogger("autoplius")

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/158.0.0.0 Safari/537.36"
}
LOOKUP_URL = "https://autoplius.lt/importhandler?datacollector=1&category_id=2"
MODELS_URL = "https://autoplius.lt/api/vehicle/models?make_id={make_id}&category_id=2"
SEARCH_URL = ("https://autoplius.lt/skelbimai/naudoti-automobiliai"
              "?make_id={make_id}&model_id={model_id}&order_by=2&order_direction=DESC&page_nr={page_nr}")

LISTINGS_PER_PAGE = 20
LISTING_WORKERS = 4          # threads overlap network latency; the rate limiter sets the pace
REQUESTS_PER_SECOND = 2.5    # Cloudflare: ~2.6 req/s sequential was fine; 8 parallel unthrottled got a ~6 min 429 block
RATE_LIMIT_PAUSE = 60        # seconds every worker waits after a 429

# Regular result cards only: class="announcement-item ..." (not the promoted "announcement-top-item")
LISTING_RE = re.compile(
    r'<a href="(https://autoplius\.lt/skelbimai/[^"]+-(\d+)\.html)"\s+class="announcement-item[ "]'
)


# ---------- HTTP plumbing ----------

def is_retryable(error):
    if isinstance(error, (requests.ConnectionError, requests.Timeout)):
        return True
    if isinstance(error, requests.HTTPError):
        status = error.response.status_code
        return status == 429 or status >= 500
    return False


class RateLimiter:
    """Shared across worker threads: spaces request starts evenly and pauses
    everyone when Cloudflare answers 429."""

    def __init__(self, per_second: float):
        self.interval = 1.0 / per_second
        self.next_slot = 0.0
        self.lock = threading.Lock()

    def wait(self):
        with self.lock:
            now = time.monotonic()
            slot = max(now, self.next_slot)
            self.next_slot = slot + self.interval
        time.sleep(max(0.0, slot - now))

    def pause(self, seconds: float):
        with self.lock:
            self.next_slot = max(self.next_slot, time.monotonic() + seconds)


limiter = RateLimiter(REQUESTS_PER_SECOND)
_thread_local = threading.local()


def _session():
    if not hasattr(_thread_local, "session"):
        _thread_local.session = requests.Session()
        _thread_local.session.headers.update(HEADERS)
    return _thread_local.session


@retry(
    retry=retry_if_exception(is_retryable),
    stop=stop_after_attempt(6),
    wait=wait_exponential(multiplier=1, max=10),   # the limiter's pause does the real waiting on 429
    before_sleep=before_sleep_log(log, logging.WARNING),
    reraise=True,
)
def get(url):
    limiter.wait()
    response = _session().get(url, timeout=30)
    if response.status_code == 429:
        retry_after = response.headers.get("Retry-After", "")
        limiter.pause(int(retry_after) if retry_after.isdigit() else RATE_LIMIT_PAUSE)
    response.raise_for_status()
    return response


# ---------- endpoints ----------

def fetch_lookup_values():
    """Filter dictionaries (makes, fuel types, colours, ...) as {"key": field, **option} rows, grouped per field."""
    # Fix the raw "&" (e.g. "Lynk & Co"), otherwise parsing fails
    xml_text = re.sub(r"&(?!#?\w+;)", "&amp;", get(LOOKUP_URL).text)
    data = xmltodict.parse(xml_text)["integration"]["response"]
    for field, section in data.items():
        if not isinstance(section, dict):
            continue                       # skips '@type' and empty sections
        options = section.get("item") or section.get("feature")
        yield [{"key": field, **option} for option in options]


def fetch_models(make_id):
    return get(MODELS_URL.format(make_id=make_id)).json()


def fetch_listing_page(make_id, model_id, page_nr):
    """(listing_id, url) for each regular result card on one search page."""
    html = get(SEARCH_URL.format(make_id=make_id, model_id=model_id, page_nr=page_nr)).text
    return [(int(listing_id), link) for link, listing_id in LISTING_RE.findall(html)]


def listing_pages(models):
    """(make_id, model_id, page_nr) for every search page, from (make_id, model_id, listing_count)."""
    return [
        (make_id, model_id, page_nr)
        for make_id, model_id, count in models
        for page_nr in range(1, math.ceil(count / LISTINGS_PER_PAGE) + 1)
    ]


def iter_listing_pages(pages, max_workers=LISTING_WORKERS):
    """Fetch pages concurrently; yield (page, items) as each finishes. Failed pages are logged and skipped."""
    log.info("Fetching %d search pages with %d workers", len(pages), max_workers)
    failed = 0
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        futures = {pool.submit(fetch_listing_page, *p): p for p in pages}
        for i, future in enumerate(as_completed(futures), start=1):
            page = futures[future]
            try:
                yield page, future.result()
            except Exception as e:
                failed += 1
                log.warning("Failed make_id=%s model_id=%s page=%s: %s", *page, e)
            if i % 200 == 0:
                log.info("[%d/%d] pages done", i, len(pages))
    log.info("Done: %d pages (%d failed)", len(pages), failed)
