
from contextlib import contextmanager
from datetime import datetime, timezone
from urllib.parse import parse_qs, urlparse
import requests 
import xmltodict
import re
import math
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
import dlt
import psycopg2
from selenium import webdriver
from selenium.webdriver.chrome.options import Options
from selenium.webdriver.common.by import By
from selenium.webdriver.common.keys import Keys
from selenium.webdriver.support import expected_conditions as EC
from selenium.webdriver.support.ui import WebDriverWait
import logging

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("autoplius")
from tenacity import (
    retry, retry_if_exception, stop_after_attempt,
    wait_exponential, before_sleep_log,
)

def is_retryable(error):
    if isinstance(error, (requests.ConnectionError, requests.Timeout)):
        return True
    if isinstance(error, requests.HTTPError):
        status = error.response.status_code
        return status == 429 or status >= 500
    return False

@retry(
    retry=retry_if_exception(is_retryable),
    stop=stop_after_attempt(2),
    wait=wait_exponential(multiplier=2, max=120),
    before_sleep=before_sleep_log(log, logging.WARNING),
    reraise=True,
)
def get_request(url, headers):
    response = requests.get(url, headers=headers, timeout=30)
    response.raise_for_status()
    return response

def get_make_ids():
    creds = dlt.secrets["destination.postgres.credentials"]
    query = """
        select id
        from autoplius.lookup_values
        where 
            key = 'make_id'
        order by id::int asc
    """
    with psycopg2.connect(
        host=creds["host"],
        port=creds["port"],
        dbname=creds["database"],
        user=creds["username"],
        password=creds["password"],
    ) as conn:
        with conn.cursor() as cur:
            cur.execute(query)
            return [row[0] for row in cur.fetchall()]

# ---------- dlt ----------

@dlt.source(name="autoplius")
def autoplius_source(job_run_id: str):

    # @dlt.resource(name="vehicle_makes", write_disposition="merge", primary_key="make_id")
    # def vehicle_makes() -> Iterator[dict]:
    #     extracted_at = utc_now()
    #     with browser_session() as (driver, wait):
    #         prepare_search_form(driver, wait)
    #         for record in iter_make_records(driver, wait):
    #             yield add_run_metadata(record, job_run_id, extracted_at)

    @dlt.resource(name="vehicle_models", write_disposition="replace")
    def vehicle_models():

        make_ids = get_make_ids()
        total = len(make_ids)
        log.info("Extracting models for %d brands", total)
    
        headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                          "(KHTML, like Gecko) Chrome/158.0.0.0 Safari/537.36"
        }
        for i, make_id in enumerate(make_ids, start=1):
            url = f"https://autoplius.lt/api/vehicle/models?make_id={make_id}&category_id=2"
            response = get_request(url, headers=headers)
            response.raise_for_status()
            models = response.json()
            log.info("[%d/%d] make_id=%s: %d models", i, total, make_id, len(models))
            yield models

        log.info("Done: models extracted for %d brands", total)


    @dlt.resource(name='lookup_values', write_disposition="replace")
    def lookup_values():
        headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                        "(KHTML, like Gecko) Chrome/158.0.0.0 Safari/537.36"
        }
        url = 'https://autoplius.lt/importhandler?datacollector=1&category_id=2'
        response = get_request(url, headers=headers)
        response.raise_for_status()
        # Fix the raw "&" (e.g. "Lynk & Co"), otherwise parsing fails
        xml_text = re.sub(r"&(?!#?\w+;)", "&amp;", response.text)

        data = xmltodict.parse(xml_text)
        data = data['integration']['response'] 
        for field, section in data.items():
            if not isinstance(section, dict):
                continue                       # skips '@type' and empty sections
            options = section.get("item") or section.get("feature")
            yield [{"key": field, **option} for option in options]

    @dlt.resource(name="listing_urls", write_disposition="replace", primary_key="listing_id")
    def listing_urls(max_workers: int = LISTING_WORKERS):
        """Every listing link for every make/model, read from the search result pages.

        Page counts come from vehicle_models.badge (live listing count, 20 per page),
        so run vehicle_models first. Pages are fetched concurrently; promoted
        "top" cards (repeated on every page) are ignored.
        """
        extracted_at = datetime.now(timezone.utc)
        pages = [
            (make_id, model_id, page_nr)
            for make_id, model_id, badge in get_models_with_listings()
            for page_nr in range(1, math.ceil(badge / LISTINGS_PER_PAGE) + 1)
        ]
        log.info("Fetching %d search pages with %d workers", len(pages), max_workers)

        seen, failed = set(), 0
        with ThreadPoolExecutor(max_workers=max_workers) as pool:
            futures = {pool.submit(fetch_listing_page, *p): p for p in pages}
            for i, future in enumerate(as_completed(futures), start=1):
                make_id, model_id, page_nr = futures[future]
                try:
                    items = future.result()
                except Exception as e:  # keep going, log the page that failed
                    failed += 1
                    log.warning("Failed make_id=%s model_id=%s page=%s: %s", make_id, model_id, page_nr, e)
                    continue
                batch = []
                for listing_id, url in items:
                    if listing_id in seen:      # sort order can shift a listing onto two pages
                        continue
                    seen.add(listing_id)
                    batch.append({
                        "listing_id": listing_id, "url": url,
                        "make_id": make_id, "model_id": model_id, "page_nr": page_nr,
                        "job_run_id": job_run_id, "extracted_at": extracted_at,
                    })
                if batch:
                    yield batch
                if i % 200 == 0:
                    log.info("[%d/%d] pages done, %d listings so far", i, len(pages), len(seen))

        log.info("Done: %d listings from %d pages (%d failed)", len(seen), len(pages), failed)

    return vehicle_models(), lookup_values(), listing_urls()


# ---------- listing urls helpers ----------

LISTINGS_PER_PAGE = 20
LISTING_WORKERS = 4          # threads overlap network latency; the rate limiter sets the pace
REQUESTS_PER_SECOND = 2.5    # Cloudflare: ~2.6 req/s sequential was fine; 8 parallel unthrottled got a ~6 min 429 block
RATE_LIMIT_PAUSE = 60        # seconds every worker waits after a 429
SEARCH_URL = ("https://autoplius.lt/skelbimai/naudoti-automobiliai"
              "?make_id={make_id}&model_id={model_id}&order_by=2&order_direction=DESC&page_nr={page_nr}")
HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/158.0.0.0 Safari/537.36"
}
# Regular result cards only: class="announcement-item ..." (not "announcement-top-item")
LISTING_RE = re.compile(
    r'<a href="(https://autoplius\.lt/skelbimai/[^"]+-(\d+)\.html)"\s+class="announcement-item[ "]'
)
_thread_local = threading.local()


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
def fetch_listing_page(make_id, model_id, page_nr):
    url = SEARCH_URL.format(make_id=make_id, model_id=model_id, page_nr=page_nr)
    limiter.wait()
    response = _session().get(url, timeout=30)
    if response.status_code == 429:
        retry_after = response.headers.get("Retry-After", "")
        limiter.pause(int(retry_after) if retry_after.isdigit() else RATE_LIMIT_PAUSE)
    response.raise_for_status()
    return [(int(listing_id), link) for link, listing_id in LISTING_RE.findall(response.text)]


def get_models_with_listings():
    creds = dlt.secrets["destination.postgres.credentials"]
    query = """
        select make_id, id, badge
        from autoplius.vehicle_models
        where badge > 0
        order by make_id, id
    """
    with psycopg2.connect(
        host=creds["host"],
        port=creds["port"],
        dbname=creds["database"],
        user=creds["username"],
        password=creds["password"],
    ) as conn:
        with conn.cursor() as cur:
            cur.execute(query)
            return cur.fetchall()



# ---------- example run ----------

def create_pipeline():
    return dlt.pipeline(
        pipeline_name="autoplius",
        destination="postgres",
        dataset_name="autoplius",
    )

pipeline = create_pipeline()

# pipeline.run(source.with_resources("lookup_values"))                   # only lookups
# pipeline.run(source.with_resources("vehicle_models"))                   # only makes/models
# pipeline.run(source.with_resources("lookup_values", "vehicle_makes"))  # both


def new_job_run_id():
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")

source = autoplius_source(job_run_id=new_job_run_id())

# def main():
#     pipeline = create_pipeline()
#     # load_info = pipeline.run(autoplius_source(job_run_id=new_job_run_id()))
#     load_info = pipeline.run(source.with_resources("lookup_values"))
#     print(load_info)


if __name__ == "__main__":
    print(pipeline.run(source.with_resources("lookup_values")))
    print(pipeline.run(source.with_resources("vehicle_models")))
    print(pipeline.run(source.with_resources("listing_urls")))