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

from autoplius_parse import parse_cards, parse_detail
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
REQUESTS_PER_SECOND = 4.0    # pace while not blocked; Cloudflare's limit is a request count, not a speed (see README)
QUIET_FIRST = 120            # after a 429: silence before the first probe; blocks clear on their own after ~50 min (see README)
PROBE_GAP = 120              # then probe every 2 min...
BACKOFF_AFTER = 3            # ...until this many probes in a row are still blocked; from then on gaps double
MAX_PROBE_GAP = 720          # up to this (12 min)
MAX_BLOCK = 4 * 3600         # give up on a page after this; the job resumes on the next run



# ---------- HTTP plumbing ----------

def is_retryable(error):
    """True for errors worth retrying: connection errors, timeouts, 429 and 5xx responses.

    Used by: the @retry decorator on get() in this file.
    """
    if isinstance(error, (requests.ConnectionError, requests.Timeout)):
        return True
    if isinstance(error, requests.HTTPError):
        status = error.response.status_code
        return status == 429 or status >= 500
    return False


class RateLimiter:
    """Shared across worker threads: spaces request starts evenly, and tracks
    whether Cloudflare is currently blocking us (429).

    Used by: the module-level `limiter` in this file (get, _wait_out_block); autoplius_runs.run_listing_details
    reads limiter.blocked_seconds for its run summary.
    """

    def __init__(self, per_second: float):
        """Set the pace (per_second requests) and start in the not-blocked state.

        Used by: the module-level `limiter = RateLimiter(REQUESTS_PER_SECOND)` in this file.
        """
        self.interval = 1.0 / per_second
        self.next_slot = 0.0
        self.lock = threading.Lock()
        self.probe_lock = threading.Lock()     # while blocked, only the holder sends requests
        self.blocked_at = None
        self.probes = 0
        self.last_probe = 0.0
        self.blocked_seconds = 0.0             # total time spent blocked, for run summaries

    def wait(self):
        """Sleep until this thread's next request slot, so all threads together stay at per_second.

        Used by: get() in this file, before every normal (not probe) request.
        """
        with self.lock:
            now = time.monotonic()
            slot = max(now, self.next_slot)
            self.next_slot = slot + self.interval
        time.sleep(max(0.0, slot - now))

    def on_blocked(self):
        """Record the start of a 429 block (once per block) and log the probe schedule.

        Used by: get() in this file when a response is 429.
        """
        with self.lock:
            if self.blocked_at is None:
                self.blocked_at, self.probes = time.monotonic(), 0
                self.last_probe = self.blocked_at
                log.warning("Rate limited (429): silent, first probe in %d min, every %d min after; gaps double after %d blocked probes",
                            QUIET_FIRST // 60, PROBE_GAP // 60, BACKOFF_AFTER)

    def on_unblocked(self):
        """Record the end of a block: add its length to blocked_seconds and log it.

        Used by: _wait_out_block() in this file when a probe gets a non-429 response.
        """
        with self.lock:
            if self.blocked_at is not None:
                blocked = time.monotonic() - self.blocked_at
                self.blocked_seconds += blocked
                log.warning("Block lifted after %.1f min (%d probes)", blocked / 60, self.probes)
                self.blocked_at = None


limiter = RateLimiter(REQUESTS_PER_SECOND)
_thread_local = threading.local()


def _session():
    """This thread's requests.Session with HEADERS set; one per thread, reused for keep-alive.

    Used by: get() and _wait_out_block() in this file.
    """
    if not hasattr(_thread_local, "session"):
        _thread_local.session = requests.Session()
        _thread_local.session.headers.update(HEADERS)
    return _thread_local.session


def _probe_gap(probes_done):
    """Seconds to wait before the next probe, given how many probes of this block were still blocked:
    QUIET_FIRST, then PROBE_GAP for the first BACKOFF_AFTER probes, then doubling up to MAX_PROBE_GAP.

    Used by: _wait_out_block() in this file (the wait and its log message).
    """
    if probes_done == 0:
        return QUIET_FIRST
    if probes_done < BACKOFF_AFTER:
        return PROBE_GAP
    return min(PROBE_GAP * 2 ** (probes_done - BACKOFF_AFTER + 1), MAX_PROBE_GAP)


def _wait_out_block(url):
    """Called while blocked: one thread at a time re-sends its own request on the
    _probe_gap() schedule; returns its response once the block has lifted, or None if another
    thread saw it lift first. Raises RuntimeError after MAX_BLOCK.

    Used by: get() in this file.
    """
    with limiter.probe_lock:
        while limiter.blocked_at is not None:
            if time.monotonic() - limiter.blocked_at > MAX_BLOCK:
                raise RuntimeError(f"Blocked for over {MAX_BLOCK // 60} min")
            gap = _probe_gap(limiter.probes)
            time.sleep(max(0.0, limiter.last_probe + gap - time.monotonic()))
            limiter.probes += 1
            limiter.last_probe = time.monotonic()
            response = _session().get(url, timeout=30)
            if response.status_code != 429:
                limiter.on_unblocked()
                return response
            log.warning("Probe %d still blocked after %.1f min; next in %d min", limiter.probes,
                        (time.monotonic() - limiter.blocked_at) / 60,
                        _probe_gap(limiter.probes) // 60)
    return None          # another thread saw the block lift; go back to normal pacing


@retry(
    retry=retry_if_exception(is_retryable),
    stop=stop_after_attempt(4),
    wait=wait_exponential(multiplier=2, max=30),   # connection errors and 5xx; 429 is handled below
    before_sleep=before_sleep_log(log, logging.WARNING),
    reraise=True,
)
def get(url):
    """GET a url at the shared pace and return the response; raises HTTPError for 4xx/5xx.

    A 429 starts a block: all threads wait in _wait_out_block() until a probe gets through.
    Connection errors and 5xx are retried 4 times with exponential backoff.

    Used by: every fetch_* function in this file (lookup values, models, search pages, listing pages).
    """
    while True:
        response = _wait_out_block(url) if limiter.blocked_at is not None else None
        if response is None:
            limiter.wait()
            response = _session().get(url, timeout=30)
            if response.status_code == 429:
                limiter.on_blocked()
                continue
        response.raise_for_status()
        return response


# ---------- endpoints ----------

def fetch_lookup_values():
    """Filter dictionaries (makes, fuel types, colours, features, ...) as {"key": field, **option} rows,
    yielded as one list per field.

    Used by: the lookup_values resource in autoplius_claude.py (loads autoplius.lookup_values).
    """
    # Fix the raw "&" (e.g. "Lynk & Co"), otherwise parsing fails
    xml_text = re.sub(r"&(?!#?\w+;)", "&amp;", get(LOOKUP_URL).text)
    data = xmltodict.parse(xml_text)["integration"]["response"]
    for field, section in data.items():
        if not isinstance(section, dict):
            continue                       # skips '@type' and empty sections
        options = section.get("item") or section.get("feature")
        yield [{"key": field, **option} for option in options]


def fetch_models(make_id):
    """The site's model list for one make (JSON: id, title, badge = live listing count, ...).

    Used by: the vehicle_models resource in autoplius_claude.py (loads autoplius.vehicle_models).
    """
    return get(MODELS_URL.format(make_id=make_id)).json()


def fetch_listing_page(make_id, model_id, page_nr):
    """Card dicts (see autoplius_parse.parse_cards) for each regular result card on one search page.

    Used by: iter_listing_pages() in this file.
    """
    html = get(SEARCH_URL.format(make_id=make_id, model_id=model_id, page_nr=page_nr)).text
    return parse_cards(html)


def listing_pages(models):
    """(make_id, model_id, page_nr) for every search page, from (make_id, model_id, listing_count).

    Used by: autoplius_runs.run_listing_urls and autoplius_runs.search_status (which pages a search job has),
    and the listing_urls resource in autoplius_claude.py when no page list is given.
    """
    return [
        (make_id, model_id, page_nr)
        for make_id, model_id, count in models
        for page_nr in range(1, math.ceil(count / LISTINGS_PER_PAGE) + 1)
    ]


def iter_listing_pages(pages, max_workers=LISTING_WORKERS):
    """Fetch search pages concurrently; yield (page, cards) as each finishes. Failed pages are logged and skipped,
    so they stay out of listing_pages and the next run of the job fetches them again.

    Used by: the listing_urls resource in autoplius_claude.py.
    """
    log.info("Fetching %d search pages with %d workers", len(pages), max_workers)
    failed = 0
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        futures = {pool.submit(fetch_listing_page, *p): p for p in pages}
        for i, future in enumerate(as_completed(futures), start=1):
            page = futures.pop(future)      # drop the reference so finished pages can be freed
            try:
                yield page, future.result()
            except Exception as e:
                failed += 1
                log.warning("Failed make_id=%s model_id=%s page=%s: %s", *page, e)
            if i % 200 == 0:
                log.info("[%d/%d] pages done", i, len(pages))
    log.info("Done: %d pages (%d failed)", len(pages), failed)


# ---------- listing detail pages ----------

GONE_STATUSES = {404, 410}


def fetch_detail(listing_id, url):
    """(http_status, outcome, parsed) for one listing page; outcome is ok | gone | parse_empty | error.

    gone: 404/410, or a redirect to a page that is not this listing (sold or removed).
    error: anything get() still raises after its retries (5xx, network, a block over MAX_BLOCK),
    or a parse exception. parsed is parse_detail()'s dict for ok, else None.

    Used by: iter_details() in this file.
    """
    try:
        response = get(url)
    except requests.HTTPError as e:
        status = e.response.status_code if e.response is not None else None
        return status, ("gone" if status in GONE_STATUSES else "error"), None
    except Exception as e:                                      # network errors, block give-up
        log.warning("Detail %s failed: %s", listing_id, e)
        return None, "error", None
    if str(listing_id) not in response.url:
        return response.status_code, "gone", None
    try:
        parsed = parse_detail(response.text)
    except Exception as e:                                      # a layout surprise must not sink the chunk
        log.warning("Detail %s: parse failed: %r", listing_id, e)
        return response.status_code, "error", None
    return response.status_code, ("ok" if parsed else "parse_empty"), parsed


def iter_details(todo, max_workers=LISTING_WORKERS):
    """Fetch (listing_id, url) pairs concurrently; yield (listing_id, status, outcome, parsed) as each finishes.

    Used by: the listing_details resource in autoplius_claude.py.
    """
    log.info("Fetching %d listing pages with %d workers", len(todo), max_workers)
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        futures = {pool.submit(fetch_detail, lid, url): lid for lid, url in todo}
        for i, future in enumerate(as_completed(futures), start=1):
            listing_id = futures.pop(future)
            yield (listing_id, *future.result())
            if i % 100 == 0:
                log.info("[%d/%d] listing pages done", i, len(todo))
