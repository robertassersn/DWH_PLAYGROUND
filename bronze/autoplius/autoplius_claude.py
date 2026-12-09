"""dlt source for autoplius.lt: only resources and the pipeline live here.

HTTP/parsing is in autoplius_api.py, reads from Postgres in autoplius_db.py.
Run order matters: lookup_values -> vehicle_models -> listing_urls
(each one reads what the previous one loaded).
"""
import logging
from collections import Counter
from datetime import datetime, timezone

import dlt

import autoplius_api as api
import autoplius_db as db

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("autoplius")

CHUNK_PAGES = 200   # pages per pipeline.run; at most this much work is lost if a run stops
MAX_PAGES_PER_RUN = 700   # stay under Cloudflare's ~800-request budget per window
RESUME_WITHIN_HOURS = 6   # a job idle longer than this counts as finished; the next run starts a new one
LISTING_PAGES_HINTS = dlt.mark.make_hints(    # progress table: one row per finished search page
    table_name="listing_pages",
    write_disposition="merge",
    primary_key=["job_run_id", "make_id", "model_id", "page_nr"],
    columns={"job_run_id": {"data_type": "text"}},
)
CHUNK_DETAILS = 200          # listing pages per pipeline.run
MAX_DETAILS_PER_RUN = 700    # same ~800-request budget as the search pass
EMPTY_STOP_RATIO = 0.20      # more empty or failed pages than this in a chunk: layout change or challenge wave, stop
SEARCH_EVERY_HOURS = 24      # a new search pass starts this long after the last one finished
FETCH_HINTS = dlt.mark.make_hints(            # one row per detail request: resume and audit log
    table_name="listing_detail_fetches", write_disposition="append",
)
PHONE_HINTS = dlt.mark.make_hints(            # kept apart from listing_details; purged 30 days after the listing goes
    table_name="listing_phones", write_disposition="merge", primary_key=["listing_id", "phone"],
)
SNAPSHOT_HINTS = dlt.mark.make_hints(         # card fields: one row per listing per job
    table_name="listing_snapshots",
    write_disposition="merge",
    primary_key=["listing_id", "job_run_id"],
    columns={"job_run_id": {"data_type": "text"}, "badges": {"data_type": "json"}},
)


@dlt.source(name="autoplius")
def autoplius_source(job_run_id: str, pages=None, details_todo=None, details_stats=None):
    """pages: (make_id, model_id, page_nr) list for listing_urls; None = every page.
    details_todo: (listing_id, url) list for listing_details; details_stats: Counter of outcomes, filled as it runs."""

    @dlt.resource(name="lookup_values", write_disposition="replace")
    def lookup_values():
        yield from api.fetch_lookup_values()

    @dlt.resource(name="vehicle_models", write_disposition="replace")
    def vehicle_models():
        make_ids = db.get_make_ids()
        for i, make_id in enumerate(make_ids, start=1):
            models = api.fetch_models(make_id)
            log.info("[%d/%d] make_id=%s: %d models", i, len(make_ids), make_id, len(models))
            yield models

    @dlt.resource(
        name="listing_urls", write_disposition="merge", primary_key="listing_id",
        columns={"job_run_id": {"data_type": "text"}},
    )
    def listing_urls():
        """Listing links from the source's search pages (default: all of them).

        Each finished page also goes to the listing_pages table, which is what
        run_listing_urls() uses to resume an interrupted job.
        """
        todo = pages if pages is not None else api.listing_pages(db.get_models_with_listings())
        extracted_at = datetime.now(timezone.utc)
        seen = set()
        for (make_id, model_id, page_nr), items in api.iter_listing_pages(todo):
            batch, snapshots = [], []
            for card in items:
                if card["listing_id"] in seen:      # sort order can shift a listing onto two pages
                    continue
                seen.add(card["listing_id"])
                batch.append({
                    "listing_id": card["listing_id"], "url": card["url"],
                    "make_id": make_id, "model_id": model_id, "page_nr": page_nr,
                    "job_run_id": job_run_id, "extracted_at": extracted_at,
                })
                snapshots.append({**card, "job_run_id": job_run_id, "extracted_at": extracted_at})
            if batch:
                yield batch
                yield dlt.mark.with_hints(snapshots, SNAPSHOT_HINTS, create_table_variant=True)
            yield dlt.mark.with_hints(
                {"make_id": make_id, "model_id": model_id, "page_nr": page_nr,
                 "listings": len(items), "job_run_id": job_run_id, "fetched_at": extracted_at},
                LISTING_PAGES_HINTS, create_table_variant=True,
            )

    @dlt.resource(
        name="listing_details", write_disposition="merge", primary_key="listing_id",
        columns={"params": {"data_type": "json"}, "features": {"data_type": "json"}},
    )
    def listing_details():
        """One listing page per (listing_id, url) in details_todo; every request is logged in listing_detail_fetches."""
        stats = details_stats if details_stats is not None else Counter()
        for listing_id, status, outcome, parsed in api.iter_details(details_todo or []):
            fetched_at = datetime.now(timezone.utc)
            stats[outcome] += 1
            yield dlt.mark.with_hints(
                {"listing_id": listing_id, "fetched_at": fetched_at, "http_status": status, "outcome": outcome},
                FETCH_HINTS, create_table_variant=True,
            )
            if outcome != "ok":
                continue
            parsed = dict(parsed)
            phone = parsed.pop("phone", None)
            yield {"listing_id": listing_id, **parsed, "fetched_at": fetched_at}
            if phone:
                yield dlt.mark.with_hints(
                    {"listing_id": listing_id, "phone": phone, "seller_type": parsed["seller_type"],
                     "fetched_at": fetched_at},
                    PHONE_HINTS, create_table_variant=True,
                )

    return lookup_values(), vehicle_models(), listing_urls(), listing_details()


def run_listing_urls(pipeline, chunk_size=CHUNK_PAGES, max_pages=None, new_job=False):
    """Resumable listing_urls job.

    Pages are loaded in chunks, so whatever finished is already in Postgres if
    the run stops (Ctrl+C, crash, Cloudflare). Running again continues the
    latest job and skips pages already in listing_pages; a new job starts once
    the previous one has no pages left or has been idle for RESUME_WITHIN_HOURS.

    max_pages caps one run: Cloudflare allows roughly 800 requests per IP before
    blocking, so a full job is spread over several runs about an hour apart.
    new_job=True always starts a fresh job.
    Returns the number of pages still left in the job.
    """
    pages = api.listing_pages(db.get_models_with_listings())
    job_run_id = None if new_job else db.get_latest_job_run_id(max_age_hours=RESUME_WITHIN_HOURS)
    done = db.get_done_pages(job_run_id)
    todo = [p for p in pages if p not in done]
    if not job_run_id or not todo:
        job_run_id, todo = new_job_run_id(), pages
        log.info("Starting job %s: %d pages", job_run_id, len(todo))
    else:
        log.info("Resuming job %s: %d of %d pages left", job_run_id, len(todo), len(pages))
    left_after = 0
    if max_pages is not None and len(todo) > max_pages:
        left_after = len(todo) - max_pages
        log.info("Budget: fetching %d pages this run, %d left for the next", max_pages, left_after)
        todo = todo[:max_pages]

    for start in range(0, len(todo), chunk_size):
        chunk = todo[start:start + chunk_size]
        source = autoplius_source(job_run_id=job_run_id, pages=chunk).with_resources("listing_urls")
        pipeline.run(source)
        log.info("Chunk loaded: %d/%d pages done in this run", start + len(chunk), len(todo))
    return left_after


def run_listing_details(pipeline, max_requests=MAX_DETAILS_PER_RUN, chunk_size=CHUNK_DETAILS):
    """Fetch listing pages that have no ok/gone fetch yet, newest first, at most max_requests per run.

    Each chunk is committed on its own, so a stop loses at most one chunk; running again
    resumes from listing_detail_fetches. Stops early if a chunk has too many empty pages.
    Returns the number of listings still left.
    """
    todo = db.get_detail_todo(limit=max_requests)
    log.info("Detail run: %d listings this run (%d waiting in total)", len(todo), db.count_detail_todo())
    totals, blocked_before = Counter(), api.limiter.blocked_seconds
    for start in range(0, len(todo), chunk_size):
        chunk, stats = todo[start:start + chunk_size], Counter()
        source = autoplius_source(job_run_id=new_job_run_id(), details_todo=chunk, details_stats=stats)
        pipeline.run(source.with_resources("listing_details"))
        totals.update(stats)
        log.info("Detail chunk loaded: %d/%d (%s)", start + len(chunk), len(todo), dict(stats))
        for outcome in ("parse_empty", "error"):
            if stats[outcome] > EMPTY_STOP_RATIO * len(chunk):
                log.warning("Stopping: %d of %d pages in this chunk were %s (layout change or challenge pages?)",
                            stats[outcome], len(chunk), outcome)
                break
        else:
            continue
        break
    left = db.count_detail_todo()
    log.info("Detail run done: %d requests (%s), %.0f min blocked, %d listings left",
             sum(totals.values()), dict(totals), (api.limiter.blocked_seconds - blocked_before) / 60, left)
    return left


def choose_step(search_pages_left, hours_since_search, details_left):
    """What this run spends its ~800-request budget on: "search", "details" or "idle".

    An unfinished search job comes first. Once it is done, detail pages get the runs until
    the next daily search pass is due (SEARCH_EVERY_HOURS after the last search page).
    """
    if search_pages_left > 0:
        return "search"
    if hours_since_search is None or hours_since_search >= SEARCH_EVERY_HOURS:
        return "search"
    return "details" if details_left > 0 else "idle"


def search_status():
    """(pages left in the current search job, hours since its last page was fetched or None)."""
    job_run_id = db.get_latest_job_run_id(max_age_hours=RESUME_WITHIN_HOURS)
    if not job_run_id:
        return 0, db.hours_since_last_search_page()
    pages = api.listing_pages(db.get_models_with_listings())
    done = db.get_done_pages(job_run_id)
    return sum(1 for p in pages if p not in done), db.hours_since_last_search_page()


def create_pipeline():
    return dlt.pipeline(
        pipeline_name="autoplius",
        destination="postgres",
        dataset_name="autoplius",
    )


def new_job_run_id():
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


if __name__ == "__main__":
    pipeline = create_pipeline()
    pages_left, hours_since = search_status()
    step = choose_step(pages_left, hours_since, db.count_detail_todo())
    log.info("This run: %s (search pages left %d, hours since last search page %s)", step, pages_left, hours_since)
    if step == "search":
        budget = MAX_PAGES_PER_RUN
        if pages_left == 0:                   # a new job: refresh makes/models first (one request per make)
            source = autoplius_source(job_run_id=new_job_run_id())
            for resource in ("lookup_values", "vehicle_models"):
                print(pipeline.run(source.with_resources(resource)))
            budget -= len(db.get_make_ids()) + 1
        left = run_listing_urls(pipeline, max_pages=budget)
        if left:
            print(f"{left} search pages left in this job: run again in about an hour")
    elif step == "details":
        details_left = run_listing_details(pipeline)
        print(f"{details_left} listings still need details: run again in about an hour")
    db.purge_old_phones()
    db.ensure_listing_details_view()
