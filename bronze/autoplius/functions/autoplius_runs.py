"""Run logic for the autoplius pipeline: which work a run does, request budgets, chunking and resuming.

The dlt source and pipeline live in autoplius_claude.py; HTTP in autoplius_api.py; Postgres reads in autoplius_db.py.
Run with: python bronze\autoplius\autoplius_claude.py (or this file).
"""
import logging
from collections import Counter

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))   # autoplius_claude.py, one level up
import autoplius_api as api  # noqa: E402
import autoplius_db as db
from autoplius_claude import autoplius_source, create_pipeline, new_job_run_id

log = logging.getLogger("autoplius")

CHUNK_PAGES = 200   # pages per pipeline.run; at most this much work is lost if a run stops
MAX_PAGES_PER_RUN = 700   # stay under Cloudflare's ~800-request budget per window
RESUME_WITHIN_HOURS = 6   # a job idle longer than this counts as finished; the next run starts a new one
CHUNK_DETAILS = 200          # listing pages per pipeline.run
MAX_DETAILS_PER_RUN = 700    # same ~800-request budget as the search pass
EMPTY_STOP_RATIO = 0.20      # more empty or failed pages than this in a chunk: layout change or challenge wave, stop
SEARCH_EVERY_HOURS = 24      # a new search pass starts this long after the last one finished


def run_listing_urls(pipeline, chunk_size=CHUNK_PAGES, max_pages=None, new_job=False):
    """Resumable listing_urls (search) job.

    Pages are loaded in chunks, so whatever finished is already in Postgres if
    the run stops (Ctrl+C, crash, Cloudflare). Running again continues the
    latest job and skips pages already in listing_pages; a new job starts once
    the previous one has no pages left or has been idle for RESUME_WITHIN_HOURS.

    max_pages caps one run: Cloudflare allows roughly 800 requests per IP before
    blocking, so a full job is spread over several runs. new_job=True always starts a fresh job.
    Returns the number of pages still left in the job.

    Used by: main() in this file, the search task in airflow/dags/autoplius_dag.py (700-page budget) and
    the refresh_search task in airflow/dags/autoplius_search_refresh_dag.py (no cap).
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
    """Fetch listing pages from db.get_detail_todo() (new listings first, then the description backfill),
    at most max_requests per run, in chunks of chunk_size.

    Each chunk is one pipeline.run (listing_details, listing_detail_fetches, listing_phones, other_params)
    followed by db.write_listing_features, so a stop loses at most one chunk; running again resumes from
    listing_detail_fetches. Stops early if a chunk has too many empty or failed pages.
    Returns the number of listings still left.

    Used by: main() in this file and the details task in airflow/dags/autoplius_dag.py.
    """
    todo = db.get_detail_todo(limit=max_requests)
    log.info("Detail run: %d listings this run (%d waiting in total)", len(todo), db.count_detail_todo())
    totals, blocked_before = Counter(), api.limiter.blocked_seconds
    for start in range(0, len(todo), chunk_size):
        chunk, stats, features = todo[start:start + chunk_size], Counter(), {}
        source = autoplius_source(job_run_id=new_job_run_id(), details_todo=chunk, details_stats=stats,
                                  details_features=features)
        pipeline.run(source.with_resources("listing_details"))
        db.write_listing_features(features)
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

    Used by: main() in this file and the choose_step task in airflow/dags/autoplius_dag.py; tests/test_run_details.py.
    """
    if search_pages_left > 0:
        return "search"
    if hours_since_search is None or hours_since_search >= SEARCH_EVERY_HOURS:
        return "search"
    return "details" if details_left > 0 else "idle"


def search_status():
    """(pages left in the current search job, hours since its last page was fetched or None).

    Used by: main() in this file and the choose_step and search tasks in airflow/dags/autoplius_dag.py.
    """
    job_run_id = db.get_latest_job_run_id(max_age_hours=RESUME_WITHIN_HOURS)
    if not job_run_id:
        return 0, db.hours_since_last_search_page()
    pages = api.listing_pages(db.get_models_with_listings())
    done = db.get_done_pages(job_run_id)
    return sum(1 for p in pages if p not in done), db.hours_since_last_search_page()


def main():
    """One run without Airflow: pick a step, do it (refreshing makes/models first when a new search job
    starts), then purge old phone numbers. Same logic as the autoplius_hourly DAG, which calls the pieces itself.

    Used by: `python bronze/autoplius/autoplius_claude.py` (its __main__) and running this file directly.
    """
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


if __name__ == "__main__":
    main()
