"""On-demand refresh of the autoplius search side: car makes/lookups, models, then every search page.

Trigger it by hand (no schedule). One task, refresh_search, does it all in order:
  1. lookup_values   (makes and other lookups, 1 request)
  2. vehicle_models  (one request per make, ~210)
  3. listing_urls    (+ listing_pages, listing_snapshots): every search page, ~3,400
It runs to the end in one go: Cloudflare blocks after ~800 requests are waited out inside the task,
so a full pass takes roughly 4-5 hours.

Param new_job (default true) starts a fresh search job; set it to false to resume the latest
unfinished job (e.g. after a failed run) instead of starting over.

Request budget: the task runs in the `autoplius_site` pool (1 slot) with a high priority weight.
autoplius_hourly's search/details tasks use the same pool, so this waits for the details batch in
flight to end, then takes the slot before the next one; details resume after it finishes.
"""
from datetime import datetime, timedelta

from airflow.sdk import Param, dag, task

from autoplius_common import POOL, _setup


@dag(
    dag_id="autoplius_search_refresh",
    schedule=None,
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,      # manual-only, so unpaused is safe: nothing runs until triggered
    tags=["dlt", "autoplius", "bronze"],
    default_args={"retries": 0},
    params={"new_job": Param(True, type="boolean", description="Start a fresh search job (false = resume the latest)")},
    doc_md=__doc__,
)
def autoplius_search_refresh():

    @task(execution_timeout=timedelta(hours=12), pool=POOL, priority_weight=100)
    def refresh_search(params=None):
        _setup()
        import autoplius_claude as ap
        import autoplius_runs as runs
        pipeline = ap.create_pipeline()
        new_job = bool(params["new_job"])
        if new_job:
            source = ap.autoplius_source(job_run_id=ap.new_job_run_id())
            for resource in ("lookup_values", "vehicle_models"):
                print(f"--- {resource}")
                print(pipeline.run(source.with_resources(resource)))
        print(f"--- listing_urls (new_job={new_job})")
        left = runs.run_listing_urls(pipeline, max_pages=None, new_job=new_job)
        print(f"Search refresh done, {left} pages left")

    refresh_search()


autoplius_search_refresh()
