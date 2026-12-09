"""autoplius.lt dlt pipeline as an Airflow DAG: back-to-back runs, same logic as autoplius_runs.main().

Schedule @continuous with max_active_runs=1: the next run starts as soon as one ends. A run that
hits a Cloudflare block waits it out inside the task (autoplius_api rate limiter), so no fixed interval
is needed; an idle run sleeps IDLE_SLEEP_MIN so the loop does not spin.

choose_step picks what this run's ~800-request Cloudflare budget goes to (search pages,
listing details, or nothing), then purge_old_phones runs every time.
The whole repo is mounted read-only at /opt/airflow/dwh; the pipeline code is bronze/autoplius.

Never run this while another autoplius load is running on the same IP (e.g. a manual
`python bronze\\autoplius\\autoplius_claude.py`): the two would share one request budget.
"""
import os
import sys
import tomllib
from datetime import datetime, timedelta

from airflow.sdk import dag, task

REPO_DIR = "/opt/airflow/dwh"            # the DWH_PLAYGROUND checkout, read-only
CODE_DIR = f"{REPO_DIR}/bronze/autoplius"
HOST_SECRETS = "/opt/airflow/host_dlt/secrets.toml"
IDLE_SLEEP_MIN = 30
DLT_PROJECT = "/tmp/autoplius_dlt"   # container-only dlt project dir holding the patched secrets


def _setup():
    """Make the pipeline modules importable and point dlt's Postgres at the Docker host."""
    with open(HOST_SECRETS, "rb") as f:
        secrets = tomllib.load(f)
    creds = secrets["destination"]["postgres"]["credentials"]
    if creds.get("host") in ("localhost", "127.0.0.1"):
        creds["host"] = "host.docker.internal"
    os.makedirs(f"{DLT_PROJECT}/.dlt", exist_ok=True)
    with open(f"{DLT_PROJECT}/.dlt/secrets.toml", "w") as f:
        f.write("[destination.postgres.credentials]\n")
        for key, value in creds.items():
            f.write(f"{key} = {value!r}\n" if isinstance(value, str) else f"{key} = {value}\n")
    os.chdir(DLT_PROJECT)     # dlt reads ./.dlt/secrets.toml from the working directory
    if CODE_DIR not in sys.path:
        sys.path.insert(0, CODE_DIR)


@dag(
    dag_id="autoplius_hourly",
    schedule="@continuous",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,          # never two loaders at once
    is_paused_upon_creation=True,
    tags=["dlt", "autoplius", "bronze"],
    default_args={"retries": 0},
    doc_md=__doc__,
)
def autoplius_hourly():

    @task.branch
    def choose_step():
        _setup()
        import autoplius_db as db
        import autoplius_runs as runs
        pages_left, hours_since = runs.search_status()
        details_left = db.count_detail_todo()
        step = runs.choose_step(pages_left, hours_since, details_left)
        print(f"step={step} search_pages_left={pages_left} hours_since_search={hours_since} details_left={details_left}")
        return step

    @task(execution_timeout=timedelta(hours=6))
    def search():
        _setup()
        import autoplius_claude as ap
        import autoplius_db as db
        import autoplius_runs as runs
        pipeline = ap.create_pipeline()
        pages_left, _ = runs.search_status()
        budget = runs.MAX_PAGES_PER_RUN
        if pages_left == 0:     # a new job: refresh makes/models first (one request per make)
            source = ap.autoplius_source(job_run_id=ap.new_job_run_id())
            for resource in ("lookup_values", "vehicle_models"):
                print(pipeline.run(source.with_resources(resource)))
            budget -= len(db.get_make_ids()) + 1
        left = runs.run_listing_urls(pipeline, max_pages=budget)
        print(f"{left} search pages left in this job")

    @task(execution_timeout=timedelta(hours=6))
    def details():
        _setup()
        import autoplius_claude as ap
        import autoplius_runs as runs
        left = runs.run_listing_details(ap.create_pipeline())
        print(f"{left} listings still need details")

    @task
    def idle():
        import time
        print(f"Search is fresh and no listing needs details: sleeping {IDLE_SLEEP_MIN} min.")
        time.sleep(IDLE_SLEEP_MIN * 60)

    @task(trigger_rule="none_failed_min_one_success")
    def purge_old_phones():
        _setup()
        import autoplius_db as db
        db.purge_old_phones()

    step = choose_step()
    work = [search(), details(), idle()]
    step >> work
    work >> purge_old_phones()


autoplius_hourly()
