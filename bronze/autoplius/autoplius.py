
from contextlib import contextmanager
from datetime import datetime, timezone
from urllib.parse import parse_qs, urlparse
import requests 
import xmltodict
import re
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

    return vehicle_models(),lookup_values()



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


if __name__ == "__main__":   # dlt imports this file as module "autoplius" from this folder; importing must not run it
    load_info = pipeline.run(source.with_resources("lookup_values"))
    load_info = pipeline.run(source.with_resources("vehicle_models"))