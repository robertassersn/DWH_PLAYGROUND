"""dlt source for autoplius.lt: only resources and the pipeline live here.

HTTP/parsing is in autoplius_api.py, reads from Postgres in autoplius_db.py.
Run order matters: lookup_values -> vehicle_models -> listing_urls
(each one reads what the previous one loaded).
"""
import logging
from datetime import datetime, timezone

import dlt

import autoplius_api as api
import autoplius_db as db

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("autoplius")


@dlt.source(name="autoplius")
def autoplius_source(job_run_id: str):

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

    @dlt.resource(name="listing_urls", write_disposition="replace", primary_key="listing_id")
    def listing_urls():
        """Every listing link for every make/model with listings."""
        extracted_at = datetime.now(timezone.utc)
        pages = api.listing_pages(db.get_models_with_listings())
        seen = set()
        for (make_id, model_id, page_nr), items in api.iter_listing_pages(pages):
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
        log.info("listing_urls: %d unique listings", len(seen))

    return lookup_values(), vehicle_models(), listing_urls()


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
    source = autoplius_source(job_run_id=new_job_run_id())
    for resource in ("lookup_values", "vehicle_models", "listing_urls"):
        print(pipeline.run(source.with_resources(resource)))
