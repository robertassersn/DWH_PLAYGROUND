"""dlt source for autoplius.lt: only resources and the pipeline live here.

HTTP/parsing is in functions/autoplius_api.py, reads from Postgres in functions/autoplius_db.py.
Run order matters: lookup_values -> vehicle_models -> listing_urls
(each one reads what the previous one loaded).
"""
import logging
import sys
from collections import Counter
from pathlib import Path
from datetime import datetime, timezone

import dlt

sys.path.insert(0, str(Path(__file__).resolve().parent / "functions"))   # helpers live in functions/
import autoplius_api as api  # noqa: E402
import autoplius_db as db  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("autoplius")

LISTING_PAGES_HINTS = dlt.mark.make_hints(    # progress table: one row per finished search page
    table_name="listing_pages",
    write_disposition="merge",
    primary_key=["job_run_id", "make_id", "model_id", "page_nr"],
    columns={"job_run_id": {"data_type": "text"}},
)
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
    columns={"job_run_id": {"data_type": "text"}},
)


@dlt.source(name="autoplius")
def autoplius_source(job_run_id: str, pages=None, details_todo=None, details_stats=None, details_features=None):
    """pages: (make_id, model_id, page_nr) list for listing_urls; None = every page.
    details_todo: (listing_id, url) list for listing_details; details_stats: Counter of outcomes, filled as it runs.
    details_features: dict filled with {listing_id: [{group, name}, ...]} for every ok page; the caller writes
    them to features/listing_features (functions/autoplius_db.write_listing_features), not through dlt."""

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
            features = parsed.pop("features", [])
            if details_features is not None:
                details_features[listing_id] = features
            yield {"listing_id": listing_id, **parsed, "fetched_at": fetched_at}
            if phone:
                yield dlt.mark.with_hints(
                    {"listing_id": listing_id, "phone": phone, "seller_type": parsed["seller_type"],
                     "fetched_at": fetched_at},
                    PHONE_HINTS, create_table_variant=True,
                )

    return lookup_values(), vehicle_models(), listing_urls(), listing_details()


def create_pipeline():
    return dlt.pipeline(
        pipeline_name="autoplius",
        destination="postgres",
        dataset_name="autoplius",
    )


def new_job_run_id():
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


if __name__ == "__main__":      # the run logic lives in autoplius_runs.py
    import autoplius_runs
    autoplius_runs.main()
