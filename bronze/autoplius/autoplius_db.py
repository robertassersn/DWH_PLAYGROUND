"""Reads from the autoplius schema that earlier resources loaded (no dlt resources here)."""
import dlt
import psycopg2


def _query(sql, params=None):
    creds = dlt.secrets["destination.postgres.credentials"]
    with psycopg2.connect(
        host=creds["host"],
        port=creds["port"],
        dbname=creds["database"],
        user=creds["username"],
        password=creds["password"],
    ) as conn:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchall()


def get_make_ids():
    rows = _query("""
        select id
        from autoplius.lookup_values
        where key = 'make_id'
        order by id::int asc
    """)
    return [row[0] for row in rows]


def _table_exists(table):
    return _query("select to_regclass(%s) is not null", (f"autoplius.{table}",))[0][0]


def get_latest_job_run_id():
    """job_run_id of the most recent listing_urls job, or None if it never ran."""
    if not _table_exists("listing_pages"):
        return None
    return _query("select max(job_run_id) from autoplius.listing_pages")[0][0]


def get_done_pages(job_run_id):
    """{(make_id, model_id, page_nr)} already loaded for this job."""
    if not job_run_id or not _table_exists("listing_pages"):
        return set()
    rows = _query("""
        select make_id, model_id, page_nr
        from autoplius.listing_pages
        where job_run_id = %s
    """, (job_run_id,))
    return {tuple(r) for r in rows}


def get_models_with_listings():
    """(make_id, model_id, listing_count) for every model that has listings; badge is the live count."""
    return _query("""
        select make_id, id, badge
        from autoplius.vehicle_models
        where badge > 0
        order by make_id, id
    """)
