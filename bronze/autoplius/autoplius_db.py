"""Reads from the autoplius schema that earlier resources loaded (no dlt resources here)."""
import dlt
import logging

import psycopg2

log = logging.getLogger("autoplius")


def _query(sql, params=None):
    with _connect() as conn:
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


def _connect():
    creds = dlt.secrets["destination.postgres.credentials"]
    return psycopg2.connect(
        host=creds["host"],
        port=creds["port"],
        dbname=creds["database"],
        user=creds["username"],
        password=creds["password"],
    )


def _execute(sql, params=None):
    """Run a write statement and commit; returns the affected row count."""
    with _connect() as conn:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            return cur.rowcount


def _table_exists(table, schema="autoplius"):
    return _query("select to_regclass(%s) is not null", (f"{schema}.{table}",))[0][0]


def get_latest_job_run_id(max_age_hours=None):
    """job_run_id of the most recent listing_urls job, or None if it never ran.

    With max_age_hours, a job whose last page was fetched longer ago than
    that counts as finished (None is returned), so a fresh job starts.
    """
    if not _table_exists("listing_pages"):
        return None
    job_run_id, last_fetch = _query("""
        select job_run_id, max(fetched_at)
        from autoplius.listing_pages
        group by job_run_id
        order by job_run_id desc
        limit 1
    """)[0]
    if max_age_hours is not None:
        too_old = _query("select %s < now() - make_interval(hours => %s)", (last_fetch, max_age_hours))[0][0]
        if too_old:
            return None
    return job_run_id


def hours_since_last_search_page():
    """Hours since the newest listing_pages row was fetched, or None before the first search job."""
    if not _table_exists("listing_pages"):
        return None
    return _query("select extract(epoch from now() - max(fetched_at)) / 3600 from autoplius.listing_pages")[0][0]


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


def _detail_todo_sql(schema, select):
    """Listings from the latest listing_urls job without an ok or gone detail fetch."""
    done = ""
    if _table_exists("listing_detail_fetches", schema):
        done = f"""and not exists (select 1 from {schema}.listing_detail_fetches f
                               where f.listing_id = u.listing_id and f.outcome in ('ok', 'gone'))"""
    return f"""
        select {select}
        from {schema}.listing_urls u
        where u.job_run_id = (select max(job_run_id) from {schema}.listing_urls)
        {done}
    """


def get_detail_todo(limit=None, schema="autoplius"):
    """(listing_id, url) still needing a detail fetch, newest listing first."""
    if not _table_exists("listing_urls", schema):
        return []
    sql = _detail_todo_sql(schema, "u.listing_id, u.url") + " order by u.listing_id desc"
    if limit is not None:
        sql += " limit %s"
        return [tuple(r) for r in _query(sql, (limit,))]
    return [tuple(r) for r in _query(sql)]


def count_detail_todo(schema="autoplius"):
    if not _table_exists("listing_urls", schema):
        return 0
    return _query(_detail_todo_sql(schema, "count(*)"))[0][0]


PHONE_RETENTION_DAYS = 30


def purge_old_phones(days=PHONE_RETENTION_DAYS, schema="autoplius"):
    """Delete phone numbers of listings gone from the site for more than `days`; returns rows deleted.

    Gone = last seen in a search pass (listing_urls.extracted_at) more than `days` ago,
    or a 'gone' detail fetch more than `days` ago.
    """
    if not _table_exists("listing_phones", schema):
        return 0
    gone_fetch = ""
    if _table_exists("listing_detail_fetches", schema):
        gone_fetch = f"""or exists (select 1 from {schema}.listing_detail_fetches f
                                   where f.listing_id = p.listing_id and f.outcome = 'gone'
                                     and f.fetched_at < now() - make_interval(days => %(days)s))"""
    deleted = _execute(f"""
        delete from {schema}.listing_phones p
        where not exists (select 1 from {schema}.listing_urls u
                          where u.listing_id = p.listing_id and u.extracted_at >= now() - make_interval(days => %(days)s))
        {gone_fetch}
    """, {"days": days})
    log.info("Phone retention: deleted %d numbers of listings gone for over %d days", deleted, days)
    return deleted


def ensure_listing_details_view(schema="autoplius"):
    """listing_details_vw: typed columns pulled out of params, so a parsing fix never needs a re-fetch.

    Columns are read through to_jsonb(d), so the view works before dlt has created columns
    that were always empty so far (e.g. dealer_name in an all-private first batch).
    """
    if not _table_exists("listing_details", schema):
        return
    _execute(f"""
        create or replace view {schema}.listing_details_vw as
        select
            d.listing_id,
            d.params ->> 'Pirma registracija' as first_reg,
            d.params ->> 'Spalva' as colour,
            d.params ->> 'Durų skaičius' as doors,
            d.params ->> 'Varantieji ratai' as drive,
            d.params ->> 'Defektai' as defects,
            nullif(regexp_replace(d.params ->> 'CO₂ emisija, g/km', '[^0-9]', '', 'g'), '')::int as co2_g_km,
            d.params ->> 'Tech. apžiūra iki' as inspection_valid_to,
            (j ->> 'price_eur')::int as price_eur,
            j ->> 'seller_type' as seller_type,
            j ->> 'dealer_name' as dealer_name,
            j ->> 'dealer_slug' as dealer_slug,
            j ->> 'seller_city' as seller_city,
            (j ->> 'identity_verified')::boolean as identity_verified,
            (j ->> 'vin_given')::boolean as vin_given,
            j -> 'features' as features,
            d.params,
            (j ->> 'fetched_at')::timestamptz as fetched_at
        from {schema}.listing_details d
        cross join lateral to_jsonb(d) as j
    """)
