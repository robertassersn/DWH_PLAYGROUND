"""Reads from the autoplius schema that earlier resources loaded (no dlt resources here)."""
import dlt
import logging

import psycopg2
from psycopg2.extras import execute_values

log = logging.getLogger("autoplius")


def _query(sql, params=None):
    """Run a read query on the dlt Postgres destination and return all rows as tuples.

    Used by: every reader in this file; tests/test_db_todo.py.
    """
    with _connect() as conn:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchall()


def get_make_ids():
    """Every make id from autoplius.lookup_values, ascending (as strings, as stored).

    Used by: the vehicle_models resource in autoplius_claude.py (one models request per make), and
    autoplius_runs.main / the search task in airflow/dags/autoplius_dag.py (to subtract those requests
    from the run's budget).
    """
    rows = _query("""
        select id
        from autoplius.lookup_values
        where key = 'make_id'
        order by id::int asc
    """)
    return [row[0] for row in rows]


def _connect():
    """A new psycopg2 connection using dlt's destination.postgres.credentials (secrets.toml).
    As a context manager it commits on success and rolls back on error; it does not close.

    Used by: _query, _execute and write_listing_features in this file.
    """
    creds = dlt.secrets["destination.postgres.credentials"]
    return psycopg2.connect(
        host=creds["host"],
        port=creds["port"],
        dbname=creds["database"],
        user=creds["username"],
        password=creds["password"],
    )


def _execute(sql, params=None):
    """Run a write statement and commit; returns the affected row count.

    Used by: purge_old_phones and drop_listing_details_view in this file; tests/test_db_todo.py (fixtures).
    """
    with _connect() as conn:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            return cur.rowcount


def _table_exists(table, schema="autoplius"):
    """True if schema.table exists, so readers work before the first load created it.

    Used by: most readers in this file; tests/test_db_todo.py.
    """
    return _query("select to_regclass(%s) is not null", (f"{schema}.{table}",))[0][0]


def get_latest_job_run_id(max_age_hours=None):
    """job_run_id of the most recent listing_urls job, or None if it never ran.

    With max_age_hours, a job whose last page was fetched longer ago than
    that counts as finished (None is returned), so a fresh job starts.

    Used by: autoplius_runs.run_listing_urls (resume or start a job) and autoplius_runs.search_status.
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
    """Hours since the newest listing_pages row was fetched, or None before the first search job.

    Used by: autoplius_runs.search_status, which feeds choose_step's "daily search due" check.
    """
    if not _table_exists("listing_pages"):
        return None
    return _query("select extract(epoch from now() - max(fetched_at)) / 3600 from autoplius.listing_pages")[0][0]


def get_done_pages(job_run_id):
    """{(make_id, model_id, page_nr)} already loaded for this job.

    Used by: autoplius_runs.run_listing_urls and autoplius_runs.search_status (pages left in the job).
    """
    if not job_run_id or not _table_exists("listing_pages"):
        return set()
    rows = _query("""
        select make_id, model_id, page_nr
        from autoplius.listing_pages
        where job_run_id = %s
    """, (job_run_id,))
    return {tuple(r) for r in rows}


def get_models_with_listings():
    """(make_id, model_id, listing_count) for every model that has listings; badge is the live count.

    Used by: autoplius_runs.run_listing_urls, autoplius_runs.search_status, and the listing_urls resource
    in autoplius_claude.py (all via api.listing_pages, to know how many search pages each model has).
    """
    return _query("""
        select make_id, id, badge
        from autoplius.vehicle_models
        where badge > 0
        order by make_id, id
    """)


def _column_exists(table, column, schema="autoplius"):
    """True if schema.table has the column (e.g. listing_details.description before its first load).

    Used by: _detail_todo_parts() in this file.
    """
    return _query("""select exists (select 1 from information_schema.columns
                                     where table_schema = %s and table_name = %s and column_name = %s)""",
                  (schema, table, column))[0][0]


def _detail_todo_parts(schema):
    """(where, new_first) SQL for listings of the latest listing_urls job that need a detail fetch.

    New: no ok or gone fetch yet. Backfill: loaded before descriptions were collected
    (listing_details.description is null, or the column doesn't exist yet) and not gone since.
    new_first sorts new listings before the backfill.

    Used by: get_detail_todo and _detail_todo_sql in this file, so the list and the count always agree.
    """
    latest = f"u.job_run_id = (select max(job_run_id) from {schema}.listing_urls)"
    if not _table_exists("listing_detail_fetches", schema):
        return latest, "0 + 0"
    fetched = lambda outcomes: f"""exists (select 1 from {schema}.listing_detail_fetches f
                                       where f.listing_id = u.listing_id and f.outcome in ({outcomes}))"""
    new = "not " + fetched("'ok', 'gone'")
    backfill, gone = "false", fetched("'gone'")
    if _table_exists("listing_details", schema):
        no_desc = "d.description is null" if _column_exists("listing_details", "description", schema) else "true"
        backfill = f"""(exists (select 1 from {schema}.listing_details d where d.listing_id = u.listing_id and {no_desc})
                        and not {gone})"""
    return f"{latest} and ({new} or {backfill})", f"case when {new} then 0 else 1 end"


def _detail_todo_sql(schema, select):
    """'select <select> from listing_urls u where <detail todo condition>'.

    Used by: count_detail_todo() in this file.
    """
    where, _ = _detail_todo_parts(schema)
    return f"select {select} from {schema}.listing_urls u where {where}"


def get_detail_todo(limit=None, schema="autoplius"):
    """(listing_id, url) still needing a detail fetch: new listings first, then the description backfill, newest first.

    Used by: autoplius_runs.run_listing_details (limit = the run's request budget); tests.
    """
    if not _table_exists("listing_urls", schema):
        return []
    where, new_first = _detail_todo_parts(schema)
    sql = f"select u.listing_id, u.url from {schema}.listing_urls u where {where} order by {new_first}, u.listing_id desc"
    if limit is not None:
        sql += " limit %s"
        return [tuple(r) for r in _query(sql, (limit,))]
    return [tuple(r) for r in _query(sql)]


def count_detail_todo(schema="autoplius"):
    """How many listings get_detail_todo() would return without a limit.

    Used by: autoplius_runs.run_listing_details (log lines and its return value), autoplius_runs.main and the
    choose_step task in airflow/dags/autoplius_dag.py (details or idle); tests.
    """
    if not _table_exists("listing_urls", schema):
        return 0
    return _query(_detail_todo_sql(schema, "count(*)"))[0][0]


FEATURES_DDL = """
    create table if not exists {schema}.features (
        feature_id integer primary key,          -- the site's id (lookup_values key 'features'); 100000+ if not in it
        "group" text,                            -- section on the listing page, e.g. Salonas
        name text not null unique
    );
    create table if not exists {schema}.listing_features (
        listing_id bigint not null,
        feature_id integer not null references {schema}.features (feature_id),
        primary key (listing_id, feature_id)
    );
"""
NEW_FEATURE_ID_FROM = 100000


def write_listing_features(features_by_listing, schema="autoplius"):
    """Store each listing's equipment as (listing_id, feature_id) rows, replacing what it had.

    features_by_listing: {listing_id: [{"group", "name"}, ...]} for listings whose page loaded (an empty
    list clears the listing). Names map to the site's feature ids from lookup_values; a name not in it gets
    an id from NEW_FEATURE_ID_FROM up. Creates the tables if missing. One transaction. Returns rows written.

    Used by: autoplius_runs.run_listing_details, after each chunk's pipeline.run (the listing_details resource
    collects the features instead of yielding them to dlt); tests/test_db_todo.py.
    """
    if not features_by_listing:
        return 0
    with _connect() as conn:
        with conn.cursor() as cur:
            cur.execute(FEATURES_DDL.format(schema=schema))
            cur.execute(f"select lower(name), feature_id from {schema}.features")
            ids = dict(cur.fetchall())
            cur.execute(f"select lower(title), id::int from {schema}.lookup_values where key = 'features'")
            site_ids = dict(cur.fetchall())
            new = {}
            for features in features_by_listing.values():
                for f in features:
                    key = f["name"].lower()
                    if key not in ids and key not in new:
                        new[key] = (site_ids.get(key), f["group"], f["name"])
            for key, (site_id, group, name) in new.items():
                if site_id is None:
                    cur.execute(f"select greatest(coalesce(max(feature_id), 0) + 1, %s) from {schema}.features",
                                (NEW_FEATURE_ID_FROM,))
                    site_id = cur.fetchone()[0]
                    log.warning("Feature not in the site's lookup: %r (%s), stored as feature_id %d", name, group, site_id)
                cur.execute(f"""insert into {schema}.features (feature_id, "group", name) values (%s, %s, %s)
                                on conflict (feature_id) do update set "group" = excluded."group", name = excluded.name""",
                            (site_id, group, name))
                ids[key] = site_id
            rows = sorted({(lid, ids[f["name"].lower()]) for lid, fs in features_by_listing.items() for f in fs})
            cur.execute(f"delete from {schema}.listing_features where listing_id = any(%s)", (list(features_by_listing),))
            if rows:
                execute_values(cur, f"insert into {schema}.listing_features (listing_id, feature_id) values %s", rows)
    return len(rows)


PHONE_RETENTION_DAYS = 30


def purge_old_phones(days=PHONE_RETENTION_DAYS, schema="autoplius"):
    """Delete phone numbers of listings gone from the site for more than `days`; returns rows deleted.

    Gone = last seen in a search pass (listing_urls.extracted_at) more than `days` ago,
    or a 'gone' detail fetch more than `days` ago.

    Used by: autoplius_runs.main and the purge_old_phones task in airflow/dags/autoplius_dag.py (end of every run).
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


def drop_listing_details_view(schema="autoplius"):
    """Drop the old listing_details_vw view (it typed the params json; listing_details has typed columns now).

    Used by: nothing in the pipeline any more (the view is already gone); kept for tests/test_db_todo.py.
    """
    _execute(f"drop view if exists {schema}.listing_details_vw")
