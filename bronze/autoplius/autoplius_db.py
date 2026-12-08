"""Reads from the autoplius schema that earlier resources loaded (no dlt resources here)."""
import dlt
import psycopg2


def _query(sql):
    creds = dlt.secrets["destination.postgres.credentials"]
    with psycopg2.connect(
        host=creds["host"],
        port=creds["port"],
        dbname=creds["database"],
        user=creds["username"],
        password=creds["password"],
    ) as conn:
        with conn.cursor() as cur:
            cur.execute(sql)
            return cur.fetchall()


def get_make_ids():
    rows = _query("""
        select id
        from autoplius.lookup_values
        where key = 'make_id'
        order by id::int asc
    """)
    return [row[0] for row in rows]


def get_models_with_listings():
    """(make_id, model_id, listing_count) for every model that has listings; badge is the live count."""
    return _query("""
        select make_id, id, badge
        from autoplius.vehicle_models
        where badge > 0
        order by make_id, id
    """)
