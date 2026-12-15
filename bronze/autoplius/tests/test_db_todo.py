"""Integration tests against the local Postgres (schema autoplius_test, dropped after). Opt in: AUTOPLIUS_TEST_DB=1."""
import os

import pytest

import autoplius_db as db

pytestmark = pytest.mark.skipif(os.environ.get("AUTOPLIUS_TEST_DB") != "1", reason="set AUTOPLIUS_TEST_DB=1")
S = "autoplius_test"


@pytest.fixture
def schema():
    db._execute(f"drop schema if exists {S} cascade; create schema {S};")
    db._execute(f"""
        create table {S}.listing_urls (listing_id bigint primary key, url text, job_run_id text, extracted_at timestamptz);
        create table {S}.listing_detail_fetches (listing_id bigint, fetched_at timestamptz, http_status bigint, outcome text);
        insert into {S}.listing_urls values
          (1,'u1','J2',now()), (2,'u2','J2',now()), (3,'u3','J2',now()), (4,'u4','J2',now()), (5,'u5','J1',now() - interval '1 day');
        insert into {S}.listing_detail_fetches values
          (1,now(),200,'ok'), (2,now(),404,'gone'), (3,now(),503,'error'), (4,now(),200,'parse_empty');
    """)
    yield S
    db._execute(f"drop schema if exists {S} cascade")


def test_todo_skips_ok_and_gone_and_older_jobs(schema):
    assert db.get_detail_todo(schema=schema) == [(4, "u4"), (3, "u3")]
    assert db.count_detail_todo(schema=schema) == 2


def test_todo_limit(schema):
    assert db.get_detail_todo(limit=1, schema=schema) == [(4, "u4")]


def test_todo_before_first_fetch(schema):
    db._execute(f"drop table {schema}.listing_detail_fetches")
    assert [lid for lid, _ in db.get_detail_todo(schema=schema)] == [4, 3, 2, 1]


@pytest.fixture
def phones(schema):
    db._execute(f"""
        create table {schema}.listing_phones (listing_id bigint, phone text, seller_type text, fetched_at timestamptz);
        insert into {schema}.listing_urls values (10,'u10','J1',now() - interval '31 days'), (11,'u11','J1',now() - interval '1 day');
        insert into {schema}.listing_detail_fetches values (12,now() - interval '40 days',404,'gone'), (13,now() - interval '2 days',404,'gone');
        insert into {schema}.listing_urls values (12,'u12','J2',now()), (13,'u13','J2',now());
        insert into {schema}.listing_phones values
          (10,'+37060000010','private',now()), (11,'+37060000011','private',now()),
          (12,'+37060000012','private',now()), (13,'+37060000013','private',now());
    """)
    return schema


def test_purge_old_phones(phones):
    assert db.purge_old_phones(days=30, schema=phones) == 2
    left = db._query(f"select listing_id from {phones}.listing_phones order by 1")
    assert [r[0] for r in left] == [11, 13]


def test_drop_old_view(schema):
    db._execute(f"create table {schema}.listing_details (listing_id bigint); "
                f"create view {schema}.listing_details_vw as select * from {schema}.listing_details;")
    db.drop_listing_details_view(schema=schema)
    assert not db._table_exists("listing_details_vw", schema)


def test_backfill_after_new_listings(schema):
    # 1 ok without description (backfill), 6 ok with description (done), 7 ok then gone (skip)
    db._execute(f"""
        create table {schema}.listing_details (listing_id bigint, description text);
        insert into {schema}.listing_urls values (6,'u6','J2',now()), (7,'u7','J2',now());
        insert into {schema}.listing_detail_fetches values (6,now(),200,'ok'), (7,now(),200,'ok'), (7,now(),404,'gone');
        insert into {schema}.listing_details values (1,null), (6,'Puiki'), (7,null);
    """)
    assert db.get_detail_todo(schema=schema) == [(4, "u4"), (3, "u3"), (1, "u1")]
    assert db.count_detail_todo(schema=schema) == 3


def test_backfill_before_description_column_exists(schema):
    db._execute(f"create table {schema}.listing_details (listing_id bigint); insert into {schema}.listing_details values (1);")
    assert [lid for lid, _ in db.get_detail_todo(schema=schema)] == [4, 3, 1]


def test_write_listing_features(schema):
    db._execute(f"""
        create table {schema}.lookup_values (key text, id text, title text);
        insert into {schema}.lookup_values values ('features','7','Daugiafunkcinis vairas'), ('features','22','Odinis salonas');
    """)
    salonas = lambda name: {"group": "Salonas", "name": name}
    assert db.write_listing_features({1: [salonas("Daugiafunkcinis vairas"), salonas("Odinis salonas")],
                                      2: [salonas("Odinis salonas"), salonas("Naujas daiktas")]}, schema=schema) == 4
    rows = db._query(f"select listing_id, feature_id from {schema}.listing_features order by 1, 2")
    assert rows == [(1, 7), (1, 22), (2, 22), (2, 100000)]
    assert db._query(f'select feature_id, "group", name from {schema}.features where feature_id = 100000') == [
        (100000, "Salonas", "Naujas daiktas")]
    # a re-fetch replaces the listing's set; an empty list clears it
    db.write_listing_features({1: [salonas("Odinis salonas")], 2: []}, schema=schema)
    assert db._query(f"select listing_id, feature_id from {schema}.listing_features order by 1, 2") == [(1, 22)]
