import dlt
import pytest

import autoplius_claude as ac
import autoplius_runs as runs

PARSED = {"colour": "Balta", "mileage_km": 1000, "features": [{"group": "Saugumas", "name": "ABS"}],
          "other_params": [{"label": "Naujas", "value": "X"}], "price_eur": 100, "seller_type": "private",
          "dealer_name": None, "dealer_slug": None, "seller_city": "Vilnius", "identity_verified": True,
          "vin_given": False, "phone": "+37060000001"}


def normalized(source, tmp_path):
    pipeline = dlt.pipeline(pipeline_name="t", pipelines_dir=str(tmp_path), destination="dummy")
    pipeline.extract(source)
    return pipeline.normalize().row_counts, pipeline.default_schema


def row_counts(source, tmp_path):
    return normalized(source, tmp_path)[0]


def fake_iter(results):
    return lambda todo, **kw: iter([(lid, *results[lid]) for lid, _ in todo])


def test_resource_rows_per_outcome(monkeypatch, tmp_path):
    results = {1: (200, "ok", PARSED), 2: (404, "gone", None), 3: (200, "parse_empty", None),
               4: (200, "ok", {**PARSED, "phone": None})}
    monkeypatch.setattr(ac.api, "iter_details", fake_iter(results))
    todo = [(i, f"u{i}") for i in results]
    counts = row_counts(ac.autoplius_source("j", details_todo=todo).with_resources("listing_details"), tmp_path)
    assert counts["listing_detail_fetches"] == 4
    assert counts["listing_details"] == 2
    assert counts["listing_phones"] == 1


def test_details_land_in_columns_and_child_tables(monkeypatch, tmp_path):
    monkeypatch.setattr(ac.api, "iter_details", fake_iter({1: (200, "ok", PARSED)}))
    features = {}
    source = ac.autoplius_source("j", details_todo=[(1, "u1")], details_features=features)
    counts, schema = normalized(source.with_resources("listing_details"), tmp_path)
    assert "listing_details__features" not in counts                # features go to listing_features, not dlt
    assert features == {1: [{"group": "Saugumas", "name": "ABS"}]}
    assert counts["listing_details__other_params"] == 1
    columns = schema.get_table_columns("listing_details")
    assert columns["mileage_km"]["data_type"] == "bigint" and columns["colour"]["data_type"] == "text"
    json_columns = [(t, c) for t in schema.data_table_names() for c, col in schema.get_table_columns(t).items()
                    if col.get("data_type") == "json"]
    assert json_columns == []


@pytest.fixture(autouse=True)
def written_features(monkeypatch):
    written = []
    monkeypatch.setattr(runs.db, "write_listing_features", lambda f, schema="autoplius": written.append(dict(f)))
    return written


class FakePipeline:
    def __init__(self):
        self.runs = []

    def run(self, source):
        self.runs.append(list(source.resources["listing_details"]))   # evaluates the resource


def test_run_caps_requests_and_chunks(monkeypatch):
    asked = {}
    def todo(limit=None, schema="autoplius"):
        asked["limit"] = limit
        return [(i, f"u{i}") for i in range(limit)]
    monkeypatch.setattr(runs.db, "get_detail_todo", todo)
    monkeypatch.setattr(runs.db, "count_detail_todo", lambda schema="autoplius": 300)
    monkeypatch.setattr(runs.api, "iter_details", lambda t, **kw: iter([(lid, 200, "ok", PARSED) for lid, _ in t]))
    pipeline = FakePipeline()
    left = runs.run_listing_details(pipeline, max_requests=700, chunk_size=200)
    assert asked["limit"] == 700
    assert len(pipeline.runs) == 4
    assert left == 300


def test_run_writes_features_per_chunk(monkeypatch, written_features):
    monkeypatch.setattr(runs.db, "get_detail_todo", lambda limit=None, schema="autoplius": [(1, "u1"), (2, "u2"), (3, "u3")])
    monkeypatch.setattr(runs.db, "count_detail_todo", lambda schema="autoplius": 0)
    monkeypatch.setattr(runs.api, "iter_details",
                        lambda t, **kw: iter([(lid, 404, "gone", None) if lid == 2 else (lid, 200, "ok", PARSED) for lid, _ in t]))
    runs.run_listing_details(FakePipeline(), max_requests=3, chunk_size=2)
    assert [sorted(w) for w in written_features] == [[1], [3]]


def test_run_stops_when_too_many_empty_pages(monkeypatch):
    monkeypatch.setattr(runs.db, "get_detail_todo", lambda limit=None, schema="autoplius": [(i, "u") for i in range(400)])
    monkeypatch.setattr(runs.db, "count_detail_todo", lambda schema="autoplius": 400)
    monkeypatch.setattr(runs.api, "iter_details",
                        lambda t, **kw: iter([(lid, 200, "parse_empty" if lid % 4 == 0 else "ok", PARSED) for lid, _ in t]))
    pipeline = FakePipeline()
    runs.run_listing_details(pipeline, max_requests=400, chunk_size=200)
    assert len(pipeline.runs) == 1            # 50 of 200 empty (25%) > 20%: stop after the first chunk


def test_run_stops_when_too_many_errors(monkeypatch):
    monkeypatch.setattr(runs.db, "get_detail_todo", lambda limit=None, schema="autoplius": [(i, "u") for i in range(400)])
    monkeypatch.setattr(runs.db, "count_detail_todo", lambda schema="autoplius": 400)
    monkeypatch.setattr(runs.api, "iter_details",
                        lambda t, **kw: iter([(lid, 403, "error", None) if lid % 2 else (lid, 200, "ok", PARSED) for lid, _ in t]))
    pipeline = FakePipeline()
    runs.run_listing_details(pipeline, max_requests=400, chunk_size=200)
    assert len(pipeline.runs) == 1


def test_choose_step():
    assert runs.choose_step(search_pages_left=10, hours_since_search=1, details_left=500) == "search"
    assert runs.choose_step(search_pages_left=0, hours_since_search=3, details_left=500) == "details"
    assert runs.choose_step(search_pages_left=0, hours_since_search=25, details_left=500) == "search"
    assert runs.choose_step(search_pages_left=0, hours_since_search=3, details_left=0) == "idle"
    assert runs.choose_step(search_pages_left=0, hours_since_search=None, details_left=0) == "search"
