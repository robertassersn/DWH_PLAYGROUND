import dlt

import autoplius_claude as ac
from autoplius_parse import parse_cards


def row_counts(source, tmp_path):
    pipeline = dlt.pipeline(pipeline_name="t", pipelines_dir=str(tmp_path), destination="dummy")
    pipeline.extract(source)
    info = pipeline.normalize()
    json_columns = [(t, c) for t in pipeline.default_schema.data_table_names()
                    for c, col in pipeline.default_schema.get_table_columns(t).items() if col.get("data_type") == "json"]
    assert json_columns == []
    return info.row_counts


def test_listing_urls_also_writes_snapshots(monkeypatch, load, tmp_path):
    cards = parse_cards(load("search_page.html"))
    monkeypatch.setattr(ac.api, "iter_listing_pages", lambda todo: iter([((43, 1, 1), cards), ((43, 1, 2), cards[:1])]))
    counts = row_counts(ac.autoplius_source("j1", pages=[(43, 1, 1)]).with_resources("listing_urls"), tmp_path)
    assert counts["listing_urls"] == 4          # duplicate on page 2 dropped
    assert counts["listing_snapshots"] == 4
    assert counts["listing_pages"] == 2
    assert counts["listing_snapshots__badges"] > 0
