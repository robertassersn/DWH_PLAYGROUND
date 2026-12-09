import dlt

import autoplius_claude as ac
from autoplius_parse import parse_cards


def row_counts(source, tmp_path):
    pipeline = dlt.pipeline(pipeline_name="t", pipelines_dir=str(tmp_path), destination="dummy")
    pipeline.extract(source)
    info = pipeline.normalize()
    return info.row_counts


def test_listing_urls_also_writes_snapshots(monkeypatch, load, tmp_path):
    cards = parse_cards(load("search_page.html"))
    monkeypatch.setattr(ac.api, "iter_listing_pages", lambda todo: iter([((43, 1, 1), cards), ((43, 1, 2), cards[:1])]))
    counts = row_counts(ac.autoplius_source("j1", pages=[(43, 1, 1)]).with_resources("listing_urls"), tmp_path)
    assert counts["listing_urls"] == 4          # duplicate on page 2 dropped
    assert counts["listing_snapshots"] == 4
    assert counts["listing_pages"] == 2
