# Autoplius listing details Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Store search-card fields for every listing on every pass (`listing_snapshots`), and fetch each listing's own page once for colour, doors, drive, defects, equipment, seller type, dealer name and phone (`listing_details`, `listing_phones`).

**Architecture:** Pure HTML parsing goes in a new `autoplius_parse.py` (tested against saved pages). `autoplius_api.py` keeps all HTTP and reuses `get()` and its rate limiter unchanged. `autoplius_claude.py` gets a `listing_details` resource and a resumable, request-capped `run_listing_details()` that mirrors `run_listing_urls()`. Reads, the phone retention cleanup and the view go in `autoplius_db.py`.

**Tech Stack:** Python 3.11, dlt 1.22 (postgres destination), requests + tenacity (existing), BeautifulSoup 4 with the stdlib `html.parser`, pytest.

**Spec:** https://claude.ai/artifact/X8Hp2z9kK8TJ4vrXRUA7aX ("Autoplius listing details: design", rev 9, contact section decided 2026-12-09).

## Global Constraints

- All code lives in `bronze/autoplius/`; tests in `bronze/autoplius/tests/`, run from `bronze/autoplius` with `python -m pytest tests -q`.
- Every request goes through `autoplius_api.get()` (shared limiter, 429 wait-out, 5-minute probes). No browser, no Selenium, no proxy/IP rotation, no header or fingerprint changes. When blocked, wait it out.
- Per-run budget: `MAX_DETAILS_PER_RUN = 700` requests; chunks of `CHUNK_DETAILS = 200`, each chunk committed via its own `pipeline.run`.
- Worker threads for detail fetches: `LISTING_WORKERS` (4), the existing constant.
- Phones: stored in clear text only in `listing_phones`, normalised to `+370XXXXXXXX` (digits only after `+`). Never store a private seller's name (the page shows only "Pardavėjas").
- Phone retention: delete `listing_phones` rows whose listing has not appeared in `listing_urls` (by `extracted_at`) for more than `PHONE_RETENTION_DAYS = 30` days, or has a `gone` fetch older than 30 days.
- Store the VIN flag only (`vin_given`), never the VIN.
- Test fixtures are trimmed copies of real pages with every phone number replaced by `+370 600 00001` (private) / `+370 600 00002` (dealer). No real phone number is committed.
- Bronze keeps raw text; typing happens in `autoplius.listing_details_vw`.

## Review Focus

1. A card with a missing parameter (no mileage, no engine, electric car with kW but no litres): the other fields must still land in the right columns, missing ones `None`. Pinned in Task 1.
2. The site's own helpdesk number (`Tel. +370 669 00066` in the footer) must never be stored as the seller's phone. Pinned in Task 2.
3. A listing that was sold between the search pass and the detail fetch (404/410, or a redirect whose final URL lacks the listing id): logged `gone`, not retried, nothing written to `listing_details`. Pinned in Task 3.
4. A 200 page with no parameter rows (layout change or challenge page) must not write an empty `listing_details` row, and a chunk with over 20% of these stops the run. Pinned in Tasks 2 and 5.
5. A listing already fetched `ok` must not be fetched again by the next run, while `error` and `parse_empty` ones are. Pinned in Task 4.

---

### Task 1: Search card parser and `listing_snapshots`

**Files:**
- Create: `bronze/autoplius/autoplius_parse.py`
- Create: `bronze/autoplius/tests/conftest.py` (adds `bronze/autoplius` to `sys.path`, fixture loader `load(name) -> str`)
- Create: `bronze/autoplius/tests/fixtures/search_page.html` (regular cards from a real Volkswagen search page: at least one private card, the CAR NATION dealer card, and one promoted `announcement-top-item` card; phones scrubbed)
- Create: `bronze/autoplius/tests/test_parse_cards.py`
- Modify: `bronze/autoplius/autoplius_api.py` (`fetch_listing_page`)
- Modify: `bronze/autoplius/autoplius_claude.py` (`listing_urls` resource)
- Modify: `requirements.txt` (add `beautifulsoup4==4.12.3`; the file is UTF-16 LE, keep that encoding)

**Interfaces:**
- Produces: `parse_cards(html: str) -> list[dict]`, one dict per regular card with keys `listing_id:int, url:str, title:str, price_eur:int|None, year:int|None, first_reg:str|None ("2015-12"), body_type, fuel, gearbox:str|None, engine_l:float|None, power_kw:int|None, mileage_km:int|None, city:str|None, badges:list[str], dealer_slug:str|None`.
- Produces: `fetch_listing_page(make_id, model_id, page_nr) -> list[dict]` (the card dicts; previously `(listing_id, url)` tuples).

Card markup (checked 2026-12-09): `a.announcement-item` (skip `announcement-top-item`); title in `.announcement-title`; first `.announcement-parameters` holds `<span>2015-12</span><span>Universalas</span>`; price in `.announcement-pricing-info strong` ("8 888 &euro;"); `.announcement-parameters-block .announcement-parameters` spans are unlabeled, typically fuel, gearbox, "2.0 l., 110 kW", "275 146 km", city, with any of them missing. Classify spans by content: `km` suffix → mileage, `kW` → engine/power, known fuel values / gearbox values from the span position before engine, last span not matching any pattern → city. Badges: classes `badge-<name>` inside the card. Dealer: `.js-announcement-owner[data-url]` → last path segment.

- [ ] **Step 1: Build the fixture.** From the saved page, keep the `<a class="announcement-item …">…</a>` blocks of 3 to 5 cards plus one `announcement-top-item`; scrub phones.
- [ ] **Step 2: Write failing tests**

```python
def test_private_card_fields(load):
    cards = {c["listing_id"]: c for c in parse_cards(load("search_page.html"))}
    c = cards[33081940]
    assert c["title"] == "Volkswagen Passat"
    assert (c["price_eur"], c["year"], c["first_reg"]) == (8888, 2015, "2015-12")
    assert (c["body_type"], c["fuel"], c["gearbox"]) == ("Universalas", "Dyzelinas", "Automatinė")
    assert (c["engine_l"], c["power_kw"], c["mileage_km"], c["city"]) == (2.0, 110, 275146, "Klaipėda")
    assert "updated" in c["badges"] and c["dealer_slug"] is None

def test_dealer_card_has_slug(load):
    cards = {c["listing_id"]: c for c in parse_cards(load("search_page.html"))}
    assert cards[33328644]["dealer_slug"] == "carnation"

def test_promoted_cards_skipped(load): ...   # top-item id not in result

def test_missing_params_stay_none():
    html = card_html(params=["Elektra", "Automatinė", "150 kW", "Vilnius"])   # helper building one card
    c = parse_cards(html)[0]
    assert (c["engine_l"], c["power_kw"], c["mileage_km"], c["city"]) == (None, 150, None, "Vilnius")
```

- [ ] **Step 3: Run** `python -m pytest tests/test_parse_cards.py -q` → FAIL (module missing).
- [ ] **Step 4: Implement `parse_cards`** with BeautifulSoup (`html.parser`).
- [ ] **Step 5: Run** → PASS.
- [ ] **Step 6: Wire it in.** `fetch_listing_page` returns `parse_cards(html)`. In `listing_urls`, keep the existing `listing_urls` rows (same columns) and also yield each card with `job_run_id` and `extracted_at` via `dlt.mark.with_hints(..., make_hints(table_name="listing_snapshots", write_disposition="merge", primary_key=["listing_id","job_run_id"], columns={"job_run_id":{"data_type":"text"}, "badges":{"data_type":"json"}}), create_table_variant=True)`. Remove `LISTING_RE` once nothing uses it.
- [ ] **Step 7: Commit** `feat(autoplius): parse search cards into listing_snapshots`

### Task 2: Detail page parser

**Files:**
- Create: `bronze/autoplius/tests/fixtures/detail_private.html` (listing 33081940), `detail_dealer.html` (33328644), both trimmed to the parameter, feature, contacts and price blocks plus the site footer with its helpdesk number; phones scrubbed.
- Create: `bronze/autoplius/tests/test_parse_detail.py`
- Modify: `bronze/autoplius/autoplius_parse.py`

**Interfaces:**
- Produces: `parse_detail(html: str) -> dict | None`. `None` when the page has no `.parameter-row` with a `.parameter-label` (that is `parse_empty`). Otherwise keys: `params: dict[str,str]` (label → value text, whitespace collapsed; skip the VIN row "Kėbulo numeris (VIN)"), `features: list[str]` (all `.feature-item` texts, in order), `price_eur:int|None` (`.announcement-price .price`), `seller_type: "dealer"|"private"`, `dealer_name:str|None`, `dealer_slug:str|None`, `seller_city:str|None` (`.seller-contact-location`), `identity_verified:bool` (`.identity-badge.verified` in the contacts block), `vin_given:bool` (`.js-show-vin` present), `phone:str|None`.
- Produces: `normalize_phone(raw: str) -> str | None` (`"+370 634 64668"` → `"+37063464668"`; anything not 8 to 15 digits → None).

Seller markup: `.owner-name` (or `.seller-contact-name`) contains `<a href="/carnation">CAR NATION</a>` for dealers and plain text "Pardavėjas" for private sellers. Phone: `href` of the first `a.js-call-button` or `a.js-contact-sheet-call` starting `tel:`; never a generic `+370` text search.

- [ ] **Step 1: Write failing tests**

```python
def test_private_detail(load):
    d = parse_detail(load("detail_private.html"))
    assert d["params"]["Pirma registracija"] == "2015-12"
    assert d["params"]["Durų skaičius"] == "4/5"
    assert d["params"]["Varantieji ratai"] == "Priekiniai"
    assert "Kėbulo numeris (VIN)" not in d["params"]
    assert "Šildomos sėdynės" in d["features"]
    assert (d["price_eur"], d["seller_type"], d["dealer_name"]) == (8888, "private", None)
    assert (d["seller_city"], d["identity_verified"], d["vin_given"]) == ("Klaipėda, Lietuva", True, False)
    assert d["phone"] == "+37060000001"

def test_dealer_detail(load):
    d = parse_detail(load("detail_dealer.html"))
    assert (d["seller_type"], d["dealer_name"], d["dealer_slug"], d["vin_given"]) == ("dealer", "CAR NATION", "carnation", True)
    assert d["phone"] == "+37060000002"

def test_helpdesk_number_never_taken():
    html = '<div class="parameter-row"><div class="parameter-label">Rida</div><div class="parameter-value">1 km</div></div><div class="contact-phone">Tel. +370 669 00066</div>'
    assert parse_detail(html)["phone"] is None

def test_no_parameter_rows_is_empty():
    assert parse_detail("<html><body>Just a moment...</body></html>") is None

def test_normalize_phone():
    assert normalize_phone("tel:+370 634 64668") == "+37063464668"
    assert normalize_phone("abc") is None
```

- [ ] **Step 2: Run** `python -m pytest tests/test_parse_detail.py -q` → FAIL.
- [ ] **Step 3: Implement** `parse_detail` and `normalize_phone`.
- [ ] **Step 4: Run** → PASS.
- [ ] **Step 5: Commit** `feat(autoplius): parse listing detail pages`

### Task 3: Detail fetcher

**Files:**
- Modify: `bronze/autoplius/autoplius_api.py`
- Create: `bronze/autoplius/tests/test_fetch_detail.py`

**Interfaces:**
- Consumes: `parse_detail`.
- Produces: `fetch_detail(listing_id: int, url: str) -> tuple[int|None, str, dict|None]` = `(http_status, outcome, parsed)` with outcome one of `ok | gone | parse_empty | error`. `gone` for HTTP 404/410 (caught from `get()`'s `HTTPError`) or a final `response.url` that does not contain `str(listing_id)`. `error` for anything else `get()` raises (after its retries, including the 4-hour block give-up); status `None` when there was no response.
- Produces: `iter_details(todo: list[tuple[int,str]], max_workers=LISTING_WORKERS) -> Iterator[tuple[int, int|None, str, dict|None]]` yielding `(listing_id, status, outcome, parsed)` as each finishes; same ThreadPoolExecutor pattern and progress logging as `iter_listing_pages` (every 100).

- [ ] **Step 1: Failing tests** monkeypatch `autoplius_api.get`:

```python
def test_404_is_gone(monkeypatch): ...      # get raises HTTPError(response.status_code=404) → (404, "gone", None)
def test_redirect_is_gone(monkeypatch): ... # response.url = search page → (200, "gone", None)
def test_empty_page(monkeypatch): ...       # 200, body without parameter rows → (200, "parse_empty", None)
def test_ok(monkeypatch, load): ...         # detail_private fixture at its own URL → (200, "ok", dict)
def test_connection_error(monkeypatch): ... # get raises ConnectionError → (None, "error", None)
```

- [ ] **Step 2: Run** → FAIL. **Step 3: Implement.** **Step 4: Run** → PASS.
- [ ] **Step 5: Commit** `feat(autoplius): fetch detail pages with gone/empty/error outcomes`

### Task 4: To-do list query

**Files:**
- Modify: `bronze/autoplius/autoplius_db.py`
- Create: `bronze/autoplius/tests/test_db_todo.py` (integration: skipped unless `AUTOPLIUS_TEST_DB=1`; uses a throwaway schema `autoplius_test`)

**Interfaces:**
- Produces: `get_detail_todo(limit: int | None = None, schema="autoplius") -> list[tuple[int, str]]`: `(listing_id, url)` from `listing_urls` rows of the latest `listing_urls` job (`job_run_id = max(job_run_id)`), excluding any `listing_id` with an `ok` or `gone` row in `listing_detail_fetches`; ordered `listing_id desc`. Returns all of `listing_urls`' latest job when `listing_detail_fetches` does not exist yet (use `_table_exists`).
- Produces: `count_detail_todo(schema="autoplius") -> int` (same filter, for the "left" log line).

- [ ] **Step 1: Failing test** seeding `listing_urls` (ids 1,2,3,4 in the latest job, 5 in an older job) and `listing_detail_fetches` (1 ok, 2 gone, 3 error): expect `[(4,…),(3,…)]`.
- [ ] **Step 2–4:** run (FAIL), implement, run (PASS).
- [ ] **Step 5: Commit** `feat(autoplius): detail to-do query`

### Task 5: `listing_details` resource and `run_listing_details()`

**Files:**
- Modify: `bronze/autoplius/autoplius_claude.py`
- Create: `bronze/autoplius/tests/test_run_details.py`

**Interfaces:**
- Consumes: `api.iter_details`, `db.get_detail_todo`, `db.count_detail_todo`.
- Produces: resource `listing_details(todo)` inside `autoplius_source` (new `details_todo=None` argument) that, per fetched listing, yields:
  - always one `listing_detail_fetches` row `{listing_id, fetched_at, http_status, outcome}` (append),
  - on `ok`: one `listing_details` row (merge on `listing_id`; columns `listing_id, params (json), features (json), price_eur, seller_type, dealer_name, dealer_slug, seller_city, identity_verified, vin_given, fetched_at`),
  - on `ok` with a phone: one `listing_phones` row `{listing_id, phone, seller_type, fetched_at}` (merge on `listing_id`+`phone`). Each listing is fetched once, so `fetched_at` is when the number was seen.
- Produces: `run_listing_details(pipeline, max_requests=MAX_DETAILS_PER_RUN, chunk_size=CHUNK_DETAILS) -> int` returning listings still left. Per chunk: `pipeline.run(source.with_resources("listing_details"))`, then count outcomes; if `parse_empty / chunk > 0.20`, log a warning naming the count and stop (return left). Log per run: requests made, ok / gone / parse_empty / error counts, minutes blocked (from `api.limiter`), left.
- Constants at the top of `autoplius_claude.py`: `CHUNK_DETAILS = 200`, `MAX_DETAILS_PER_RUN = 700`, `EMPTY_STOP_RATIO = 0.20`.

- [ ] **Step 1: Failing tests** with `iter_details` and `pipeline.run` monkeypatched (no DB, no network): the rows the resource yields for ok/gone/parse_empty inputs (tables and keys as above; no `listing_details` row for gone/parse_empty), the 700 cap (`get_detail_todo` called with `limit=700`, three chunks 200/200/200 + 100), and the stop when 50 of 200 are `parse_empty`.
- [ ] **Step 2–4:** run (FAIL), implement, run (PASS).
- [ ] **Step 5: Commit** `feat(autoplius): resumable listing_details runner`

### Task 6: Phone retention, view, main block, README

**Files:**
- Modify: `bronze/autoplius/autoplius_db.py` (add `_execute(sql, params=None) -> int` returning rowcount; `purge_old_phones(days=PHONE_RETENTION_DAYS) -> int`; `ensure_listing_details_view()`)
- Modify: `bronze/autoplius/autoplius_claude.py` (`__main__`)
- Modify: `bronze/autoplius/README.md`
- Extend: `bronze/autoplius/tests/test_db_todo.py` (same opt-in integration guard)

**Interfaces:**
- `purge_old_phones(days=30) -> int`: deletes from `listing_phones` where the listing's latest `listing_urls.extracted_at` is older than `days`, or it has a `gone` fetch older than `days`; returns rows deleted and logs the number.
- `ensure_listing_details_view()`: `create or replace view autoplius.listing_details_vw` with typed columns from `params`: `first_reg` (text "YYYY-MM"), `colour` ("Spalva"), `doors` ("Durų skaičius"), `drive` ("Varantieji ratai"), `defects` ("Defektai"), `co2_g_km` (digits of "CO2 emisija"), `inspection_valid_to` ("Tech. apžiūra iki"), plus every non-params column. Missing label → NULL. Label strings are as they appear on the page; check each one against `params` keys in the DB after the first chunk and fix the view if a label differs.
- `__main__`: after `run_listing_urls`, if it returned 0 left, call `run_listing_details`, then `purge_old_phones()` and `ensure_listing_details_view()`; print how many listings are left and that another run in about an hour continues.

- [ ] **Step 1: Failing integration test** for `purge_old_phones` (one phone for a listing last seen 31 days ago is deleted, one seen yesterday stays).
- [ ] **Step 2–4:** run with `AUTOPLIUS_TEST_DB=1` (FAIL), implement, run (PASS).
- [ ] **Step 5: README**: new tables, run order, budget, phone retention rule, and that phone rows live only in `listing_phones`.
- [ ] **Step 6: Live smoke run, small.** `run_listing_details(pipeline, max_requests=20)` against the real site; check `listing_detail_fetches` has 20 rows, mostly `ok`, and the view returns colour/doors/drive for them. Do not start the long first pass: that waits for Robert's go-ahead.
- [ ] **Step 7: Commit** `feat(autoplius): phone retention, details view, run wiring`
