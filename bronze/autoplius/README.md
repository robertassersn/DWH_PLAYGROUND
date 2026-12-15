# autoplius bronze pipeline

dlt pipeline that loads reference data and listing links from [autoplius.lt](https://autoplius.lt) (used cars, `category_id=2`) into the local PostgreSQL schema `autoplius`.

## Files

| File | What it holds |
|---|---|
| `autoplius_claude.py` | dlt only: the `autoplius` source, its resources, table hints and the pipeline; running it calls `autoplius_runs.main()` |
| `functions/autoplius_runs.py` | run logic: which work a run does (`choose_step`), request budgets, chunking and resuming (`run_listing_urls`, `run_listing_details`) |
| `functions/autoplius_api.py` | everything that talks to autoplius.lt: headers, retries, the shared rate limiter, endpoint fetchers, XML/HTML parsing, the concurrent page fetcher |
| `functions/autoplius_db.py` | reads from the `autoplius` schema that earlier resources loaded; phone retention cleanup |
| `functions/autoplius_parse.py` | HTML parsing of search cards and listing pages (pure functions, tested in `tests/`) |
| `autoplius.py` | the original single-file version (`lookup_values`, `vehicle_models`); kept as is, except its runs only start when executed directly |

## Resources and tables

Run them in this order: each one reads what the one before it loaded.

| Resource | Source | Table(s) in `autoplius` | Write disposition |
|---|---|---|---|
| `lookup_values` | `importhandler?datacollector=1&category_id=2` (XML) | `lookup_values` (key, id, title), `lookup_values__fk_place_cities_id__item` | replace |
| `vehicle_models` | `api/vehicle/models?make_id=…&category_id=2` (JSON), one call per `make_id` in `lookup_values` | `vehicle_models`, `vehicle_models__children` (sub-models, e.g. BMW 1 serija → 116, 118…) | replace |
| `listing_urls` | search result pages `skelbimai/naudoti-automobiliai?make_id=…&model_id=…&order_by=2&order_direction=DESC&page_nr=…` | `listing_urls` (listing_id, url, make_id, model_id, page_nr, job_run_id, extracted_at) and `listing_pages` (one row per finished page: job_run_id, make_id, model_id, page_nr, listings, fetched_at) | merge; keys `listing_id` and (`job_run_id`, `make_id`, `model_id`, `page_nr`) |
| `listing_urls` (same pass) | the search cards already fetched | `listing_snapshots`: card fields (title, price_eur, year, first_reg, body_type, fuel, gearbox, engine_l, power_kw, mileage_km, city, badges, dealer_slug), one row per listing per job, so a price and mileage history at no extra requests | merge; key (`listing_id`, `job_run_id`) |
| `listing_details` | each listing's own page, once | `listing_details` (one typed column per parameter: first_reg, mileage_km, engine_cc, power_hp, power_kw, fuel, fuel_detail, body_type, doors, drive, gearbox, climate_control, colour, defects, inspection_valid_to, wheel_size, seats, first_reg_country, co2_g_km, euro_standard, kerb_weight_kg, gross_weight_kg, battery_kwh, electric_range_km, manufacture_date, registration_fee_eur; plus price_eur, seller_type, dealer_name, dealer_slug, seller_city, identity_verified, vin_given), child table `listing_details__other_params` (label, value: parameters not mapped yet), `features` (feature_id = the site's id, group, name) and `listing_features` (listing_id, feature_id; written by `functions/autoplius_db.write_listing_features`, not dlt; a re-fetch replaces the listing's set). `listing_details__features__old` is a frozen copy of the old dlt child table, kept for QA, `listing_phones` (listing_id, phone, seller_type, fetched_at), `listing_detail_fetches` (one row per request: http_status, outcome ok / gone / parse_empty / error) | merge on `listing_id`; phones on (`listing_id`, `phone`); fetches append |

Rough sizes (December 2026): 839 lookup values across 35 keys, 2,787 models for 210 makes, about 51k listings on 3,396 search pages.

### How `listing_urls` works

- `vehicle_models.badge` is the live listing count per model (exposed as `active_listings_now` in `car_models_vw`). Pages per model = `ceil(badge / 20)`; models with `badge = 0` are skipped.
- Only parent models are searched. A parent's search already includes its sub-models, so adding `vehicle_models__children` would duplicate listings.
- Only regular result cards (`class="announcement-item …"`) are taken. Promoted `announcement-top-item` cards repeat on every page and are ignored.
- Listings are matched on `listing_id`, never on page position. New listings shift the sort order and can push a listing onto two pages; the merge absorbs that.
- A page that still fails after retries is logged and skipped. It is not written to `listing_pages`, so the next run fetches it again.

### Resuming

`run_listing_urls()` loads pages in chunks of `CHUNK_PAGES` (200, about 2¼ minutes each), and every chunk is committed to Postgres. Each finished page is recorded in `listing_pages` under the job's `job_run_id`.

Running it again continues the latest job and skips pages already in `listing_pages`, so a stop (Ctrl+C, crash, Cloudflare block) costs at most one chunk. A new job starts only when the latest one has no pages left.

### How `listing_details` works

- The to-do list is every listing in the latest `listing_urls` job without an `ok` or `gone` row in `listing_detail_fetches`, newest listing id first. `error` and `parse_empty` listings are tried again on the next run.
- `run_listing_details()` takes at most `MAX_DETAILS_PER_RUN` (700) listings a run, in chunks of `CHUNK_DETAILS` (200), each committed on its own. If more than 20% of a chunk's pages have no parameter rows (layout change or a challenge page), the run stops instead of filling the tables with blanks.
- `gone` means a 404/410, or a redirect to a page that isn't the listing. Those are never retried.
- The first pass is about 49,600 requests: about 62 hourly runs, spread over about 3 days with the daily search pass. After that, only new listings are fetched.
- Page labels map to columns in `PARAM_COLUMNS` (`functions/autoplius_parse.py`). A label not in it lands in `listing_details__other_params`; add it to the map to get a column. No column holds json; `listing_snapshots` badges are the child table `listing_snapshots__badges`.

### Descriptions

`listing_details.description` holds the seller's free text (`.announcement-description`), line breaks kept. Phone numbers typed into it are replaced by `[phone]`, so numbers stay only in `listing_phones`. A page without a description stores `""`; `null` means the listing was loaded before descriptions were collected (2026-12-14).

Backfill: the detail to-do list also takes listings of the latest search job whose `description` is null (and that are not gone), after all new listings. Each one is fetched again once and gets its description; the merge on `listing_id` refreshes the rest of its row too.

The folder holds only the pipeline (`autoplius_claude.py`, and the original `autoplius.py`); helper modules are in `functions/`.

### Phone numbers

Seller phone numbers (dealers and private sellers) are stored only in `listing_phones`, normalised to `+370…`, never next to the other listing data. Private sellers' names are not collected. `purge_old_phones()` runs at the end of every run and deletes the number of any listing not seen in a search pass for 30 days (`PHONE_RETENTION_DAYS`). The VIN and SDK code are never stored, only `vin_given`.

## Tests

From `bronze\autoplius`: `python -m pytest tests -q`. Tests never touch the network: a fixture fails any real HTTP call. Fixtures are trimmed real pages with the phone numbers replaced by fake ones. The database tests use a throwaway `autoplius_test` schema and run only with `AUTOPLIUS_TEST_DB=1`.

## Rate limiting

autoplius.lt sits behind Cloudflare, which answers `429 Too Many Requests` and blocks the IP. What we measured on 2026-12-08:

- **The limit is a request count, not a speed or concurrency.** Blocks came after about 800 requests per IP at 2.4 req/s, at 1.5 req/s, with 4 parallel workers and with a single sequential worker alike.
- **A block lasts about 50 minutes on its own (measured 2026-12-09).** Two blocks, at 08:10 and 09:11, cleared after about 52 and 50 minutes. Nobody opened the site during them, and both cleared while we probed every 5 minutes, so probes at that rate do not extend a block. (On 2026-12-08, probing once a minute appeared to keep a block going; that was not retested.) Opening the site in a browser by hand lifted a block at once.

All requests go through one `RateLimiter` shared by every thread (settings at the top of `functions/autoplius_api.py`):

| Setting | Value | Meaning |
|---|---|---|
| `REQUESTS_PER_SECOND` | 4 | pace of request starts across all threads (was 1.5 until 2026-12-10); lowering it does not avoid the ~800 limit |
| `LISTING_WORKERS` | 4 | threads, to overlap network latency (they don't raise the pace) |
| `QUIET_FIRST` | 120 | seconds of silence after a 429 before the first probe |
| `PROBE_GAP` | 120 | then a probe every 2 minutes |
| `BACKOFF_AFTER` | 3 | after this many probes in a row that are still blocked, the gap doubles each probe (4, 8, 12 min) |
| `MAX_PROBE_GAP` | 720 | up to 12 minutes, until the block lifts |
| `MAX_BLOCK` | 14400 | after 4 hours a page is given up; the next run fetches it again |

While blocked, all workers wait and one request at a time probes; every probe is logged with how long the block has lasted. At 1.5 req/s about 800 pages take 9 minutes, so a full job (~3,400 pages) takes about 4 blocks, roughly 4 hours: per IP, plan for about 800 requests per hour.

## Running

Credentials come from dlt's global secrets file `~/.dlt/secrets.toml`:

```toml
[destination.postgres.credentials]
host = "localhost"
port = 5432
database = "postgres"
username = "..."
password = "..."
```

Install the dependencies from the repo's `requirements.txt` (dlt, requests, xmltodict, tenacity, psycopg2), then run from the repo root:

```powershell
python bronze\autoplius\autoplius_claude.py
```

dlt imports a module named after the current folder. Inside `bronze\autoplius` that is `autoplius.py`, whose pipeline runs now sit under `if __name__ == "__main__"`, so importing it sends no requests and running from either folder is safe.

Run it about once an hour. Each run spends one ~800-request budget on one thing (`choose_step`):

1. **search** while the current search job has pages left. When a new job starts, `lookup_values` and `vehicle_models` are refreshed first (about 211 requests), and the page cap shrinks by that much.
2. **details** once the search job is finished, until the next search pass is due `SEARCH_EVERY_HOURS` (24) after the last search page.
3. **idle** when the search is fresh and no listing needs details.

Every run ends by deleting expired phone numbers. To run only the listing job:

```python
import sys
sys.path.insert(0, r"bronze\autoplius")
import autoplius_claude as ap, autoplius_runs as runs

runs.run_listing_urls(ap.create_pipeline())
```

## Checking a load

```sql
select count(*), count(distinct make_id), max(extracted_at)
from autoplius.listing_urls;
```

Per-model reconciliation against the live counts (`active_listings_now`):

```sql
select v.car_brand, v.model_name, v.active_listings_now, count(l.listing_id) as loaded,
       v.active_listings_now - count(l.listing_id) as gap
from autoplius.car_models_vw v
left join autoplius.listing_urls l on l.model_id = v.car_model_id
where v.active_listings_now > 0
group by 1, 2, 3
order by abs(v.active_listings_now - count(l.listing_id)) desc;
```
