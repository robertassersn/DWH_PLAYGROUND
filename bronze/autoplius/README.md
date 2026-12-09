# autoplius bronze pipeline

dlt pipeline that loads reference data and listing links from [autoplius.lt](https://autoplius.lt) (used cars, `category_id=2`) into the local PostgreSQL schema `autoplius`.

## Files

| File | What it holds |
|---|---|
| `autoplius_claude.py` | dlt only: the `autoplius` source, its three resources, the pipeline and the run block |
| `autoplius_api.py` | everything that talks to autoplius.lt: headers, retries, the shared rate limiter, endpoint fetchers, XML/HTML parsing, the concurrent page fetcher |
| `autoplius_db.py` | reads from the `autoplius` schema that earlier resources loaded |
| `autoplius.py` | the original single-file version (`lookup_values`, `vehicle_models`); kept as is |

## Resources and tables

Run them in this order: each one reads what the one before it loaded.

| Resource | Source | Table(s) in `autoplius` | Write disposition |
|---|---|---|---|
| `lookup_values` | `importhandler?datacollector=1&category_id=2` (XML) | `lookup_values` (key, id, title), `lookup_values__fk_place_cities_id__item` | replace |
| `vehicle_models` | `api/vehicle/models?make_id=…&category_id=2` (JSON), one call per `make_id` in `lookup_values` | `vehicle_models`, `vehicle_models__children` (sub-models, e.g. BMW 1 serija → 116, 118…) | replace |
| `listing_urls` | search result pages `skelbimai/naudoti-automobiliai?make_id=…&model_id=…&order_by=2&order_direction=DESC&page_nr=…` | `listing_urls` (listing_id, url, make_id, model_id, page_nr, job_run_id, extracted_at) and `listing_pages` (one row per finished page: job_run_id, make_id, model_id, page_nr, listings, fetched_at) | merge; keys `listing_id` and (`job_run_id`, `make_id`, `model_id`, `page_nr`) |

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

## Rate limiting

autoplius.lt sits behind Cloudflare, which answers `429 Too Many Requests` and blocks the IP. What we measured on 2026-12-08:

- **The limit is a request count, not a speed or concurrency.** Blocks came after about 800 requests per IP at 2.4 req/s, at 1.5 req/s, with 4 parallel workers and with a single sequential worker alike.
- **A block lasts about 50 minutes on its own (measured 2026-12-09).** Two blocks, at 08:10 and 09:11, cleared after about 52 and 50 minutes. Nobody opened the site during them, and both cleared while we probed every 5 minutes, so probes at that rate do not extend a block. (On 2026-12-08, probing once a minute appeared to keep a block going; that was not retested.) Opening the site in a browser by hand lifted a block at once.

All requests go through one `RateLimiter` shared by every thread (settings at the top of `autoplius_api.py`):

| Setting | Value | Meaning |
|---|---|---|
| `REQUESTS_PER_SECOND` | 1.5 | pace of request starts across all threads; lowering it does not avoid the ~800 limit |
| `LISTING_WORKERS` | 4 | threads, to overlap network latency (they don't raise the pace) |
| `QUIET_FIRST` | 300 | seconds of silence after a 429 before the first probe |
| `MAX_PROBE_GAP` | 300 | then a probe every 5 minutes until the block lifts |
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

Don't run it from inside `bronze\autoplius`. dlt imports a module named after the current folder, which there is `autoplius.py`, and that file starts its own pipeline runs when imported.

This runs `lookup_values`, `vehicle_models`, then the resumable listing job. To run only the listing job:

```python
import sys
sys.path.insert(0, r"bronze\autoplius")
import autoplius_claude as ap

ap.run_listing_urls(ap.create_pipeline())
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
