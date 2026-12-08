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
| `listing_urls` | search result pages `skelbimai/naudoti-automobiliai?make_id=…&model_id=…&order_by=2&order_direction=DESC&page_nr=…` | `listing_urls` (listing_id, url, make_id, model_id, page_nr, job_run_id, extracted_at) | replace, primary key `listing_id` |

Rough sizes (December 2026): 839 lookup values across 35 keys, 2,787 models for 210 makes, about 51k listings on 3,396 search pages.

### How `listing_urls` works

- `vehicle_models.badge` is the live listing count per model. Pages per model = `ceil(badge / 20)`; models with `badge = 0` are skipped.
- Only parent models are searched. A parent's search already includes its sub-models, so adding `vehicle_models__children` would duplicate listings.
- Only regular result cards (`class="announcement-item …"`) are taken. Promoted `announcement-top-item` cards repeat on every page and are ignored.
- Listings are de-duplicated by `listing_id` within a run, because newly added listings shift the sort order and can push one listing onto two pages.
- A page that still fails after retries is logged and skipped; the run carries on.

## Rate limiting

autoplius.lt sits behind Cloudflare, which answers `429 Too Many Requests` and blocks the IP for about 6 minutes when pushed. Measured: 8 unthrottled parallel workers got blocked within seconds; about 2.6 sequential requests per second was fine.

All requests go through one `RateLimiter` shared by every thread (settings at the top of `autoplius_api.py`):

| Setting | Value | Meaning |
|---|---|---|
| `REQUESTS_PER_SECOND` | 2.5 | pace of request starts across all threads |
| `LISTING_WORKERS` | 4 | threads, to overlap network latency (they don't raise the pace) |
| `RATE_LIMIT_PAUSE` | 60 | seconds every thread waits after a 429 (or `Retry-After` if sent) |

At 2.5 req/s the full `listing_urls` run takes about 23 minutes and `vehicle_models` about 85 seconds.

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

Install the dependencies from the repo's `requirements.txt` (dlt, requests, xmltodict, tenacity, psycopg2), then run from this folder, because the modules import each other by name:

```powershell
cd bronze\autoplius
python autoplius_claude.py
```

This runs all three resources in order. To run one, import the module and pick resources:

```python
import autoplius_claude as ap

pipeline = ap.create_pipeline()
source = ap.autoplius_source(job_run_id=ap.new_job_run_id())
pipeline.run(source.with_resources("listing_urls"))
```

## Checking a load

```sql
select count(*), count(distinct make_id), max(extracted_at)
from autoplius.listing_urls;
```
