# API Ingestion Framework

A small, config-driven framework for loading REST APIs into a warehouse (DuckDB or Postgres). It's the
kind of thing Fivetran / Airbyte / dlt do, reduced to the parts that actually matter: **pagination,
retries, rate limits, incremental cursors, schema evolution, and atomic checkpoints**.

It ships with a deliberately annoying **mock CRM API** (random 500s and 429s, schema drift, mixed types)
so everything can be demonstrated and tested end to end.

```yaml
# pipelines/crm.yaml (excerpt)
streams:
  - name: contacts
    path: /v1/contacts
    primary_key: [id]
    pagination: { type: cursor, size_param: limit, page_size: 200, next_cursor_path: meta.next_cursor }
    incremental: { cursor_field: updated_at, param: updated_since, lookback: 5m, sorted: true }
    write_mode: merge
```

## Features

| | |
|---|---|
| **Pagination** | `page`, `offset`, `cursor` (body), `link_header` (RFC 8288). Includes a guard for APIs that keep returning the same cursor |
| **Resilience** | token-bucket rate limiting, exponential backoff with full jitter, honours `Retry-After` (seconds or HTTP date), retries transport errors, never retries 4xx |
| **Incremental loads** | cursor per stream stored in the warehouse, optional `lookback` to catch rows the source commits late |
| **Write modes** | `merge` (upsert on primary key, last record wins), `append`, `replace` (load into `__staging`, then swap atomically) |
| **Schema evolution** | nested JSON flattened (`address.city` → `address__city`), lists stored as JSON. New columns are added automatically and types only ever widen (`BIGINT → DOUBLE → VARCHAR`) |
| **Atomic checkpoints** | each batch's rows **and** the stream cursor commit in one transaction. A killed run resumes exactly where it stopped |
| **Observability** | `_ingest_runs` table: records, requests, retries, columns added, error per stream run |
| **Config safety** | pydantic-validated YAML with `${ENV:-default}` substitution. Rejects nonsense like `append` + `lookback` (which would duplicate rows) |

### Checkpointing, and why `sorted` matters

If the API returns records in cursor order (`sorted: true`), the cursor can advance after every batch.
If it doesn't, advancing mid-stream could skip older records that haven't been seen yet, so the cursor only
moves once the whole stream has finished. The crash test kills the process on the third request. It then
checks that exactly the two committed batches are in the warehouse, that the cursor matches the last committed
record, and that the rerun finishes with **zero duplicates**.

## Run it

```bash
make demo
```

This starts the mock API and a Postgres warehouse, runs every stream, simulates an hour of source changes
(`/_admin/tick`), runs again incrementally, and prints the run log. Typical output (chaos on):

```
crm.contacts: 1200 records (merge),   +cols=[id, first_name, ..., address__city, tags, ...]
crm.deals:    430 records (replace)
crm.events:   900 records (append)
requests=19 retries=4 throttled=3

-- after one simulated hour --
crm.contacts: 107 records (merge), +cols=['lifecycle_stage']     <- only changed rows + 5 min lookback
crm.deals:    430 records (replace)
crm.events:   150 records (append)                              <- exactly the new ones
requests=10 retries=3 throttled=1
```

Locally, without Docker:

```bash
pip install -r requirements.txt
uvicorn mock_api.app:app --port 8000 &
CRM_TOKEN=dev-token python -m ingest run pipelines/crm.yaml     # -> data/warehouse.duckdb
python -m ingest status pipelines/crm.yaml
```

Adding a new source is just another YAML file. No code changes are needed unless the API does something exotic.

## Tests

```
tests/test_http.py         retries, Retry-After, give-up, no retry on 4xx, transport errors, token bucket timing
tests/test_paginators.py   page / offset / cursor (+ infinite-loop guard) / link header
tests/test_schema.py       flattening, naming, widening rules, never narrowing, coercion
tests/test_end_to_end.py   full pipeline vs the mock API with 16% chaos:
                           initial load -> tick -> incremental (merge counts, new column, appended rows,
                           no duplicates, warehouse row == source row) -> idempotent rerun;
                           crash mid-stream and resume; full refresh; config validation
```

## Layout

```
ingest/
  config.py        pydantic models + env substitution
  http.py          ApiClient (rate limit, retries, backoff)
  paginators.py    pagination strategies
  schema.py        flatten / infer / widen
  destinations.py  DuckDB + Postgres writers, state, run log
  runner.py        stream execution + checkpointing
  __main__.py      CLI: run / status
mock_api/app.py    fake CRM with chaos
pipelines/crm.yaml
```
