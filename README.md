# Operational Data Platform

A lightweight demo of a telemetry ingestion + query API, modeled after
industrial sensor monitoring pipelines. It's built to show the shape of
the pattern, not the full production scale: decoupled ingest/query paths,
a schema indexed for time-range aggregation, and a dashboard-style
summary endpoint you could point Grafana at.

## Why it's built this way

- **Decoupled read/write paths** — `/ingest` only writes; `/metrics/{id}`
  only reads and aggregates. In the production version this is what lets
  ingestion and processing scale independently.
- **Indexed for the query pattern that matters** — the `readings` table is
  indexed on `(sensor_id, recorded_at)`, matching the time-range queries
  the API actually serves.
- **Observability built in, not bolted on** — a middleware tracks a rolling
  window of request latencies and exposes p99 through `/dashboard/summary`,
  the same shape of signal Prometheus/Grafana would scrape in production.

## Run it

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
uvicorn app.main:app --reload
```

Interactive docs: http://127.0.0.1:8000/docs

## Endpoints

| Method | Path                    | Purpose                                  |
|--------|--------------------------|-------------------------------------------|
| GET    | `/health`                | Liveness check                            |
| POST   | `/ingest`                 | Bulk-insert time-series readings          |
| GET    | `/metrics/{sensor_id}`    | Aggregated min/max/avg over a time range  |
| GET    | `/dashboard/summary`      | Ingestion volume + request latency p99    |

## Test

```bash
pytest
```

## Notes

This demo uses SQLite so it runs with zero setup. The schema and query
patterns are written to map directly onto PostgreSQL — swap the
`sqlite3` connection in `app/main.py` for `psycopg`/`asyncpg` and the
indexing strategy carries over unchanged.
