# Operational Data Platform

A high-frequency telemetry ingestion and analytics platform, modeled on the
pattern used to monitor industrial and IoT sensor fleets: thousands of
devices pushing readings continuously, an API that has to absorb that write
volume without falling over, range-aggregated queries for operators to ask
"what did sensor X do between these two times," and a live dashboard that
answers "is the system healthy right now." The problem this solves is the
one every telemetry system eventually hits: write and read traffic have
completely different shapes (a firehose of small inserts vs. bursty
range-scans), so a schema and API tuned for one is bad at the other — this
platform separates them on purpose, and adds a batch layer for the
"aggregate everything" workload that fits neither.

## Architecture

```
                     ┌─────────────────────┐
                     │   Data Source(s)     │
                     │ sensors / simulators  │
                     └──────────┬───────────┘
                                │  HTTP POST /ingest (batched JSON)
                                ▼
                     ┌───────────────────────┐
                     │   FastAPI Ingestion    │
                     │  - validates payload   │
                     │  - write-only path     │
                     │  - /metrics (Prometheus)│
                     └──────────┬─────────────┘
                                │  INSERT (pooled conns)
                                ▼
                     ┌───────────────────────┐
                     │      PostgreSQL        │
                     │  readings(sensor_id,   │
                     │   value, recorded_at)  │
                     │  idx (sensor_id, time) │
                     └───┬───────────────┬────┘
                         │               │
        SELECT (range)   │               │  batch read (whole table)
                         ▼               ▼
           ┌─────────────────────┐   ┌───────────────────────┐
           │  Analytics API       │   │   PySpark Batch Job    │
           │  GET /metrics/{id}   │   │  hourly rollups per    │
           │  GET /dashboard/...  │   │  sensor → written back │
           └──────────┬───────────┘   │  to hourly_aggregates  │
                      │               └───────────┬────────────┘
        scrape        │                           │
                      ▼                           │
           ┌─────────────────────┐                │
           │     Prometheus       │                │
           │ (request latency,    │                │
           │  throughput metrics) │                │
           └──────────┬───────────┘                │
                      │                            │
                      ▼                            ▼
                 ┌─────────────────────────────────────┐
                 │              Grafana                  │
                 │  - Prometheus: req rate, p99 latency  │
                 │  - Postgres: ingestion volume,         │
                 │    hourly_aggregates rollups           │
                 │  - 1s dashboard refresh                │
                 └─────────────────────────────────────┘
```

Data flows one direction on the write path (source → API → Postgres) and
fans out on the read side: ad-hoc range queries go straight to Postgres
through the API, whole-table rollups go through Spark, and both the API's
own request metrics and the resulting table data are what Grafana renders.

## Performance

Measured locally with [`analytics/loadtest.py`](analytics/loadtest.py) — 2,000
requests at 50 concurrent clients, against the full `docker compose` stack
(API + Postgres, both in containers) on a single developer machine, not
a production cluster:

| Endpoint | Throughput | p50 | p95 | p99 | Max |
|---|---|---|---|---|---|
| `POST /ingest` | 681 req/s | 70 ms | 101 ms | 137 ms | 153 ms |
| `GET /metrics/{sensor_id}` | 763 req/s | 63 ms | 92 ms | 104 ms | 125 ms |

What that means concretely:
- **Sub-second response times under concurrent load** — worst-case latency
  across 4,000 requests at 50-way concurrency was 153 ms, well under a
  second, with no request failures.
- **Grafana dashboard refresh is set to 1 second** (`refresh: "1s"` in
  [`docker/grafana/provisioning/dashboards/operational-data-platform.json`](docker/grafana/provisioning/dashboards/operational-data-platform.json)),
  and the panels backing it (Prometheus request-rate/latency, Postgres
  ingestion counts) are cheap enough to recompute at that interval.
- **p99 here is 104–137 ms, not single-digit milliseconds.** That's the
  honest number for a Python/FastAPI process talking to a containerized
  Postgres over a Docker bridge network with a small connection pool
  (`min_size=2, max_size=20`) and no read caching. Getting to single-digit
  p99 at this concurrency would mean profiling where that time actually
  goes (connection acquisition vs. query planning vs. serialization),
  likely moving to async I/O end-to-end (`asyncpg` instead of the sync
  `psycopg` pool used here), and testing on real hardware instead of a
  laptop's Docker Desktop VM. That's a "future improvements" item below,
  not a claim I'm making about the current numbers.
- Raw per-request latency percentiles are also exposed live via
  Prometheus's `http_request_duration_seconds` histogram, queryable in
  Grafana with `histogram_quantile(0.99, ...)` — the same mechanism a
  production on-call dashboard would use.

Reproduce it yourself: `docker compose up -d`, then
`python analytics/loadtest.py` (see [Run it locally](#run-it-locally)).

## Tech stack

![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-0.110+-009688?logo=fastapi&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)
![Prometheus](https://img.shields.io/badge/Prometheus-metrics-E6522C?logo=prometheus&logoColor=white)
![Grafana](https://img.shields.io/badge/Grafana-dashboards-F46800?logo=grafana&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-3.5-E25A1C?logo=apachespark&logoColor=white)

## Run it locally

Requires Docker and Docker Compose.

```bash
git clone https://github.com/Abhishekpatro/operational-data-platform.git
cd operational-data-platform

# 1. Bring up the full stack: Postgres, the API, Prometheus, Grafana
docker compose up -d --build

# 2. Confirm the API is healthy and Postgres is wired up
curl http://localhost:8000/health

# 3. Push some sample readings
curl -X POST http://localhost:8000/ingest \
  -H 'Content-Type: application/json' \
  -d '{"readings":[{"sensor_id":"sensor-1","value":42.0}]}'

# 4. Query it back
curl http://localhost:8000/metrics/sensor-1

# 5. Check Prometheus is scraping the API
open http://localhost:9090/targets

# 6. Open Grafana — the "Operational Data Platform" dashboard is
#    provisioned automatically (no manual setup needed)
open http://localhost:3000
# login: admin / admin (or browse anonymously — enabled for this demo)
```

To run the batch analytics job (hourly per-sensor rollups via PySpark,
written to `hourly_aggregates` in Postgres):

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r analytics/requirements.txt
# PySpark needs Java 11+; on macOS with Homebrew:
#   brew install openjdk@17
#   export JAVA_HOME=/opt/homebrew/opt/openjdk@17
export DATABASE_URL=postgresql://odp:odp@localhost:5432/odp
python analytics/spark_aggregate.py
```

Run the test suite (needs Postgres reachable, e.g. via `docker compose up -d postgres`):

```bash
pip install -r requirements.txt
export DATABASE_URL=postgresql://odp:odp@localhost:5432/odp
pytest
```

## Key design decisions

- **Decoupled read/write paths.** `/ingest` only writes; `/metrics/{id}` and
  `/dashboard/summary` only read and aggregate. This is what lets ingestion
  and query load scale independently — a burst of writes doesn't have to
  compete with a dashboard poll for the same code path or lock.

- **PostgreSQL, not a bespoke time-series store, at this scale.** A
  time-series database (TimescaleDB, InfluxDB) buys you automatic
  partitioning, retention policies, and time-bucketed aggregation
  functions — real advantages at high cardinality and long retention. At
  this stage the workload is a single append-only table with one
  composite index; plain Postgres gives that for free, with the
  operational simplicity of one well-understood engine (standard backups,
  tooling, hosting) instead of a specialized one. `(sensor_id,
  recorded_at)` is a real path to TimescaleDB later — it's a Postgres
  extension, so the schema and queries mostly carry over.

- **The index matches the actual query shape.** `readings` is indexed on
  `(sensor_id, recorded_at)` because every read query filters by sensor
  and then by a time range — that's the composite index Postgres can use
  for both the filter and the range scan in one pass, instead of scanning
  and filtering separately.

- **Prometheus + a hand-rolled latency window, not just one or the
  other.** `prometheus-fastapi-instrumentator` gives production-shape
  metrics (`/metrics`, histogram buckets, `histogram_quantile` in Grafana)
  for free. The in-process rolling window backing `/dashboard/summary`
  means that endpoint still reports a live p99 even if Prometheus isn't
  running — useful for the "just run the API" path, and it's what an
  actual synchronous request handler can compute cheaply without a
  metrics backend as a hard dependency.

- **A separate batch layer (PySpark) instead of computing rollups in the
  API.** `/metrics/{id}` answers "give me stats for one sensor, one
  range" — an indexed, selective query. "Compute hourly stats for every
  sensor" is a full-table scan-and-groupby; running that inline on the
  OLTP path would compete with ingestion for the same connection pool and
  get slower as the table grows. Spark is the standard tool for
  that shape of batch aggregation and is what this would look like if the
  per-sensor cardinality or retention grew large enough that "just run a
  GROUP BY in Postgres" stopped being fast enough.

- **Connection pooling (`psycopg_pool`), not one connection per request.**
  Under concurrent load, opening a fresh TCP+auth handshake to Postgres
  per request dominates latency. A bounded pool (`min_size=2,
  max_size=20`) amortizes that cost — visible directly in the load test
  numbers above.

- **Docker Compose over a single container.** The four moving pieces
  (API, database, metrics scraper, dashboard) each have a different
  lifecycle and failure mode; Compose lets each run as what it actually
  is (a stateful DB with a health check gating startup order, a stateless
  API, two observability sidecars) instead of hiding that behind one
  process.

## Future improvements

- **Async database access end-to-end** (`asyncpg` instead of the current
  synchronous `psycopg_pool`) to get FastAPI's async request handling
  actually non-blocking on the DB call, which is the most likely lever to
  bring p99 down from ~100ms toward single digits.
- **Kafka (or another log) in front of `/ingest`** so the API can accept
  writes even if Postgres is briefly unavailable, and so ingestion rate
  and database write rate can be scaled independently — see
  `INTERVIEW_PREP.md` for the fuller design.
- **TimescaleDB** (as a Postgres extension) once retention and
  cardinality justify automatic partitioning and time-bucketed
  aggregates over the current single-table-plus-index approach.
- **Idempotent ingestion** (a dedupe key per reading) to make retried
  writes from flaky clients safe.
- **Authentication** on `/ingest` (API keys or mTLS per device) — there
  is currently none, which is fine for a local demo and not fine for
  anything internet-facing.
- **Alerting rules in Prometheus/Grafana** (e.g. p99 latency above a
  threshold, ingestion rate dropping to zero) — metrics are collected
  today but nothing pages on them yet.
- **A real load-testing tool** (k6 or Locust) in CI to catch latency
  regressions, replacing the one-off script in `analytics/loadtest.py`.
