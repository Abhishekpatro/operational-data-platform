# Operational Data Platform

Telemetry ingestion and analytics for high-frequency sensor data, built
around a pattern I kept running into: an industrial or IoT sensor fleet
pushes readings constantly, and an API somewhere has to absorb that
without falling over, while operators still need to ask "what did sensor
X do between 2 and 3pm" and a dashboard needs to show "is everything okay
right now" without lagging behind.

The tricky part is that writes and reads don't look anything alike here.
Writes are a firehose of small inserts, one reading at a time, all day.
Reads are bursty range-scans or full-table rollups. Build one schema and
API for both and you end up mediocre at each. So this project splits them
on purpose — ingestion never touches aggregation logic, and the "roll up
everything" workload gets its own batch layer instead of getting bolted
onto the API.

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

Writes only ever go one way: source → API → Postgres. Reads fan out —
a one-off range query goes straight through the API to Postgres, the
"every sensor, every hour" rollup goes through Spark instead, and Grafana
sits on top of both, pulling live request metrics from Prometheus and
table data straight from Postgres.

## Performance

I ran [`analytics/loadtest.py`](analytics/loadtest.py) against the full
`docker compose` stack (API + Postgres, both containerized) on my own
machine — 2,000 requests at 50 concurrent clients. Not a production
cluster, just a laptop, so treat these as a baseline, not a ceiling:

| Endpoint | Throughput | p50 | p95 | p99 | Max |
|---|---|---|---|---|---|
| `POST /ingest` | 681 req/s | 70 ms | 101 ms | 137 ms | 153 ms |
| `GET /metrics/{sensor_id}` | 763 req/s | 63 ms | 92 ms | 104 ms | 125 ms |

A few honest notes on what these numbers actually mean:

Response times stay well under a second even at 50-way concurrency — the
worst request across 4,000 of them was 153ms, and nothing failed. The
Grafana dashboard refreshes every second (see the `refresh: "1s"` setting
in [`docker/grafana/provisioning/dashboards/operational-data-platform.json`](docker/grafana/provisioning/dashboards/operational-data-platform.json)),
and it can actually keep up because the panels behind it are cheap —
Prometheus range queries and indexed Postgres counts, nothing that scans
the whole table.

What I won't do is round these down to "single-digit milliseconds" —
p99 sits at 104-137ms, and that's the real number for a synchronous
`psycopg` pool talking to Postgres over a Docker bridge network with no
caching in front of it. Getting that lower would mean actually profiling
where the time goes (connection acquisition vs. query planning vs.
serialization), probably switching to async I/O end to end (`asyncpg`
instead of the sync pool I'm using now), and testing on real hardware
instead of Docker Desktop's VM. That's in the future-improvements list
below, not something I'm claiming already works.

Per-request latency percentiles are also live in Prometheus via the
`http_request_duration_seconds` histogram, queryable in Grafana with
`histogram_quantile(0.99, ...)` — same approach a real on-call dashboard
would use.

Want to check these numbers yourself? `docker compose up -d`, then
`python analytics/loadtest.py` (full steps below).

## Tech stack

![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-0.110+-009688?logo=fastapi&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)
![Prometheus](https://img.shields.io/badge/Prometheus-metrics-E6522C?logo=prometheus&logoColor=white)
![Grafana](https://img.shields.io/badge/Grafana-dashboards-F46800?logo=grafana&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-3.5-E25A1C?logo=apachespark&logoColor=white)

## Run it locally

You'll need Docker and Docker Compose installed.

```bash
git clone https://github.com/Abhishekpatro/operational-data-platform.git
cd operational-data-platform

# 1. Bring up the full stack: Postgres, the API, Prometheus, Grafana
docker compose up -d --build

# 2. Confirm the API is healthy and talking to Postgres
curl http://localhost:8000/health

# 3. Push a couple of sample readings
curl -X POST http://localhost:8000/ingest \
  -H 'Content-Type: application/json' \
  -d '{"readings":[{"sensor_id":"sensor-1","value":42.0}]}'

# 4. Query it back
curl http://localhost:8000/metrics/sensor-1

# 5. Check that Prometheus is actually scraping the API
open http://localhost:9090/targets

# 6. Open Grafana — the "Operational Data Platform" dashboard loads on
#    its own, nothing to click through to set it up
open http://localhost:3000
# login: admin / admin (or just browse anonymously, it's enabled here)
```

If you want to run the batch job too (hourly per-sensor rollups via
PySpark, written to `hourly_aggregates` in Postgres):

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r analytics/requirements.txt
# PySpark wants Java 11+ — on macOS with Homebrew:
#   brew install openjdk@17
#   export JAVA_HOME=/opt/homebrew/opt/openjdk@17
export DATABASE_URL=postgresql://odp:odp@localhost:5432/odp
python analytics/spark_aggregate.py
```

And the test suite (needs Postgres reachable — `docker compose up -d postgres` is enough):

```bash
pip install -r requirements.txt
export DATABASE_URL=postgresql://odp:odp@localhost:5432/odp
pytest
```

## Key design decisions

**Ingestion and querying don't share a code path.** `/ingest` only
writes, `/metrics/{id}` and `/dashboard/summary` only read. A burst of
writes shouldn't make a dashboard poll slower, and vice versa — keeping
them apart is what makes that true.

**Postgres, not a dedicated time-series database, at this size.**
Something like TimescaleDB or InfluxDB gets you automatic partitioning,
retention policies, time-bucketed aggregates — genuinely useful once
you're at real scale. Right now this is one append-only table with a
single composite index, and plain Postgres handles that without asking
me to run a second specialized system. If the data volume ever justifies
it, TimescaleDB is a Postgres extension, so most of the schema and
queries would carry over unchanged — I'm not backing myself into a
corner by starting here.

**The index follows the query, not the other way around.** `readings` is
indexed on `(sensor_id, recorded_at)` because that's exactly what every
read filters on — sensor first, then a time window. One composite index
covers both.

**Prometheus and a homemade latency window, both.**
`prometheus-fastapi-instrumentator` gives me a `/metrics` endpoint with
real histograms almost for free, and that's what backs the Grafana p99
panel. But I also kept a small in-process rolling window for
`/dashboard/summary`, so that endpoint still reports a live p99 even if
Prometheus isn't running — I didn't want the API's own health check to
depend on a separate service being up.

**PySpark for the rollups, not a GROUP BY bolted onto the API.**
`/metrics/{id}` is a narrow, indexed query for one sensor. "Give me
hourly stats for every sensor" is a completely different shape of
work — a full-table scan and group-by that would compete with live
ingestion for the same connection pool if I ran it inline. Spark is the
standard tool once that aggregation stops being something you can just
run as a query, and it's a natural place to grow into streaming later if
the batch cadence ever isn't fast enough.

**A connection pool instead of a connection per request.** Opening a
fresh TCP handshake and authenticating to Postgres on every single
request is the kind of thing that quietly kills your latency under
concurrency. `psycopg_pool` with a small bounded pool (2-20 connections)
avoids that, and it shows directly in the load test numbers above.

**Docker Compose instead of cramming everything into one container.**
The API, database, metrics scraper, and dashboard all have different
lifecycles — Postgres needs a health check before anything else starts,
the API is stateless, Prometheus and Grafana are sidecars. Compose lets
each of those be what it actually is instead of pretending they're one
process.

## Future improvements

Things I know are missing, roughly in the order I'd tackle them:

- **Async database access end to end** — swap the current synchronous
  `psycopg_pool` for `asyncpg` so FastAPI's async handlers are actually
  non-blocking on the DB call. Probably the single biggest lever to pull
  p99 down from ~100ms toward single digits.
- **A queue (Kafka or similar) in front of `/ingest`** — right now a
  write during a Postgres outage just fails and the reading is gone.
  Putting a durable log in front means the API can accept and ack writes
  even when the database is briefly unavailable, and ingestion rate and
  database write rate can scale independently of each other.
- **TimescaleDB**, once retention and per-sensor cardinality actually get
  big enough that a single B-tree index and a manual cleanup job stop
  cutting it.
- **Idempotent ingestion** — a dedupe key per reading, so a client that
  retries a timed-out POST doesn't silently double-insert.
- **Authentication on `/ingest`** — there's none right now, which is
  fine for a local demo and not okay for anything actually exposed to
  the internet.
- **Alerting on top of the metrics that already exist** — p99 crossing a
  threshold, ingestion dropping to zero, that kind of thing. The data's
  there in Prometheus, nothing pages on it yet.
- **A proper load-testing setup in CI** (k6 or Locust) instead of the
  one-off script in `analytics/loadtest.py`, so latency regressions get
  caught before they ship.
