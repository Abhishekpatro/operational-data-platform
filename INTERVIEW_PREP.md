# Interview Prep — Operational Data Platform

Answers below are grounded in what's actually in this repo: a FastAPI
ingestion/query API, PostgreSQL with a composite index, Prometheus +
Grafana for observability, and a PySpark batch job for hourly rollups —
all wired together in `docker-compose.yml` and runnable end-to-end. Where
a question is about scale beyond what's built (10x load, 1M rec/s, HA),
the answer says so explicitly and describes the design rather than
claiming it's already running — that's the honest and more defensible
position in an interview.

## 1. System Design Questions

**Why did you choose FastAPI over Flask or Django?**
I picked FastAPI mainly for three things this project actually uses: native async support, automatic request validation via Pydantic, and generated OpenAPI docs at `/docs` with zero extra code. The `ReadingBatch`/`Reading` models in `app/main.py` give me free input validation — a malformed payload gets a 422 before it ever touches my ingestion logic, which I'd have to hand-write in Flask. Django would have been the wrong tool here since I don't need an ORM, admin panel, or templating — this is a thin API surface over one table, and Django's batteries would mostly sit unused. FastAPI's middleware hook is also what let me add the latency-tracking middleware in a few lines without fighting the framework.

**How does your ingestion layer handle backpressure?**
Honestly, right now it doesn't — `/ingest` is a synchronous insert straight into Postgres via a bounded connection pool (`min_size=2, max_size=20`), so once the pool is exhausted, new requests queue on acquiring a connection and eventually the client sees increased latency, not a graceful signal. My load test shows p99 climbing to ~137ms at 50 concurrent clients, which is the pool and Postgres pushing back under load already. The real fix is what I list as a future improvement: put a durable queue (Kafka, or even just SQS) in front of `/ingest` so the API can accept and acknowledge writes at the rate clients send them, decoupled from how fast Postgres can absorb inserts, with consumers pulling at a rate the database can sustain.

**How would you scale this to 10x the current load?**
I'd start by profiling rather than guessing — my load test already tells me where time goes today: connection acquisition and query execution against a single Postgres instance. The concrete moves, in order: switch to `asyncpg` so FastAPI's async handlers stop blocking a thread per request; add a queue (Kafka) in front of ingestion so write throughput isn't gated by synchronous Postgres inserts; and horizontally scale the API behind a load balancer since it's stateless — the connection pool and Postgres are the actual bottleneck, not the API process. Only after that would I reach for read replicas or partitioning the `readings` table, because right now a single indexed table handles the load fine.

**What happens if PostgreSQL goes down mid-ingestion?**
Today, badly — the `/ingest` endpoint has no fallback, so a write during a Postgres outage returns a 500 (connection error surfaced by `psycopg_pool`) and the reading is lost. That's the direct motivation for adding a queue in front of ingestion: with Kafka (or similar) between the API and Postgres, the API's job becomes "durably accept the message," and a database outage becomes a consumer-lag problem that resolves itself once Postgres comes back, instead of data loss.

**How would you add Kafka to this architecture?**
`/ingest` would publish each batch to a topic (partitioned by `sensor_id` so a given sensor's readings stay ordered) and return as soon as the broker acks the write, instead of waiting on Postgres. A separate consumer service would read off that topic and do the actual `INSERT` into the `readings` table — that's the same schema and index I already have, just fed by a consumer instead of the API handler directly. This buys durability (the topic holds data if Postgres is down), lets me scale ingestion and database-write throughput independently, and gives me a natural place to add dedup/ordering logic before data ever reaches Postgres.

**Walk me through the data flow end to end.**
A client POSTs a batch of readings to `/ingest`; FastAPI validates the payload against the `ReadingBatch` Pydantic model, and if it's valid, I do a single `executemany` insert into the `readings` table over a pooled connection — that's the entire write path, no aggregation happens there. On the read side, `GET /metrics/{sensor_id}` runs a `SELECT` filtered by `sensor_id` and an optional time range, using the `(sensor_id, recorded_at)` index, and returns min/max/avg computed in Python over the fetched rows. Separately, the PySpark job in `analytics/spark_aggregate.py` pulls the whole `readings` table, groups by sensor and hour with Spark, and writes rollups into a `hourly_aggregates` table. Every request also passes through a middleware that timestamps its latency into both an in-process rolling window (used by `/dashboard/summary`) and a Prometheus histogram (`http_request_duration_seconds`, exposed at `/metrics`); Grafana queries that histogram for request-rate/p99 panels and queries Postgres directly for ingestion-volume panels, refreshing every second.

## 2. Database Questions

**Why PostgreSQL over a time-series database like InfluxDB or TimescaleDB?**
At this project's scale — one table, one composite index, no automatic retention policy needed — plain Postgres gives me everything I actually use: fast indexed range queries, transactional writes, and tooling everyone already knows. TimescaleDB is a real upgrade path I call out explicitly in the README, not a rejected idea: it's a Postgres extension, so my schema and queries mostly carry over unchanged, and I'd reach for it once I need automatic time-based partitioning (hypertables) or built-in retention/compression at a cardinality where a single B-tree index stops being enough. I didn't want to add that operational complexity before I had a workload that needed it.

**How did you design your schema for time-range queries?**
The `readings` table is `(id, sensor_id, value, recorded_at)` with a composite index on `(sensor_id, recorded_at)`. Every read query in this system filters by a specific sensor first and then a time range within that sensor's data — that's exactly the access pattern a composite index on those two columns, in that order, is built for: Postgres can seek to the sensor's rows and then range-scan within them, instead of scanning the whole table and filtering.

**What indexes did you create and why?**
Just the one: `idx_sensor_time` on `(sensor_id, recorded_at)`, created in `init_db()` in `app/main.py`. I didn't add anything on `value` because nothing queries by value — I'd be paying index-maintenance cost on every insert for a lookup path that doesn't exist. That's a deliberate "index what you query" call, not an oversight.

**What is p99 latency and how did you measure it?**
p99 is the latency below which 99% of requests complete — i.e., the tail: the worst experience for 1 in 100 requests, which matters more than the average for a dashboard someone's watching for anomalies. I measured it two ways here: `analytics/loadtest.py` fires 2,000 requests at 50 concurrent clients against the live stack and sorts the resulting latencies to read off the 99th percentile directly (currently ~104-137ms depending on endpoint); and in production-shape form, `prometheus-fastapi-instrumentator` records every request's duration into a Prometheus histogram, and Grafana computes `histogram_quantile(0.99, ...)` over that live, which is the same technique a real on-call dashboard uses.

**How would you handle data that arrives out of order?**
Right now it's implicitly handled — `recorded_at` is a value the client sends (or defaults to server ingestion time), and queries filter/sort by that column regardless of insert order, so a late-arriving reading with an earlier timestamp still lands in the right place for range queries. The place this gets harder is the PySpark hourly rollup: if a reading for an already-processed hour arrives after that rollup ran, my current job would need to re-run for that hour to pick it up — I don't have a watermark/late-data strategy yet, and Spark Structured Streaming's watermarking is exactly the tool I'd reach for if this became a real streaming pipeline instead of a periodic batch job.

## 3. Performance Questions

**How did you achieve sub-second API response times?**
Two things, and I verified them rather than assuming them: a connection pool (`psycopg_pool`, 2-20 connections) so requests aren't paying a fresh TCP+auth handshake to Postgres each time, and an index that matches the actual query shape so reads don't scan the table. Running `analytics/loadtest.py` against the full Docker Compose stack — 2,000 requests, 50 concurrent — gives a p99 of 137ms on ingest and 104ms on query, both comfortably sub-second with zero failed requests.

**What is your current throughput in records per second?**
In that same load test, ingest sustained about 681 req/s and queries about 763 req/s, each request being one HTTP round trip — that's on a single API container and single Postgres instance on one developer machine via Docker Compose, not tuned or scaled hardware. Batching more readings per `/ingest` call would raise records/sec further since validation and connection overhead is per-request, not per-reading; I haven't measured that specific number yet.

**How did you identify and fix bottlenecks?**
I built the load test specifically so I wasn't guessing at these numbers — before I added connection pooling, every request would've opened a new Postgres connection, which is the classic silent latency tax under concurrency. I also kept the request-latency middleware and Prometheus histogram in place from day one so the p99 number is always visible, not something I'd only compute once and forget — that's what "observability built in, not bolted on" means in the README's design section.

**What would you do differently if you had to handle 1 million records per second?**
Almost everything about this architecture changes at that scale — a single Postgres instance isn't the right sink for 1M writes/sec, full stop. I'd put Kafka (or Kinesis/Pulsar) directly in the write path partitioned by sensor, use a storage engine built for that ingest rate (a wide-column store like Cassandra/ScyllaDB, or a purpose-built time-series system), and move aggregation to a streaming engine (Spark Structured Streaming or Flink) instead of a periodic batch job over the raw table. I'd say that directly in an interview rather than pretend this demo's architecture just scales linearly — it doesn't, and knowing where it breaks is the actual signal.

## 4. Observability Questions

**What metrics are you tracking in Grafana?**
Two data sources feed the dashboard: Prometheus gives me request rate and p99 latency via `histogram_quantile` over the `http_request_duration_seconds` histogram (see `docker/grafana/provisioning/dashboards/operational-data-platform.json`), and Postgres gives me total readings ingested, distinct sensor count, and readings-ingested-per-minute via direct SQL panels. The dashboard refreshes every second, which is realistic here because both queries are cheap — an indexed count and a Prometheus range query, not a full table scan.

**How did you set up Prometheus scraping?**
`prometheus-fastapi-instrumentator` instruments the FastAPI app and exposes `/metrics` in Prometheus text format with essentially one line (`Instrumentator().instrument(app).expose(app, endpoint="/metrics")` in `app/main.py`). Prometheus itself is configured with a static scrape target pointing at the API container's service name (`api:8000`) on a 5-second interval, in `docker/prometheus/prometheus.yml` — Docker Compose's internal DNS is what makes `api` resolve there.

**What alerts would you add for production use?**
p99 latency crossing a threshold (say 500ms) sustained for a few minutes, ingestion rate dropping to zero (a dead-canary signal that something upstream stopped sending or the API is down), Postgres connection pool saturation, and disk/connection-count alerts on Postgres itself. None of these exist yet — I have the metrics to build them on, but wiring actual Alertmanager rules is on my future-improvements list, and I'd rather say that plainly than imply alerting exists when it doesn't.

**Walk me through what happens when ingestion latency spikes.**
Today: the request-latency middleware records the spike into both the rolling window (`/dashboard/summary` would show a higher `request_latency_p99_ms`) and the Prometheus histogram, so it's visible on the Grafana p99 panel within one scrape interval (5 seconds). What doesn't happen yet is anything automated — no alert fires, no auto-scaling kicks in. Someone has to be looking at the dashboard. Closing that gap with actual alerting is the honest next step, not something I'd claim is already handled.

## 5. Reliability Questions

**How do you handle duplicate data?**
I don't, currently — there's no idempotency key on a reading, so if a client retries a POST after a timeout, that reading gets inserted twice. It's on my future-improvements list: add a client-supplied dedupe key (or a hash of sensor_id+value+recorded_at) and an `ON CONFLICT DO NOTHING` upsert, the same pattern I already used for the PySpark job's `hourly_aggregates` writes (`ON CONFLICT (sensor_id, hour_start) DO UPDATE`), which is idempotent by design because re-running the job for the same hour should just overwrite, not double-count.

**What happens if the API receives malformed data?**
FastAPI's Pydantic validation rejects it before my code runs — a request missing `sensor_id` or with a non-numeric `value` gets a 422 with a field-level error message, automatically, from the `Reading`/`ReadingBatch` models. I also explicitly reject an empty `readings` list with a 400 in the `/ingest` handler, since an empty batch is valid JSON but not a meaningful request — that's tested in `tests/test_main.py::test_ingest_rejects_empty_batch`.

**How would you add high availability to this system?**
For the API: it's already stateless, so HA is "run more than one instance behind a load balancer," which Docker Compose doesn't give me today but a Kubernetes Deployment or an ECS service with 2+ tasks would. For Postgres, the harder part: I'd add a primary with a streaming-replication standby (or use a managed service like RDS Multi-AZ) so a primary failure doesn't take ingestion down with it — my current single-instance `docker-compose.yml` setup has no such failover, which is fine for a local demo and explicitly not fine for production, and I'd say that directly if asked.

**What is your data retention strategy?**
There isn't one implemented — `readings` grows unbounded today. In production I'd add a retention policy (delete or archive rows older than N days, or move them to cheaper storage), and this is actually one of the concrete reasons TimescaleDB is on my upgrade path: hypertables support automatic retention and compression policies out of the box, instead of me hand-rolling a cron job to delete old rows.

## 6. Code Quality Questions

**How did you structure your FastAPI application?**
It's currently a single `app/main.py` — deliberately, given the size of the project: one table, four endpoints, one middleware. I split concerns within that file (storage/pool setup, Pydantic schemas, middleware, endpoints) rather than splitting into packages I don't need yet. If this grew — more resource types, more business logic — I'd split into `routers/`, `models.py`, and a `db.py` module, but I didn't want directory structure implying more complexity than the project actually has.

**How would you add authentication to the APIs?**
For device-to-API ingestion, I'd use per-device API keys checked via a FastAPI dependency injected into `/ingest` — simple, and it lets me revoke a single compromised device without affecting others. For the query/dashboard endpoints, which are more likely to be used by internal operators, I'd add OAuth2/JWT via FastAPI's built-in `OAuth2PasswordBearer` support so I'm not inventing my own auth scheme. Neither exists today — this API is fully open, which is acceptable for a local demo and is explicitly called out as a gap in the README.

**What tests did you write and what do they cover?**
`tests/test_main.py` covers health check, the ingest→query round trip (insert three readings, confirm min/max/avg come back correctly), a 404 on querying a sensor with no data, a 400 on an empty ingest batch, the shape of `/dashboard/summary`, and that `/metrics` actually exposes Prometheus-format output. They run against a real Postgres instance (via `DATABASE_URL`, truncating the table between tests) rather than mocking the database — I wanted the tests to catch real SQL/schema issues, not just validate my own mock's behavior. What's missing: concurrency/load behavior (covered separately by `analytics/loadtest.py`, not pytest) and negative-path tests for malformed JSON beyond what Pydantic already rejects automatically.
