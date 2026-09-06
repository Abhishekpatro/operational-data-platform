"""
Operational Data Platform
--------------------------
Telemetry ingestion + query API for high-frequency time-series data
(industrial sensor monitoring pattern): decoupled ingest/query paths,
a PostgreSQL schema indexed for time-range aggregation, Prometheus
request metrics, and a dashboard-summary endpoint for Grafana.

Run (full stack):
    docker compose up --build

Run (API only, against a local Postgres):
    export DATABASE_URL=postgresql://odp:odp@localhost:5432/odp
    uvicorn app.main:app --reload

Docs:
    http://127.0.0.1:8000/docs
"""
import os
import time
from contextlib import asynccontextmanager, contextmanager
from datetime import datetime, timezone
from statistics import mean

import psycopg
from psycopg_pool import ConnectionPool
from fastapi import FastAPI, HTTPException, Query
from prometheus_fastapi_instrumentator import Instrumentator
from pydantic import BaseModel, Field

DATABASE_URL = os.environ.get(
    "DATABASE_URL", "postgresql://odp:odp@localhost:5432/odp"
)


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    yield
    pool.close()


app = FastAPI(
    title="Operational Data Platform",
    description="High-frequency telemetry ingestion and query API.",
    version="0.2.0",
    lifespan=lifespan,
)

# ---------------------------------------------------------------------------
# Storage — PostgreSQL, indexed on (sensor_id, recorded_at) to match the
# time-range queries the API actually serves.
# ---------------------------------------------------------------------------

pool = ConnectionPool(DATABASE_URL, min_size=2, max_size=20, open=False)


@contextmanager
def get_db():
    with pool.connection() as conn:
        yield conn


def init_db():
    pool.open(wait=True, timeout=30)
    with get_db() as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS readings (
                id BIGSERIAL PRIMARY KEY,
                sensor_id TEXT NOT NULL,
                value DOUBLE PRECISION NOT NULL,
                recorded_at TIMESTAMPTZ NOT NULL
            )
            """
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_sensor_time ON readings (sensor_id, recorded_at)"
        )


# Prometheus metrics — request count, latency histogram (used for p99 in
# Grafana via histogram_quantile), exposed on /metrics.
Instrumentator().instrument(app).expose(app, endpoint="/metrics")

# Rolling in-memory request-latency window backing /dashboard/summary, in
# addition to the Prometheus histogram, so the dashboard endpoint works
# standalone without a Prometheus scrape.
_latency_window: list[float] = []
_MAX_WINDOW = 500


@app.middleware("http")
async def track_latency(request, call_next):
    start = time.perf_counter()
    response = await call_next(request)
    elapsed_ms = (time.perf_counter() - start) * 1000
    _latency_window.append(elapsed_ms)
    if len(_latency_window) > _MAX_WINDOW:
        _latency_window.pop(0)
    response.headers["X-Response-Time-ms"] = f"{elapsed_ms:.2f}"
    return response


# ---------------------------------------------------------------------------
# Schemas
# ---------------------------------------------------------------------------


class Reading(BaseModel):
    sensor_id: str = Field(..., examples=["sensor-042"])
    value: float = Field(..., examples=[71.3])
    recorded_at: datetime | None = Field(
        default=None, description="Defaults to ingestion time if omitted."
    )


class ReadingBatch(BaseModel):
    readings: list[Reading]


class MetricsSummary(BaseModel):
    sensor_id: str
    count: int
    min: float
    max: float
    avg: float
    window_start: str
    window_end: str


# ---------------------------------------------------------------------------
# Endpoints
# ---------------------------------------------------------------------------


@app.get("/health")
def health():
    return {"status": "ok", "time": datetime.now(timezone.utc).isoformat()}


@app.post("/ingest", status_code=201)
def ingest(batch: ReadingBatch):
    """Bulk-insert readings. Mirrors decoupled ingestion: this endpoint only
    writes — no aggregation happens on the write path."""
    if not batch.readings:
        raise HTTPException(400, "readings must not be empty")
    now = datetime.now(timezone.utc)
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.executemany(
                "INSERT INTO readings (sensor_id, value, recorded_at) VALUES (%s, %s, %s)",
                [
                    (r.sensor_id, r.value, r.recorded_at or now)
                    for r in batch.readings
                ],
            )
    return {"ingested": len(batch.readings)}


@app.get("/metrics/{sensor_id}", response_model=MetricsSummary)
def get_metrics(
    sensor_id: str,
    since: datetime | None = Query(default=None, description="ISO8601 lower bound"),
    until: datetime | None = Query(default=None, description="ISO8601 upper bound"),
):
    """Aggregated stats over a time range — the query pattern the API layer
    is optimized for (indexed on sensor_id, recorded_at)."""
    query = "SELECT value, recorded_at FROM readings WHERE sensor_id = %s"
    params: list = [sensor_id]
    if since:
        query += " AND recorded_at >= %s"
        params.append(since)
    if until:
        query += " AND recorded_at <= %s"
        params.append(until)

    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute(query, params)
            rows = cur.fetchall()

    if not rows:
        raise HTTPException(404, f"no readings found for sensor_id={sensor_id}")

    values = [r[0] for r in rows]
    timestamps = sorted(r[1] for r in rows)
    return MetricsSummary(
        sensor_id=sensor_id,
        count=len(values),
        min=min(values),
        max=max(values),
        avg=round(mean(values), 4),
        window_start=timestamps[0].isoformat(),
        window_end=timestamps[-1].isoformat(),
    )


@app.get("/dashboard/summary")
def dashboard_summary():
    """A stand-in for what a Grafana panel would query: request latency
    percentiles plus overall ingestion volume."""
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM readings")
            total = cur.fetchone()[0]
            cur.execute("SELECT COUNT(DISTINCT sensor_id) FROM readings")
            sensors = cur.fetchone()[0]

    latencies = sorted(_latency_window)
    p99 = latencies[int(len(latencies) * 0.99) - 1] if latencies else 0.0

    return {
        "total_readings": total,
        "distinct_sensors": sensors,
        "request_latency_p99_ms": round(p99, 3),
        "request_latency_sample_size": len(latencies),
    }
