"""
Operational Data Platform
--------------------------
A lightweight demo of a telemetry ingestion + query API, modeled after
industrial sensor monitoring pipelines: high-frequency time-series writes,
range-aggregated reads, and a health/metrics surface for dashboards.

Run:
    uvicorn app.main:app --reload

Docs:
    http://127.0.0.1:8000/docs
"""
import sqlite3
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from statistics import mean

from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel, Field

DB_PATH = Path(__file__).parent / "telemetry.db"

app = FastAPI(
    title="Operational Data Platform",
    description="High-frequency telemetry ingestion and query API.",
    version="0.1.0",
)

# ---------------------------------------------------------------------------
# Storage — SQLite standing in for PostgreSQL, with the same shape of schema
# (indexed on sensor_id + timestamp for fast range queries).
# ---------------------------------------------------------------------------


@contextmanager
def get_db():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    try:
        yield conn
        conn.commit()
    finally:
        conn.close()


def init_db():
    with get_db() as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS readings (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                sensor_id TEXT NOT NULL,
                value REAL NOT NULL,
                recorded_at TEXT NOT NULL
            )
            """
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_sensor_time ON readings (sensor_id, recorded_at)"
        )


init_db()

# Rolling in-memory request-latency window, mirroring the observability
# instrumentation described in the platform this demo is modeled on.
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
        conn.executemany(
            "INSERT INTO readings (sensor_id, value, recorded_at) VALUES (?, ?, ?)",
            [
                (r.sensor_id, r.value, (r.recorded_at or now).isoformat())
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
    with get_db() as conn:
        query = "SELECT value, recorded_at FROM readings WHERE sensor_id = ?"
        params: list = [sensor_id]
        if since:
            query += " AND recorded_at >= ?"
            params.append(since.isoformat())
        if until:
            query += " AND recorded_at <= ?"
            params.append(until.isoformat())
        rows = conn.execute(query, params).fetchall()

    if not rows:
        raise HTTPException(404, f"no readings found for sensor_id={sensor_id}")

    values = [r["value"] for r in rows]
    timestamps = sorted(r["recorded_at"] for r in rows)
    return MetricsSummary(
        sensor_id=sensor_id,
        count=len(values),
        min=min(values),
        max=max(values),
        avg=round(mean(values), 4),
        window_start=timestamps[0],
        window_end=timestamps[-1],
    )


@app.get("/dashboard/summary")
def dashboard_summary():
    """A stand-in for what a Grafana panel would query: request latency
    percentiles plus overall ingestion volume."""
    with get_db() as conn:
        total = conn.execute("SELECT COUNT(*) AS c FROM readings").fetchone()["c"]
        sensors = conn.execute(
            "SELECT COUNT(DISTINCT sensor_id) AS c FROM readings"
        ).fetchone()["c"]

    latencies = sorted(_latency_window)
    p99 = latencies[int(len(latencies) * 0.99) - 1] if latencies else 0.0

    return {
        "total_readings": total,
        "distinct_sensors": sensors,
        "request_latency_p99_ms": round(p99, 3),
        "request_latency_sample_size": len(latencies),
    }
