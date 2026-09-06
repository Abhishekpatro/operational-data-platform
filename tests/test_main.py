import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from fastapi.testclient import TestClient

from app.main import app, get_db, init_db

client = TestClient(app)


def setup_function():
    # fresh table per test for isolation; requires a running Postgres
    # (see README — `docker compose up -d postgres`)
    init_db()
    with get_db() as conn:
        conn.execute("TRUNCATE TABLE readings")


def test_health():
    r = client.get("/health")
    assert r.status_code == 200
    assert r.json()["status"] == "ok"


def test_ingest_and_query_metrics():
    payload = {
        "readings": [
            {"sensor_id": "sensor-1", "value": 10.0},
            {"sensor_id": "sensor-1", "value": 20.0},
            {"sensor_id": "sensor-1", "value": 30.0},
        ]
    }
    r = client.post("/ingest", json=payload)
    assert r.status_code == 201
    assert r.json()["ingested"] == 3

    r = client.get("/metrics/sensor-1")
    assert r.status_code == 200
    body = r.json()
    assert body["count"] == 3
    assert body["min"] == 10.0
    assert body["max"] == 30.0
    assert body["avg"] == 20.0


def test_metrics_404_for_unknown_sensor():
    r = client.get("/metrics/does-not-exist")
    assert r.status_code == 404


def test_ingest_rejects_empty_batch():
    r = client.post("/ingest", json={"readings": []})
    assert r.status_code == 400


def test_dashboard_summary_shape():
    client.post(
        "/ingest",
        json={"readings": [{"sensor_id": "sensor-2", "value": 5.0}]},
    )
    r = client.get("/dashboard/summary")
    assert r.status_code == 200
    body = r.json()
    assert "total_readings" in body
    assert "request_latency_p99_ms" in body


def test_metrics_endpoint_exposes_prometheus_format():
    r = client.get("/metrics")
    assert r.status_code == 200
    assert "http_request_duration_seconds" in r.text
