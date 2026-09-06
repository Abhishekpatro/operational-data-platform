"""
Small concurrent load test used to produce the latency numbers in the
README. Not a substitute for a proper load-testing tool (locust/k6) at
production scale — this is meant to validate the demo's own claims
against real, reproducible measurements.

Run:
    python analytics/loadtest.py
"""
import statistics
import time
from concurrent.futures import ThreadPoolExecutor

import httpx

BASE_URL = "http://localhost:8000"
CONCURRENCY = 50
REQUESTS = 2000


def ingest_request(client: httpx.Client, i: int) -> float:
    start = time.perf_counter()
    r = client.post(
        f"{BASE_URL}/ingest",
        json={"readings": [{"sensor_id": f"sensor-{i % 20}", "value": float(i % 100)}]},
    )
    r.raise_for_status()
    return (time.perf_counter() - start) * 1000


def query_request(client: httpx.Client, i: int) -> float:
    start = time.perf_counter()
    r = client.get(f"{BASE_URL}/metrics/sensor-{i % 20}")
    r.raise_for_status()
    return (time.perf_counter() - start) * 1000


def run(label: str, fn) -> None:
    latencies = []
    with httpx.Client(timeout=10) as client:
        with ThreadPoolExecutor(max_workers=CONCURRENCY) as pool:
            wall_start = time.perf_counter()
            futures = [pool.submit(fn, client, i) for i in range(REQUESTS)]
            for f in futures:
                latencies.append(f.result())
            wall_elapsed = time.perf_counter() - wall_start

    latencies.sort()
    p50 = latencies[int(len(latencies) * 0.50)]
    p95 = latencies[int(len(latencies) * 0.95)]
    p99 = latencies[int(len(latencies) * 0.99) - 1]
    throughput = REQUESTS / wall_elapsed

    print(f"\n== {label} ==")
    print(f"requests={REQUESTS} concurrency={CONCURRENCY}")
    print(f"wall_time={wall_elapsed:.2f}s throughput={throughput:.1f} req/s")
    print(f"p50={p50:.2f}ms p95={p95:.2f}ms p99={p99:.2f}ms max={max(latencies):.2f}ms")


if __name__ == "__main__":
    with httpx.Client(timeout=10) as client:
        client.post(
            f"{BASE_URL}/ingest",
            json={"readings": [{"sensor_id": f"sensor-{i}", "value": 1.0} for i in range(20)]},
        )

    run("POST /ingest (single reading)", ingest_request)
    run("GET /metrics/{sensor_id}", query_request)
