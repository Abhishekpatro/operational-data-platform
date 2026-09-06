"""
Batch analytics layer: hourly per-sensor aggregates computed with PySpark.

The API's /metrics endpoint answers ad-hoc "give me min/max/avg for this
sensor over this range" queries directly against Postgres. This job answers
a different question — "compute rollups for every sensor, every hour" —
which is a batch/whole-table workload better suited to a distributed
engine than to the OLTP path. It pulls readings out of Postgres, runs a
windowed aggregation in Spark, and writes the rollups back to a dedicated
`hourly_aggregates` table that Grafana or downstream jobs can query cheaply
without re-scanning raw readings.

Run:
    pip install -r analytics/requirements.txt
    python analytics/spark_aggregate.py

Requires the API's Postgres to be reachable (see docker-compose.yml).
"""
import os

import psycopg
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

DATABASE_URL = os.environ.get(
    "DATABASE_URL", "postgresql://odp:odp@localhost:5432/odp"
)


def fetch_readings(spark: SparkSession):
    with psycopg.connect(DATABASE_URL) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT sensor_id, value, recorded_at FROM readings")
            rows = cur.fetchall()

    return spark.createDataFrame(
        rows, schema=["sensor_id", "value", "recorded_at"]
    )


def write_aggregates(rows: list[dict]) -> None:
    with psycopg.connect(DATABASE_URL) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS hourly_aggregates (
                    sensor_id TEXT NOT NULL,
                    hour_start TIMESTAMPTZ NOT NULL,
                    count INTEGER NOT NULL,
                    min_value DOUBLE PRECISION NOT NULL,
                    max_value DOUBLE PRECISION NOT NULL,
                    avg_value DOUBLE PRECISION NOT NULL,
                    PRIMARY KEY (sensor_id, hour_start)
                )
                """
            )
            cur.executemany(
                """
                INSERT INTO hourly_aggregates
                    (sensor_id, hour_start, count, min_value, max_value, avg_value)
                VALUES (%(sensor_id)s, %(hour_start)s, %(count)s,
                        %(min_value)s, %(max_value)s, %(avg_value)s)
                ON CONFLICT (sensor_id, hour_start) DO UPDATE SET
                    count = EXCLUDED.count,
                    min_value = EXCLUDED.min_value,
                    max_value = EXCLUDED.max_value,
                    avg_value = EXCLUDED.avg_value
                """,
                rows,
            )


def main():
    spark = SparkSession.builder.appName("odp-hourly-aggregates").getOrCreate()
    try:
        readings = fetch_readings(spark)
        if readings.rdd.isEmpty():
            print("No readings found — nothing to aggregate.")
            return

        hourly = (
            readings.withColumn("hour_start", F.date_trunc("hour", "recorded_at"))
            .groupBy("sensor_id", "hour_start")
            .agg(
                F.count("value").alias("count"),
                F.min("value").alias("min_value"),
                F.max("value").alias("max_value"),
                F.avg("value").alias("avg_value"),
            )
        )

        rows = [row.asDict() for row in hourly.collect()]
        write_aggregates(rows)
        print(f"Wrote {len(rows)} hourly aggregate rows to hourly_aggregates.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
