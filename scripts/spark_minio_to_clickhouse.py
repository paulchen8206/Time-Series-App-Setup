#!/usr/bin/env python3
"""Spark Structured Streaming: MinIO JSON logs -> ClickHouse streaming_app_logs."""

from __future__ import annotations

import base64
import json
import os
from datetime import datetime
from urllib.parse import quote_plus
from urllib.request import Request, urlopen

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ROOT_USER", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin")
MINIO_BUCKET = os.getenv("MINIO_BUCKET", "streaming-logs")
MINIO_PREFIX = os.getenv("MINIO_LOG_PREFIX", "streaming_app_logs")

CLICKHOUSE_HOST = os.getenv("TS_CLICKHOUSE_HOST", "clickhouse")
CLICKHOUSE_PORT = int(os.getenv("TS_CLICKHOUSE_PORT", "8123"))
CLICKHOUSE_DATABASE = os.getenv("TS_CLICKHOUSE_DATABASE", "default")
CLICKHOUSE_USERNAME = os.getenv("TS_CLICKHOUSE_USERNAME", "default")
CLICKHOUSE_PASSWORD = os.getenv("TS_CLICKHOUSE_PASSWORD", "")
CLICKHOUSE_TABLE = os.getenv("SPARK_SINK_TABLE", "streaming_app_logs")


def _clickhouse_url(query: str) -> str:
    return f"http://{CLICKHOUSE_HOST}:{CLICKHOUSE_PORT}/?query={quote_plus(query)}"


def _clickhouse_auth_header() -> str:
    raw = f"{CLICKHOUSE_USERNAME}:{CLICKHOUSE_PASSWORD}".encode("utf-8")
    return f"Basic {base64.b64encode(raw).decode('ascii')}"


def _clickhouse_request(query: str, body: bytes | None = None) -> None:
    req = Request(_clickhouse_url(query), data=body, method="POST")
    req.add_header("Authorization", _clickhouse_auth_header())
    if body is not None:
        req.add_header("Content-Type", "application/json")
    with urlopen(req, timeout=30):
        pass


def ensure_clickhouse_table() -> None:
    _clickhouse_request(
        """
        CREATE TABLE IF NOT EXISTS default.streaming_app_logs
        (
            event_time            DateTime64(3),
            source                LowCardinality(String),
            application           String,
            cluster               String,
            region                LowCardinality(String),
            log_level             LowCardinality(String),
            event                 String,
            status                LowCardinality(String),
            records_in            UInt64,
            records_out           UInt64,
            lag_ms                UInt32,
            input_rows            UInt64,
            output_rows           UInt64,
            duration_ms           UInt32,
            active_executors      UInt16,
            operator_parallelism  UInt16
        )
        ENGINE = MergeTree
        ORDER BY (event_time, source, application)
        """
    )


def build_spark() -> SparkSession:
    endpoint = MINIO_ENDPOINT.replace("http://", "").replace("https://", "")
    ssl_enabled = "true" if MINIO_ENDPOINT.startswith("https://") else "false"

    return (
        SparkSession.builder.appName("minio-streaming-logs-to-clickhouse")
        .config("spark.hadoop.fs.s3a.endpoint", endpoint)
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", ssl_enabled)
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .getOrCreate()
    )


def sink_batch(df: DataFrame, _: int) -> None:
    records = []
    for row in df.collect():
        if row.event_time is None:
            continue

        event_time = datetime.fromisoformat(row.event_time)
        event_time_str = event_time.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
        records.append(
            {
            "event_time": event_time_str,
                "source": row.source,
                "application": row.application,
                "cluster": row.cluster,
                "region": row.region,
                "log_level": row.log_level,
                "event": row.event,
                "status": row.status,
                "records_in": int(row.records_in),
                "records_out": int(row.records_out),
                "lag_ms": int(row.lag_ms),
                "input_rows": int(row.input_rows),
                "output_rows": int(row.output_rows),
                "duration_ms": int(row.duration_ms),
                "active_executors": int(row.active_executors),
                "operator_parallelism": int(row.operator_parallelism),
            }
        )

    if not records:
        return

    payload = "\n".join(json.dumps(item, separators=(",", ":")) for item in records).encode("utf-8")
    _clickhouse_request(
        f"INSERT INTO {CLICKHOUSE_DATABASE}.{CLICKHOUSE_TABLE} FORMAT JSONEachRow",
        body=payload,
    )
    print(f"sink_batch_inserted={len(records)}", flush=True)


def main() -> int:
    ensure_clickhouse_table()
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    schema = T.StructType(
        [
            T.StructField("event_time", T.StringType(), False),
            T.StructField("source", T.StringType(), False),
            T.StructField("application", T.StringType(), False),
            T.StructField("cluster", T.StringType(), False),
            T.StructField("region", T.StringType(), False),
            T.StructField("log_level", T.StringType(), False),
            T.StructField("event", T.StringType(), False),
            T.StructField("status", T.StringType(), False),
            T.StructField("records_in", T.LongType(), False),
            T.StructField("records_out", T.LongType(), False),
            T.StructField("lag_ms", T.IntegerType(), False),
            T.StructField("input_rows", T.LongType(), False),
            T.StructField("output_rows", T.LongType(), False),
            T.StructField("duration_ms", T.IntegerType(), False),
            T.StructField("active_executors", T.IntegerType(), False),
            T.StructField("operator_parallelism", T.IntegerType(), False),
        ]
    )

    source_path = f"s3a://{MINIO_BUCKET}/{MINIO_PREFIX}/"
    checkpoint = "/tmp/minio-to-clickhouse-checkpoints"

    stream_df = spark.readStream.schema(schema).json(source_path)

    transformed = stream_df

    query = (
        transformed.writeStream.outputMode("append")
        .option("checkpointLocation", checkpoint)
        .trigger(processingTime="10 seconds")
        .foreachBatch(sink_batch)
        .start()
    )

    query.awaitTermination()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
