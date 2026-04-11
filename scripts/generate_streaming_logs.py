#!/usr/bin/env python3
"""Generate synthetic Flink/Spark application logs and continuously write to MinIO."""

from __future__ import annotations

import argparse
import json
import random
import signal
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import boto3
from botocore.client import Config
from botocore.exceptions import ClientError

# Allow running from the repository root without requiring editable install.
ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

FLINK_LEVELS = ["INFO", "INFO", "INFO", "WARN", "ERROR"]
SPARK_LEVELS = ["INFO", "INFO", "WARN", "WARN", "ERROR"]
FLINK_EVENTS = [
    "Checkpoint completed",
    "Source lag stabilized",
    "Backpressure detected",
    "TaskManager restarted",
    "Kafka offset committed",
]
SPARK_EVENTS = [
    "Stage completed",
    "Shuffle spill detected",
    "Executor added",
    "Executor lost",
    "Broadcast join selected",
]


def _clamp(value: int, min_value: int, max_value: int) -> int:
    return max(min_value, min(max_value, value))


def _build_log_point(
    source: str,
    region: str,
    flink_jobs: list[str],
    spark_apps: list[str],
    state: dict[str, dict[str, int]],
) -> dict[str, object]:
    now = datetime.now(timezone.utc)

    if source == "flink":
        job = random.choice(flink_jobs)
        job_state = state.setdefault(
            job,
            {
                "records_in": random.randint(12000, 28000),
                "records_out": random.randint(11000, 26000),
                "lag_ms": random.randint(20, 250),
            },
        )
        job_state["records_in"] = _clamp(job_state["records_in"] + random.randint(-1800, 2200), 0, 300000)
        job_state["records_out"] = _clamp(job_state["records_out"] + random.randint(-1800, 2200), 0, 300000)
        job_state["lag_ms"] = _clamp(job_state["lag_ms"] + random.randint(-20, 40), 0, 5000)

        level = random.choice(FLINK_LEVELS)
        status = "degraded" if level in {"WARN", "ERROR"} else "healthy"
        fields = {
            "log_level": level,
            "event": random.choice(FLINK_EVENTS),
            "status": status,
            "records_in": job_state["records_in"],
            "records_out": job_state["records_out"],
            "lag_ms": job_state["lag_ms"],
            "operator_parallelism": random.choice([2, 4, 6, 8]),
        }
        return {
            "event_time": now,
            "source": "flink",
            "application": job,
            "cluster": random.choice(["streaming-a", "streaming-b"]),
            "region": region,
            "log_level": level,
            "event": fields["event"],
            "status": status,
            "records_in": int(fields["records_in"]),
            "records_out": int(fields["records_out"]),
            "lag_ms": int(fields["lag_ms"]),
            "input_rows": 0,
            "output_rows": 0,
            "duration_ms": 0,
            "active_executors": 0,
            "operator_parallelism": int(fields["operator_parallelism"]),
        }

    app = random.choice(spark_apps)
    app_state = state.setdefault(
        app,
        {
            "input_rows": random.randint(9000, 24000),
            "output_rows": random.randint(8000, 23000),
            "duration_ms": random.randint(1500, 9000),
        },
    )
    app_state["input_rows"] = _clamp(app_state["input_rows"] + random.randint(-2000, 2500), 0, 400000)
    app_state["output_rows"] = _clamp(app_state["output_rows"] + random.randint(-2000, 2500), 0, 400000)
    app_state["duration_ms"] = _clamp(app_state["duration_ms"] + random.randint(-700, 1200), 100, 120000)

    level = random.choice(SPARK_LEVELS)
    status = "degraded" if level in {"WARN", "ERROR"} else "healthy"
    fields = {
        "log_level": level,
        "event": random.choice(SPARK_EVENTS),
        "status": status,
        "input_rows": app_state["input_rows"],
        "output_rows": app_state["output_rows"],
        "duration_ms": app_state["duration_ms"],
        "active_executors": random.randint(2, 24),
    }
    return {
        "event_time": now,
        "source": "spark",
        "application": app,
        "cluster": random.choice(["analytics-a", "analytics-b"]),
        "region": region,
        "log_level": level,
        "event": fields["event"],
        "status": status,
        "records_in": 0,
        "records_out": 0,
        "lag_ms": 0,
        "input_rows": int(fields["input_rows"]),
        "output_rows": int(fields["output_rows"]),
        "duration_ms": int(fields["duration_ms"]),
        "active_executors": int(fields["active_executors"]),
        "operator_parallelism": 0,
    }


def _build_points(
    batch_size: int,
    region: str,
    flink_jobs: list[str],
    spark_apps: list[str],
    flink_state: dict[str, dict[str, int]],
    spark_state: dict[str, dict[str, int]],
) -> list[dict[str, object]]:
    points: list[dict[str, object]] = []
    for _ in range(batch_size):
        source = random.choice(["flink", "spark"])  # mixed event source stream
        if source == "flink":
            points.append(_build_log_point(source, region, flink_jobs, spark_apps, flink_state))
        else:
            points.append(_build_log_point(source, region, flink_jobs, spark_apps, spark_state))
    return points


def _build_s3_client(endpoint: str, access_key: str, secret_key: str):
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        config=Config(s3={"addressing_style": "path"}),
        region_name="us-east-1",
    )


def _ensure_bucket(client, bucket: str) -> None:
    try:
        client.head_bucket(Bucket=bucket)
    except ClientError:
        client.create_bucket(Bucket=bucket)


def _write_batch_to_minio(client, bucket: str, prefix: str, points: list[dict[str, object]]) -> int:
    now = datetime.now(timezone.utc)
    key = (
        f"{prefix}/year={now.year:04d}/month={now.month:02d}/day={now.day:02d}/"
        f"hour={now.hour:02d}/batch-{now.strftime('%Y%m%dT%H%M%S')}-{uuid.uuid4().hex}.json"
    )

    normalized = []
    for point in points:
        row = point.copy()
        row["event_time"] = row["event_time"].isoformat()
        normalized.append(row)

    body = "\n".join(json.dumps(item, separators=(",", ":")) for item in normalized)
    client.put_object(Bucket=bucket, Key=key, Body=body.encode("utf-8"), ContentType="application/json")
    return len(normalized)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Continuously generate and ingest synthetic Flink/Spark application logs."
    )
    parser.add_argument(
        "--interval",
        type=float,
        default=1.0,
        help="Seconds between writes (default: 1.0)",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=10,
        help="Points written per iteration (default: 10)",
    )
    parser.add_argument(
        "--flink-jobs",
        type=int,
        default=4,
        help="Number of synthetic Flink jobs (default: 4)",
    )
    parser.add_argument(
        "--spark-apps",
        type=int,
        default=4,
        help="Number of synthetic Spark applications (default: 4)",
    )
    parser.add_argument("--region", default="us-east", help="Region tag value")
    parser.add_argument("--minio-endpoint", default="http://localhost:9100", help="MinIO endpoint URL")
    parser.add_argument("--minio-access-key", default="minioadmin", help="MinIO access key")
    parser.add_argument("--minio-secret-key", default="minioadmin", help="MinIO secret key")
    parser.add_argument("--bucket", default="streaming-logs", help="MinIO bucket name")
    parser.add_argument(
        "--prefix",
        default="streaming_app_logs",
        help="Object key prefix under bucket for streaming log files",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=None,
        help="Optional random seed for reproducible output",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()

    if args.batch_size < 1:
        print("--batch-size must be >= 1", file=sys.stderr)
        return 2
    if args.flink_jobs < 1:
        print("--flink-jobs must be >= 1", file=sys.stderr)
        return 2
    if args.spark_apps < 1:
        print("--spark-apps must be >= 1", file=sys.stderr)
        return 2
    if args.interval <= 0:
        print("--interval must be > 0", file=sys.stderr)
        return 2

    if args.seed is not None:
        random.seed(args.seed)

    endpoint = args.minio_endpoint
    access_key = args.minio_access_key
    secret_key = args.minio_secret_key
    bucket = args.bucket
    prefix = args.prefix

    try:
        s3_client = _build_s3_client(endpoint, access_key, secret_key)
        _ensure_bucket(s3_client, bucket)
    except Exception as exc:
        print(
            "Failed to connect to MinIO. "
            "Check endpoint/credentials/container status.\n"
            f"Error: {exc}",
            file=sys.stderr,
        )
        return 1

    flink_jobs = [f"flink-job-{i:02d}" for i in range(1, args.flink_jobs + 1)]
    spark_apps = [f"spark-app-{i:02d}" for i in range(1, args.spark_apps + 1)]
    flink_state: dict[str, dict[str, int]] = {}
    spark_state: dict[str, dict[str, int]] = {}
    stop = False

    def _request_stop(_: int, __) -> None:
        nonlocal stop
        stop = True

    signal.signal(signal.SIGINT, _request_stop)
    signal.signal(signal.SIGTERM, _request_stop)

    total_inserted = 0
    print(
        "Starting streaming logs generator "
        f"(interval={args.interval}s, batch_size={args.batch_size}, "
        f"flink_jobs={args.flink_jobs}, spark_apps={args.spark_apps}, "
        f"minio={endpoint}/{bucket}/{prefix})."
    )

    while not stop:
        points = _build_points(
            batch_size=args.batch_size,
            region=args.region,
            flink_jobs=flink_jobs,
            spark_apps=spark_apps,
            flink_state=flink_state,
            spark_state=spark_state,
        )
        inserted = _write_batch_to_minio(s3_client, bucket=bucket, prefix=prefix, points=points)
        total_inserted += inserted
        print(
            f"{datetime.now(timezone.utc).isoformat()} "
            f"inserted={inserted} total={total_inserted}",
            flush=True,
        )
        time.sleep(args.interval)

    print("Generator stopped.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
