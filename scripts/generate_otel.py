#!/usr/bin/env python3
"""Generate synthetic OpenTelemetry traces and logs and ingest them continuously into ClickHouse.

Produces data compatible with the grafana-clickhouse-datasource built-in
"Simple ClickHouse OTel Dashboard" (otel_traces, otel_traces_trace_id_ts, otel_logs).
"""

from __future__ import annotations

import argparse
import random
import signal
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import clickhouse_connect

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from time_series_app.config import settings

# ---------------------------------------------------------------------------
# Service topology
# ---------------------------------------------------------------------------

_SERVICES = [
    "api-gateway",
    "order-service",
    "delivery-service",
    "inventory-service",
    "notification-service",
    "payment-service",
]

_SERVICE_OPS: dict[str, list[tuple[str, str]]] = {
    "api-gateway": [
        ("HTTP GET /orders", "SERVER"),
        ("HTTP POST /orders", "SERVER"),
        ("HTTP GET /deliveries", "SERVER"),
        ("HTTP GET /health", "SERVER"),
        ("HTTP POST /payments", "SERVER"),
    ],
    "order-service": [
        ("CreateOrder", "INTERNAL"),
        ("GetOrder", "INTERNAL"),
        ("UpdateOrderStatus", "INTERNAL"),
        ("db.select.orders", "CLIENT"),
        ("db.insert.orders", "CLIENT"),
    ],
    "delivery-service": [
        ("DispatchDelivery", "INTERNAL"),
        ("TrackDelivery", "INTERNAL"),
        ("UpdateLocation", "INTERNAL"),
        ("db.select.deliveries", "CLIENT"),
    ],
    "inventory-service": [
        ("CheckStock", "INTERNAL"),
        ("ReserveItem", "INTERNAL"),
        ("ReleaseReservation", "INTERNAL"),
        ("db.select.inventory", "CLIENT"),
    ],
    "notification-service": [
        ("SendEmail", "INTERNAL"),
        ("SendSMS", "INTERNAL"),
        ("PushNotification", "INTERNAL"),
    ],
    "payment-service": [
        ("ProcessPayment", "INTERNAL"),
        ("RefundPayment", "INTERNAL"),
        ("ValidateCard", "INTERNAL"),
        ("db.select.payments", "CLIENT"),
    ],
}

# ---------------------------------------------------------------------------
# Log message templates (no str.format placeholders – avoids arity mismatch)
# ---------------------------------------------------------------------------

_LOG_BODIES: dict[str, list[str]] = {
    "INFO": [
        "Request processed successfully",
        "Cache hit returned in 2ms",
        "Database connection pool healthy (8/20 active)",
        "Heartbeat check passed",
        "Batch job completed in 340ms",
        "gRPC stream opened",
        "Config reload completed",
    ],
    "WARN": [
        "Slow query detected: 812ms exceeded threshold",
        "Retry attempt 2 of 3 for downstream call",
        "Connection pool nearing limit (18/20 active)",
        "Response time exceeds SLA threshold: 950ms",
        "Kafka consumer lag growing: 1240 messages behind",
    ],
    "ERROR": [
        "Failed to process request: upstream timeout",
        "Database connection refused after 3 retries",
        "Service unavailable: delivery-service returned 503",
        "Unhandled exception in request handler",
        "Circuit breaker opened for payment-service",
    ],
}

_SEVERITY_POP: list[tuple[str, int]] = (
    [("INFO", 9)] * 75 + [("WARN", 13)] * 20 + [("ERROR", 17)] * 5
)

# ---------------------------------------------------------------------------
# Column definitions
# ---------------------------------------------------------------------------

_TRACE_COLUMNS = [
    "Timestamp", "TraceId", "SpanId", "ParentSpanId", "TraceState",
    "SpanName", "SpanKind", "ServiceName", "ResourceAttributes",
    "ScopeName", "ScopeVersion", "SpanAttributes",
    "Duration", "StatusCode", "StatusMessage",
]

_LOG_COLUMNS = [
    "Timestamp", "TraceId", "SpanId", "TraceFlags",
    "SeverityText", "SeverityNumber", "ServiceName", "Body",
    "ResourceSchemaUrl", "ResourceAttributes",
    "ScopeSchemaUrl", "ScopeName", "ScopeVersion",
    "ScopeAttributes", "LogAttributes",
]

_RESOURCE_ATTRS = {"service.version": "1.0.0", "deployment.environment": "production"}
_SCOPE_NAME = "io.opentelemetry.api.trace"
_SCOPE_VERSION = "1.0.0"


# ---------------------------------------------------------------------------
# Data builders
# ---------------------------------------------------------------------------

def _hex_id(n: int) -> str:
    return "".join(random.choices("0123456789abcdef", k=n))


def _build_trace_rows(now: datetime) -> list[list]:
    trace_id = _hex_id(32)
    is_error = random.random() < 0.05

    # Root span (api-gateway)
    root_span_id = _hex_id(16)
    root_op, root_kind = random.choice(_SERVICE_OPS["api-gateway"])
    root_duration_ns = random.randint(80_000_000, 1_500_000_000)
    root_status = "STATUS_CODE_ERROR" if is_error else "STATUS_CODE_OK"
    root_msg = "Internal Server Error" if is_error else ""

    rows: list[list] = [[
        now, trace_id, root_span_id, "", "",
        root_op, root_kind, "api-gateway",
        _RESOURCE_ATTRS, _SCOPE_NAME, _SCOPE_VERSION,
        {"http.method": root_op.split()[1] if root_op.startswith("HTTP") else ""},
        root_duration_ns, root_status, root_msg,
    ]]

    # Child spans from downstream services
    child_services = random.sample(
        [s for s in _SERVICES if s != "api-gateway"],
        k=random.randint(1, 3),
    )
    for svc in child_services:
        child_op, child_kind = random.choice(_SERVICE_OPS[svc])
        child_duration_ns = random.randint(5_000_000, 400_000_000)
        child_error = is_error and random.random() < 0.5
        child_status = "STATUS_CODE_ERROR" if child_error else "STATUS_CODE_OK"
        rows.append([
            now, trace_id, _hex_id(16), root_span_id, "",
            child_op, child_kind, svc,
            _RESOURCE_ATTRS, _SCOPE_NAME, _SCOPE_VERSION,
            {},
            child_duration_ns, child_status,
            "Downstream error" if child_error else "",
        ])

    return rows


def _build_log_rows(now: datetime, batch_size: int) -> list[list]:
    rows: list[list] = []
    for _ in range(batch_size):
        svc = random.choice(_SERVICES)
        sev_text, sev_num = random.choice(_SEVERITY_POP)
        body = random.choice(_LOG_BODIES[sev_text])
        rows.append([
            now, "", "", 0,
            sev_text, sev_num, svc, body,
            "",
            _RESOURCE_ATTRS,
            "", _SCOPE_NAME, _SCOPE_VERSION,
            {}, {},
        ])
    return rows


# ---------------------------------------------------------------------------
# ClickHouse helpers
# ---------------------------------------------------------------------------

def _ensure_tables(client: clickhouse_connect.driver.Client) -> None:
    client.command("""
        CREATE TABLE IF NOT EXISTS default.otel_logs
        (
            Timestamp          DateTime64(9) CODEC(Delta, ZSTD(1)),
            TraceId            String CODEC(ZSTD(1)),
            SpanId             String CODEC(ZSTD(1)),
            TraceFlags         UInt32,
            SeverityText       LowCardinality(String) CODEC(ZSTD(1)),
            SeverityNumber     UInt8,
            ServiceName        LowCardinality(String) CODEC(ZSTD(1)),
            Body               String CODEC(ZSTD(1)),
            ResourceSchemaUrl  String CODEC(ZSTD(1)),
            ResourceAttributes Map(LowCardinality(String), String) CODEC(ZSTD(1)),
            ScopeSchemaUrl     String CODEC(ZSTD(1)),
            ScopeName          String CODEC(ZSTD(1)),
            ScopeVersion       String CODEC(ZSTD(1)),
            ScopeAttributes    Map(LowCardinality(String), String) CODEC(ZSTD(1)),
            LogAttributes      Map(LowCardinality(String), String) CODEC(ZSTD(1))
        )
        ENGINE = MergeTree
        PARTITION BY toDate(Timestamp)
        ORDER BY (ServiceName, SeverityText, toUnixTimestamp(Timestamp), TraceId)
    """)

    client.command("""
        CREATE TABLE IF NOT EXISTS default.otel_traces
        (
            Timestamp          DateTime64(9) CODEC(Delta, ZSTD(1)),
            TraceId            String CODEC(ZSTD(1)),
            SpanId             String CODEC(ZSTD(1)),
            ParentSpanId       String CODEC(ZSTD(1)),
            TraceState         String CODEC(ZSTD(1)),
            SpanName           LowCardinality(String) CODEC(ZSTD(1)),
            SpanKind           LowCardinality(String) CODEC(ZSTD(1)),
            ServiceName        LowCardinality(String) CODEC(ZSTD(1)),
            ResourceAttributes Map(LowCardinality(String), String) CODEC(ZSTD(1)),
            ScopeName          String CODEC(ZSTD(1)),
            ScopeVersion       String CODEC(ZSTD(1)),
            SpanAttributes     Map(LowCardinality(String), String) CODEC(ZSTD(1)),
            Duration           UInt64 CODEC(ZSTD(1)),
            StatusCode         LowCardinality(String) CODEC(ZSTD(1)),
            StatusMessage      String CODEC(ZSTD(1)),
            `Events.Timestamp` Array(DateTime64(9)) CODEC(ZSTD(1)),
            `Events.Name`      Array(LowCardinality(String)) CODEC(ZSTD(1)),
            `Events.Attributes` Array(Map(LowCardinality(String), String)) CODEC(ZSTD(1)),
            `Links.TraceId`    Array(String) CODEC(ZSTD(1)),
            `Links.SpanId`     Array(String) CODEC(ZSTD(1)),
            `Links.TraceState` Array(String) CODEC(ZSTD(1)),
            `Links.Attributes` Array(Map(LowCardinality(String), String)) CODEC(ZSTD(1))
        )
        ENGINE = MergeTree
        PARTITION BY toDate(Timestamp)
        ORDER BY (ServiceName, SpanName, toUnixTimestamp(Timestamp), TraceId, SpanId)
    """)

    client.command("""
        CREATE TABLE IF NOT EXISTS default.otel_traces_trace_id_ts
        (
            TraceId String CODEC(ZSTD(1)),
            Start   DateTime64(9) CODEC(Delta, ZSTD(1)),
            End     DateTime64(9) CODEC(Delta, ZSTD(1))
        )
        ENGINE = MergeTree
        ORDER BY (TraceId, toUnixTimestamp(Start))
    """)

    client.command("""
        CREATE MATERIALIZED VIEW IF NOT EXISTS default.otel_traces_trace_id_ts_mv
        TO default.otel_traces_trace_id_ts
        AS SELECT
            TraceId,
            Timestamp                                    AS Start,
            addNanoseconds(Timestamp, toInt64(Duration)) AS End
        FROM default.otel_traces
    """)


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Continuously generate and ingest synthetic OTel traces and logs."
    )
    parser.add_argument("--interval", type=float, default=1.0,
                        help="Seconds between writes (default: 1.0)")
    parser.add_argument("--batch-size", type=int, default=5,
                        help="Log rows per iteration (default: 5)")
    parser.add_argument("--traces-per-batch", type=int, default=3,
                        help="Traces (multi-span groups) per iteration (default: 3)")
    parser.add_argument("--seed", type=int, default=None,
                        help="Optional random seed for reproducible output")
    return parser.parse_args()


def main() -> int:
    args = parse_args()

    if args.batch_size < 1:
        print("--batch-size must be >= 1", file=sys.stderr)
        return 2
    if args.traces_per_batch < 1:
        print("--traces-per-batch must be >= 1", file=sys.stderr)
        return 2
    if args.interval <= 0:
        print("--interval must be > 0", file=sys.stderr)
        return 2

    if args.seed is not None:
        random.seed(args.seed)

    try:
        client = clickhouse_connect.get_client(
            host=settings.clickhouse_host,
            port=settings.clickhouse_port,
            username=settings.clickhouse_username,
            password=settings.clickhouse_password,
            database=settings.clickhouse_database,
        )
        client.command("SELECT 1")
    except Exception as exc:
        print(
            "Failed to connect to ClickHouse. "
            "Check TS_CLICKHOUSE_* settings and container status.\n"
            f"Error: {exc}",
            file=sys.stderr,
        )
        return 1

    _ensure_tables(client)

    stop = False

    def _request_stop(_: int, __) -> None:
        nonlocal stop
        stop = True

    signal.signal(signal.SIGINT, _request_stop)
    signal.signal(signal.SIGTERM, _request_stop)

    total_traces = 0
    total_logs = 0
    print(
        "Starting OTel generator "
        f"(interval={args.interval}s, batch_size={args.batch_size}, "
        f"traces_per_batch={args.traces_per_batch})."
    )

    while not stop:
        now = datetime.now(timezone.utc)

        # Traces
        trace_rows: list[list] = []
        for _ in range(args.traces_per_batch):
            trace_rows.extend(_build_trace_rows(now))
        client.insert("otel_traces", trace_rows, column_names=_TRACE_COLUMNS)
        total_traces += len(trace_rows)

        # Logs
        log_rows = _build_log_rows(now, args.batch_size)
        client.insert("otel_logs", log_rows, column_names=_LOG_COLUMNS)
        total_logs += len(log_rows)

        print(
            f"{now.isoformat()} "
            f"spans={len(trace_rows)} total_spans={total_traces} "
            f"logs={len(log_rows)} total_logs={total_logs}",
            flush=True,
        )
        time.sleep(args.interval)

    print("OTel generator stopped.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
