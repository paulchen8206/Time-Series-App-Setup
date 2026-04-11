# Time Series Data Pipeline Application (Python + Spark + ClickHouse/InfluxDB + Grafana)

A starter backend project for end-to-end time-series data pipeline application.

## Architecture

```mermaid
graph TD
    %% ── Tier 1: entry points & raw data producers ──────────────────────────
    subgraph Clients
        A[curl / HTTP client]
    end

    subgraph App["Source System Layer"]
        subgraph Generator["Container: data-generator"]
            G1[generate_time_series.py]
            G2[generate_appointments.py]
            G3[generate_streaming_logs.py]
            G4[generate_amazon_delivery_iot.py]
          G5[generate_otel.py]
        end
    end

    %% ── Tier 2: API serving & object staging ────────────────────────────────
    subgraph APILayer["Time Series API Layer"]
        subgraph API["FastAPI  (port 8000)"]
            C[POST /points]
            D[GET /series/:measurement]
            E[GET /health]
        end
    end

    subgraph ObjectStore["Object Storage"]
        M[(MinIO\nport 9100 API / 9101 Console)]
    end

    %% ── Tier 3: stream processing & pluggable storage adapters ──────────────
    subgraph Transform["Transformation Layer"]
        subgraph StreamIngest["Container: spark-streaming"]
          S1[Spark Structured Streaming]
        end
    end

    subgraph Storage["Storage Layer  (pluggable via TS_BACKEND)"]
        F[ClickHouseBackend]
        I[InfluxBackend]
    end

    %% ── Tier 4: databases ───────────────────────────────────────────────────
    subgraph Databases["Databases  (Docker)"]
        H[(ClickHouse\nport 8123 / 9000)]
        K[(InfluxDB\nport 8086)]
    end

    %% ── Tier 5: observability ───────────────────────────────────────────────
    subgraph Observability["Observability Layer"]
        J[Grafana\nport 3000]
    end

    %% ── Invisible links to pin same-tier items side by side ─────────────────
    A ~~~ G1
    C ~~~ M
    S1 ~~~ F

    %% ── Data-flow edges ─────────────────────────────────────────────────────
    A -->|write / read| C
    A -->|write / read| D
    A -->|write / read| E

    C --> F
    D --> F
    E --> F
    C --> I
    D --> I
    E --> I

    G1 -->|direct insert| H
    G2 -->|direct insert| H
    G3 -->|JSON object logs| M
    G4 -->|direct insert| H
  G5 -->|direct insert| H

    S1 -->|read stream| M
    S1 -->|transform + sink| H

    F -->|HTTP| H
    I -->|HTTP| K
    J -->|ClickHouse datasource\nHTTP port 8123| H
```

## Data Flow

```mermaid
flowchart LR
    %% ── Sources ─────────────────────────────────────────────────────────────
    HTTP["HTTP Client\n(curl / app)"]
    GT["generate_time_series.py"]
    GA["generate_appointments.py"]
    GSL["generate_streaming_logs.py"]
    GIOT["generate_amazon_delivery_iot.py"]
  GOTEL["generate_otel.py"]

    %% ── Staging ─────────────────────────────────────────────────────────────
    MINIO[("MinIO\nObject Storage")]

    %% ── Processing ──────────────────────────────────────────────────────────
    SPARK["Spark Structured Streaming"]
    FASTAPI["FastAPI\n:8000"]
    CHBACK["ClickHouseBackend"]

    %% ── Sink ─────────────────────────────────────────────────────────────────
    TS_TBL[("time_series_points")]
    AP_TBL[("appointments")]
    SL_TBL[("streaming_app_logs")]
    IOT_TBL[("amazon_delivery_iot")]
  OTEL_TBL[("otel_traces\notel_logs")]

    %% ── Observability ────────────────────────────────────────────────────────
    GRAFANA["Grafana\n:3000"]

    %% ── Edges ────────────────────────────────────────────────────────────────
    GT     -->|"batch rows\ninfra metrics"| TS_TBL
    GA     -->|"batch rows\nbooking events"| AP_TBL
    GIOT   -->|"batch rows\nIoT telemetry"| IOT_TBL
  GOTEL  -->|"spans + logs\nOTel telemetry"| OTEL_TBL

    GSL    -->|"JSON log objects\nper batch"| MINIO
    MINIO  -->|"S3A stream read"| SPARK
    SPARK  -->|"parsed + typed rows\nHTTP JSONEachRow"| SL_TBL

    HTTP   -->|"POST /points\nGET /series/:m"| FASTAPI
    FASTAPI -->|"adapter call"| CHBACK
    CHBACK  -->|"HTTP :8123\nINSERT / SELECT"| TS_TBL

    TS_TBL  -->|"SQL query\nHTTP :8123"| GRAFANA
    AP_TBL  -->|"SQL query"| GRAFANA
    SL_TBL  -->|"SQL query"| GRAFANA
    IOT_TBL -->|"SQL query"| GRAFANA
  OTEL_TBL -->|"SQL query"| GRAFANA
```

## Stack

| Layer | Technology |
|-------|-----------|
| Time Series API | FastAPI (Python) |
| Source System | Python data generators |
| Transformation | Spark Structured Streaming |
| Storage adapter | ClickHouseBackend / InfluxBackend (pluggable) |
| Databases | ClickHouse 24.8, InfluxDB 2.7 (optional) |
| Object Storage | MinIO |
| Observability | Grafana 11.2 |

## Project Layout

```
src/time_series_app/
  main.py               API entrypoint
  storage/              pluggable backend adapters
scripts/
  bootstrap_clickhouse.sql   ClickHouse DDL
  generate_time_series.py    infrastructure metrics generator
  generate_appointments.py   booking events generator
  generate_streaming_logs.py Flink/Spark logs → MinIO
  generate_amazon_delivery_iot.py  IoT telemetry generator
  generate_otel.py                 OpenTelemetry traces & logs generator
  spark_minio_to_clickhouse.py     Spark streaming job
docker-compose.yml      full local platform
Dockerfile              fastapi + data-generator image
Dockerfile.spark        spark-streaming image
```

## Quick Start

### 1) Install dependencies

```bash
brew install uv        # macOS
uv sync --group dev
```

### 2) Start the full stack

```bash
docker compose up -d --build clickhouse minio fastapi data-generator spark-streaming grafana
```

| Container | URL | Credentials |
|-----------|-----|-------------|
| `ts-fastapi` | <http://127.0.0.1:8000> | — |
| `ts-minio` API | <http://localhost:9100> | `minioadmin` / `minioadmin` |
| `ts-minio` Console | <http://localhost:9101> | `minioadmin` / `minioadmin` |
| `ts-grafana` | <http://localhost:3000> | `admin` / `admin` |

`ts-data-generator` continuously writes to all four source tables. `ts-spark-streaming` reads MinIO log objects and sinks to `streaming_app_logs`.

`ts-data-generator` also runs `generate_otel.py`, which continuously writes synthetic OTel spans and logs to `otel_traces`, `otel_traces_trace_id_ts`, and `otel_logs`. This powers the built-in **Simple ClickHouse OTel Dashboard** shipped with the grafana-clickhouse-datasource plugin.

### 3) Start services individually (optional)

**ClickHouse:**

```bash
docker compose up -d clickhouse
# force-recreate if auth fails
docker compose rm -sf clickhouse && docker compose up -d clickhouse
# manual DDL bootstrap
cat scripts/bootstrap_clickhouse.sql | docker exec -i ts-clickhouse clickhouse-client --multiquery
```

**Grafana** (datasource + dashboard pre-provisioned):

```bash
docker compose up -d clickhouse grafana
```

Sign in at <http://localhost:3000> (`admin` / `admin`). The **ClickHouse** datasource and **Amazon Delivery IoT Starter** dashboard are provisioned automatically.

**InfluxDB** (optional profile):

```bash
docker compose --profile influx up -d influxdb
```

**DBeaver — ClickHouse connection:**

| Field | HTTP (recommended) | Native TCP |
|-------|--------------------|------------|
| Host | `localhost` | `localhost` |
| Port | `8123` | `9000` |
| Database | `default` | `default` |
| Username | `default` | `default` |
| Password | *(empty)* | *(empty)* |

```sql
SELECT currentUser(), currentDatabase(), version();
```

### 4) Local (non-container) runs

```bash
cp .env.example .env   # set TS_BACKEND=clickhouse or influxdb
uv run uvicorn app:app --reload
```

API docs: <http://127.0.0.1:8000/docs>

### 5) Run tests

```bash
uv run pytest
```

## Dependency Management

```bash
uv add <package>               # runtime dependency
uv add --group dev <package>   # dev dependency
uv lock                        # regenerate lockfile
```

## Full Shutdown / Reboot

```bash
docker compose down --remove-orphans   # full shutdown
docker compose up -d --build           # reboot
```

## Data Generators

All generators run automatically inside `ts-data-generator`. Use the commands below for standalone / manual runs.

### Time-Series — CPU / Infrastructure Metrics

Writes to `default.time_series_points`.

```bash
uv run python scripts/generate_time_series.py \
  --measurement cpu --interval 0.5 --batch-size 20 --hosts 10
```

| Option | Default | Description |
|--------|---------|-------------|
| `--measurement` | `cpu` | Measurement name |
| `--interval` | `1.0` | Seconds between writes |
| `--batch-size` | `5` | Rows per iteration |
| `--hosts` | `3` | Synthetic host count |
| `--region` | `us-east` | Region tag |

### Appointment Booking Events

Writes lifecycle events (`booked`, `cancelled`, `rescheduled`, `completed`, `no_show`) to `default.appointments`.

```bash
uv run python scripts/generate_appointments.py \
  --interval 0.5 --batch-size 20 --users 500
```

| Option | Default | Description |
|--------|---------|-------------|
| `--interval` | `1.0` | Seconds between writes |
| `--batch-size` | `5` | Events per iteration |
| `--users` | `200` | Synthetic user pool size |
| `--seed` | — | Seed for reproducible output |

**Schema** (`default.appointments`):

| Column | Type | Description |
|--------|------|-------------|
| `event_time` | `DateTime64(3)` | Event timestamp |
| `appointment_id` | `String` | UUID |
| `user_id` | `String` | Synthetic user |
| `status` | `LowCardinality(String)` | `booked` · `cancelled` · `rescheduled` · `completed` · `no_show` |
| `service` | `LowCardinality(String)` | `consultation` · `checkup` · `follow_up` · `vaccination` · `lab_test` |
| `provider` | `String` | Assigned provider |
| `location` | `LowCardinality(String)` | Clinic / branch / telehealth |
| `channel` | `LowCardinality(String)` | `web` · `mobile_app` · `phone` · `walk_in` |
| `scheduled_at` | `DateTime64(3)` | Scheduled time |
| `duration_min` | `UInt16` | Duration in minutes |
| `wait_days` | `Int16` | Days from booking to appointment |

```sql
SELECT status, service, count() AS cnt
FROM default.appointments
GROUP BY status, service
ORDER BY cnt DESC;
```

### Flink and Spark Application Logs

Writes JSON log objects to MinIO (`streaming-logs/streaming_app_logs/`). The Transformation layer (`ts-spark-streaming`) reads the objects via S3A and sinks parsed rows to `default.streaming_app_logs`.

```bash
uv run python scripts/generate_streaming_logs.py \
  --interval 0.5 --batch-size 20 --flink-jobs 6 --spark-apps 8 \
  --minio-endpoint http://localhost:9100 \
  --minio-access-key minioadmin --minio-secret-key minioadmin \
  --bucket streaming-logs --prefix streaming_app_logs
```

| Option | Default | Description |
|--------|---------|-------------|
| `--interval` | `1.0` | Seconds between writes |
| `--batch-size` | `10` | Log events per iteration |
| `--flink-jobs` | `4` | Synthetic Flink job count |
| `--spark-apps` | `4` | Synthetic Spark app count |
| `--region` | `us-east` | Region tag |
| `--minio-endpoint` | | MinIO endpoint URL |
| `--minio-access-key` | `minioadmin` | MinIO access key |
| `--minio-secret-key` | `minioadmin` | MinIO secret key |
| `--bucket` | `streaming-logs` | Target bucket |
| `--prefix` | `streaming_app_logs` | Key prefix |
| `--seed` | — | Seed for reproducible output |

```sql
-- Flink log level distribution
SELECT log_level, count() AS cnt
FROM default.streaming_app_logs
WHERE source = 'flink'
GROUP BY log_level ORDER BY cnt DESC;

-- Spark average job duration
SELECT status, avg(duration_ms) AS avg_ms
FROM default.streaming_app_logs
WHERE source = 'spark'
GROUP BY status ORDER BY avg_ms DESC;
```

### Amazon Freight Delivery IoT

Writes fleet telemetry and delivery lifecycle events to `default.amazon_delivery_iot`.

```bash
uv run python scripts/generate_amazon_delivery_iot.py \
  --interval 0.5 --batch-size 20 --deliveries 1000 \
  --vehicles 300 --drivers 400 --routes 180
```

| Option | Default | Description |
|--------|---------|-------------|
| `--interval` | `1.0` | Seconds between writes |
| `--batch-size` | `8` | Rows per iteration |
| `--deliveries` | `300` | Synthetic delivery IDs |
| `--vehicles` | `120` | Fleet vehicle count |
| `--drivers` | `160` | Synthetic driver count |
| `--routes` | `60` | Synthetic route count |
| `--region` | `us-east` | Region tag |
| `--seed` | — | Seed for reproducible output |

```sql
SELECT status, avg(eta_minutes) AS avg_eta, avg(delay_minutes) AS avg_delay, count() AS events
FROM default.amazon_delivery_iot
GROUP BY status
ORDER BY events DESC;

### OpenTelemetry Traces and Logs

Writes synthetic distributed traces (multi-span) and structured logs to `default.otel_traces`, `default.otel_traces_trace_id_ts` (via materialized view), and `default.otel_logs`. Powers the **Simple ClickHouse OTel Dashboard** available at <http://localhost:3000>.

```bash
uv run python scripts/generate_otel.py \
  --interval 0.5 --batch-size 10 --traces-per-batch 5
```

| Option | Default | Description |
|--------|---------|-------------|
| `--interval` | `1.0` | Seconds between writes |
| `--batch-size` | `5` | Log rows per iteration |
| `--traces-per-batch` | `3` | Trace groups (root + children) per iteration |
| `--seed` | — | Seed for reproducible output |

**Services simulated:** `api-gateway`, `order-service`, `delivery-service`, `inventory-service`, `notification-service`, `payment-service`

**Schema** (`default.otel_traces`):

| Column | Type | Description |
|--------|------|-------------|
| `Timestamp` | `DateTime64(9)` | Span start time |
| `TraceId` | `String` | 32-hex trace identifier |
| `SpanId` | `String` | 16-hex span identifier |
| `ParentSpanId` | `String` | Parent span (empty for root) |
| `SpanName` | `LowCardinality(String)` | Operation name |
| `SpanKind` | `LowCardinality(String)` | `SERVER` · `INTERNAL` · `CLIENT` |
| `ServiceName` | `LowCardinality(String)` | Emitting service |
| `Duration` | `UInt64` | Span duration in nanoseconds |
| `StatusCode` | `LowCardinality(String)` | `STATUS_CODE_OK` · `STATUS_CODE_ERROR` |
| `ResourceAttributes` | `Map(String, String)` | Service-level resource tags |
| `SpanAttributes` | `Map(String, String)` | Span-level attributes |

**Schema** (`default.otel_logs`):

| Column | Type | Description |
|--------|------|-------------|
| `Timestamp` | `DateTime64(9)` | Log emission time |
| `SeverityText` | `LowCardinality(String)` | `INFO` · `WARN` · `ERROR` |
| `SeverityNumber` | `UInt8` | Numeric severity level |
| `ServiceName` | `LowCardinality(String)` | Emitting service |
| `Body` | `String` | Log message |
| `ResourceAttributes` | `Map(String, String)` | Service-level resource tags |

```sql
-- Trace volume by service
SELECT ServiceName, count() AS spans
FROM default.otel_traces
GROUP BY ServiceName ORDER BY spans DESC;

-- p99 latency per service (ms)
SELECT ServiceName, quantile(0.99)(Duration) / 1e6 AS p99_ms
FROM default.otel_traces
GROUP BY ServiceName ORDER BY p99_ms DESC;

-- Error rate by service
SELECT ServiceName,
       countIf(StatusCode = 'STATUS_CODE_ERROR') AS errors,
       count() AS total,
       round(errors / total * 100, 2) AS error_pct
FROM default.otel_traces
GROUP BY ServiceName ORDER BY error_pct DESC;

-- Recent log errors
SELECT Timestamp, ServiceName, Body
FROM default.otel_logs
WHERE SeverityText = 'ERROR'
ORDER BY Timestamp DESC LIMIT 20;
```
```

## API Reference

**Write points:**

```bash
curl -X POST http://127.0.0.1:8000/points \
  -H "Content-Type: application/json" \
  -d '[{"measurement":"cpu","timestamp":"2026-04-09T10:00:00Z","tags":{"host":"web-01","region":"us-east"},"fields":{"usage":72.1,"cores":8}}]'
```

**Read points:**

```bash
curl "http://127.0.0.1:8000/series/cpu?limit=50"
```

## Notes

- ClickHouse tables are created automatically at generator startup and via `scripts/bootstrap_clickhouse.sql`.
- InfluxDB token / org in `docker-compose.yml` match `.env.example` defaults.
- For production: add authentication, schema validation, and data retention policies.
