# Time Series App (Python + ClickHouse/InfluxDB)

A starter backend project for time-series ingestion and querying.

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

    %% ── Observability ────────────────────────────────────────────────────────
    GRAFANA["Grafana\n:3000"]

    %% ── Edges ────────────────────────────────────────────────────────────────
    GT     -->|"batch rows\ninfra metrics"| TS_TBL
    GA     -->|"batch rows\nbooking events"| AP_TBL
    GIOT   -->|"batch rows\nIoT telemetry"| IOT_TBL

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
```

## Stack

- Python + FastAPI app
- Backend pluggable via env var:
  - ClickHouse (default)
  - InfluxDB (optional)

## Project Layout

- `src/time_series_app/main.py` API entrypoint
- `src/time_series_app/storage/` backend adapters
- `docker-compose.yml` local DB services
- `Dockerfile` image for `fastapi` (Time Series API Layer) and `data-generator` (Source System Layer) services
- `Dockerfile.spark` image for the `spark-streaming` Transformation layer service
- `scripts/bootstrap_clickhouse.sql` ClickHouse DDL for all source tables
- `.env.example` environment template

## Quick Start

### 1) Install dependencies with uv

Install `uv` (macOS):

```bash
brew install uv
```

Then create the project environment and install dependencies:

```bash
uv sync --group dev
```

### 2) Start the containerized stack (recommended)

Start everything (ClickHouse, MinIO, Time Series API Layer FastAPI, Source System layer generators, Transformation layer Spark ingestion, Grafana):

```bash
docker compose up -d --build clickhouse minio fastapi data-generator spark-streaming grafana
```

This starts:

- `ts-fastapi` (Time Series API Layer) on <http://127.0.0.1:8000>
- `ts-minio` object store:
  - API: <http://localhost:9100>
  - Console: <http://localhost:9101>
  - Username: `minioadmin`
  - Password: `minioadmin`
- `ts-data-generator` (Source System layer) to continuously generate all ClickHouse source data:
  - infrastructure metrics (`time_series_points`)
  - appointments (`appointments`)
  - streaming logs to MinIO bucket `streaming-logs` (`streaming_app_logs/` prefix)
  - Amazon freight IoT (`amazon_delivery_iot`)
- `ts-spark-streaming` (Transformation layer) to ingest MinIO log stream, transform, and sink into `default.streaming_app_logs`
- `ts-grafana` on <http://localhost:3000>

### 3) Optional: start services individually

ClickHouse (default):

```bash
docker compose up -d clickhouse
# If auth fails for default user, recreate the ClickHouse container:
docker compose rm -sf clickhouse && docker compose up -d clickhouse
# If you need to manually create the table, use:
cat scripts/bootstrap_clickhouse.sql | docker exec -i ts-clickhouse clickhouse-client --multiquery
```

Grafana (with ClickHouse datasource preconfigured):

```bash
docker compose up -d clickhouse grafana
```

Open Grafana at <http://localhost:3000> and sign in with:

- Username: `admin`
- Password: `admin`

The ClickHouse datasource is automatically provisioned as `ClickHouse`.
The starter dashboard is also provisioned automatically:

- `Amazon Delivery IoT Starter`
- URL: <http://localhost:3000/d/amazon-delivery-iot-starter/amazon-delivery-iot-starter>

> **Note:**
> If you see a stray `default` line at the top of your `scripts/bootstrap_clickhouse.sql`, delete it. The file should start with:
>
> ```sql
> CREATE TABLE IF NOT EXISTS default.time_series_points (...)
> ```

InfluxDB:

```bash
docker compose --profile influx up -d influxdb
```

Optional: connect with DBeaver to view ClickHouse data.

HTTP driver (recommended):

- Host: `localhost`
- Port: `8123`
- Database: `default`
- Username: `default`
- Password: *(empty)*

Native driver (TCP):

- Host: `localhost`
- Port: `9000`
- Database: `default`
- Username: `default`
- Password: *(empty)*

Quick validation query in DBeaver SQL editor:

```sql
SELECT currentUser(), currentDatabase(), version();
```

### 4) Configure environment (for local, non-container runs)

```bash
cp .env.example .env
```

Set `TS_BACKEND=clickhouse` or `TS_BACKEND=influxdb` in `.env`.

### 5) Run the API locally

```bash
uv run uvicorn app:app --reload
```

API docs: <http://127.0.0.1:8000/docs>

### 6) Run tests

```bash
uv run pytest
```

## Dependency Management

- Add a dependency: `uv add <package>`
- Add a dev dependency: `uv add --group dev <package>`
- Update lockfile: `uv lock`

## Full Shutdown / Reboot

Full shutdown:

```bash
docker compose down --remove-orphans
```

Reboot full stack:

```bash
docker compose up -d --build
```

## Continuous Data Generators

When running with `docker compose up ... data-generator`, all generators below are already running continuously in the `ts-data-generator` container.
Use the commands in this section when you want to run a specific generator manually.

### Time-Series (CPU / infrastructure metrics)

Writes synthetic infrastructure metrics to `default.time_series_points`:

```bash
uv run python scripts/generate_time_series.py
```

Useful options:

- `--measurement cpu`
- `--interval 1.0`
- `--batch-size 5`
- `--hosts 3`
- `--region us-east`

Example:

```bash
uv run python scripts/generate_time_series.py --measurement cpu --interval 0.5 --batch-size 20 --hosts 10
```

### Appointment Booking Events

Mimics an online appointment booking application. Writes lifecycle events
(`booked`, `cancelled`, `rescheduled`, `completed`, `no_show`) to the
dedicated `default.appointments` table in ClickHouse.

Bootstrap the table first (if not auto-created by the script):

```bash
cat scripts/bootstrap_clickhouse.sql | docker exec -i ts-clickhouse clickhouse-client --multiquery
```

Then run the generator:

```bash
uv run python scripts/generate_appointments.py
```

Useful options:

- `--interval 1.0` — seconds between writes
- `--batch-size 5` — events per iteration
- `--users 200` — size of the synthetic user pool
- `--seed 42` — optional seed for reproducible output

Example (high-throughput):

```bash
uv run python scripts/generate_appointments.py --interval 0.5 --batch-size 20 --users 500
```

### Flink and Spark Application Logs

Generates synthetic application logs for streaming jobs and writes JSON files
to MinIO object storage (`streaming-logs/streaming_app_logs/...`). Spark
Structured Streaming in the Transformation layer ingests those files and sinks transformed rows into the
dedicated `default.streaming_app_logs` ClickHouse table.

Run the generator:

```bash
uv run python scripts/generate_streaming_logs.py
```

Useful options:

- `--interval 1.0` - seconds between writes
- `--batch-size 10` - log events per iteration
- `--flink-jobs 4` - number of synthetic Flink jobs
- `--spark-apps 4` - number of synthetic Spark applications
- `--region us-east` - region tag
- `--minio-endpoint http://localhost:9100` - MinIO endpoint
- `--minio-access-key minioadmin` - MinIO access key
- `--minio-secret-key minioadmin` - MinIO secret key
- `--bucket streaming-logs` - MinIO bucket name
- `--prefix streaming_app_logs` - MinIO key prefix
- `--seed 42` - optional seed for reproducible output

Example:

```bash
uv run python scripts/generate_streaming_logs.py --interval 0.5 --batch-size 20 --flink-jobs 6 --spark-apps 8 --minio-endpoint http://localhost:9100 --minio-access-key minioadmin --minio-secret-key minioadmin --bucket streaming-logs --prefix streaming_app_logs
```

Example query for Flink logs:

```sql
SELECT
  log_level,
  count() AS cnt
FROM default.streaming_app_logs
WHERE source = 'flink'
GROUP BY log_level
ORDER BY cnt DESC;
```

Example query for Spark logs:

```sql
SELECT
  status,
  avg(duration_ms) AS avg_duration_ms
FROM default.streaming_app_logs
WHERE source = 'spark'
GROUP BY status
ORDER BY avg_duration_ms DESC;
```

### Amazon Freight Delivery IoT

Generates synthetic fleet telemetry and delivery lifecycle events and writes to
the dedicated `default.amazon_delivery_iot` table.

Run the generator:

```bash
uv run python scripts/generate_amazon_delivery_iot.py
```

Useful options:

- `--interval 1.0` - seconds between writes
- `--batch-size 8` - rows per iteration
- `--deliveries 300` - synthetic delivery IDs
- `--vehicles 120` - synthetic fleet vehicles
- `--drivers 160` - synthetic drivers
- `--routes 60` - synthetic route IDs
- `--region us-east` - region
- `--seed 42` - optional seed for reproducible output

Example:

```bash
uv run python scripts/generate_amazon_delivery_iot.py --interval 0.5 --batch-size 20 --deliveries 1000 --vehicles 300 --drivers 400 --routes 180
```

Example query:

```sql
SELECT status, avg(eta_minutes) AS avg_eta, avg(delay_minutes) AS avg_delay, count() AS events
FROM default.amazon_delivery_iot
GROUP BY status
ORDER BY events DESC;
```

**Appointments table schema** (`default.appointments`):

| Column | Type | Description |
| --- | --- | --- |
| `event_time` | `DateTime64(3)` | When the event was recorded |
| `appointment_id` | `String` | UUID for the booking |
| `user_id` | `String` | Synthetic user identifier |
| `status` | `LowCardinality(String)` | `booked` / `cancelled` / `rescheduled` / `completed` / `no_show` |
| `service` | `LowCardinality(String)` | `consultation` / `checkup` / `follow_up` / `vaccination` / `lab_test` |
| `provider` | `String` | Assigned provider name |
| `location` | `LowCardinality(String)` | Clinic / branch / telehealth |
| `channel` | `LowCardinality(String)` | `web` / `mobile_app` / `phone` / `walk_in` |
| `scheduled_at` | `DateTime64(3)` | When the appointment is scheduled for |
| `duration_min` | `UInt16` | Appointment duration in minutes |
| `wait_days` | `Int16` | Days from booking to appointment |

Example query in DBeaver or Grafana:

```sql
SELECT status, service, count() AS cnt
FROM default.appointments
GROUP BY status, service
ORDER BY cnt DESC;
```

## Example Requests

Write points:

```bash
curl -X POST "http://127.0.0.1:8000/points" \
  -H "Content-Type: application/json" \
  -d '[
    {
      "measurement": "cpu",
      "timestamp": "2026-04-09T10:00:00Z",
      "tags": {"host": "web-01", "region": "us-east"},
      "fields": {"usage": 72.1, "cores": 8}
    }
  ]'
```

Read points:

```bash
curl "http://127.0.0.1:8000/series/cpu?limit=50"
```

## Notes

- ClickHouse source tables are created via `scripts/bootstrap_clickhouse.sql` and generator startup checks.
- InfluxDB bucket and token in docker-compose align with `.env.example` defaults.
- This is a starter project; add auth, richer schema validation, and retention policies for production.
