# Time Series App (Python + ClickHouse/InfluxDB)

A starter backend project for time-series ingestion and querying.

## Architecture

```mermaid
graph TD
    subgraph Clients
        A[curl / HTTP client]
        B[Data Generator\nscripts/generate_time_series.py]
    end

    subgraph API["FastAPI  (port 8000)"]
        C[POST /points]
        D[GET /series/:measurement]
        E[GET /health]
    end

    subgraph Storage["Storage Layer  (pluggable via TS_BACKEND)"]
        F[ClickHouseBackend]
        G[InfluxBackend]
    end

    subgraph Databases["Databases  (Docker)"]
        H[(ClickHouse\nport 8123 / 9000)]
        I[(InfluxDB\nport 8086)]
    end

    subgraph Observability
        J[Grafana\nport 3000]
    end

    A -->|write / read| C & D & E
    B -->|POST /points| C
    C --> F
    C --> G
    D --> F
    D --> G
    E --> F
    E --> G
    F -->|HTTP| H
    G -->|HTTP| I
    J -->|ClickHouse datasource\nHTTP port 8123| H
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

### 2) Start your database backend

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

### 3) Configure environment

```bash
cp .env.example .env
```

Set `TS_BACKEND=clickhouse` or `TS_BACKEND=influxdb` in `.env`.

### 4) Run the API

```bash
uv run uvicorn app:app --reload
```

API docs: <http://127.0.0.1:8000/docs>

### 5) Run tests

```bash
uv run pytest
```

## Dependency Management

- Add a dependency: `uv add <package>`
- Add a dev dependency: `uv add --group dev <package>`
- Update lockfile: `uv lock`

## Continuous Data Generator

Use the bundled script to generate synthetic points and continuously write them to the configured backend:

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

- ClickHouse table is auto-created on app startup.
- InfluxDB bucket and token in docker-compose align with `.env.example` defaults.
- This is a starter project; add auth, richer schema validation, and retention policies for production.
