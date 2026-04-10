"""ClickHouse-backed implementation of the storage interface."""

from __future__ import annotations

import json
from datetime import datetime
from typing import Any

import clickhouse_connect

from time_series_app.config import settings
from time_series_app.models import TimeSeriesPoint
from time_series_app.storage.base import TimeSeriesBackend


class ClickHouseBackend(TimeSeriesBackend):
    """Stores and queries time-series data in ClickHouse."""

    def __init__(self) -> None:
        self._client = clickhouse_connect.get_client(
            host=settings.clickhouse_host,
            port=settings.clickhouse_port,
            username=settings.clickhouse_username,
            password=settings.clickhouse_password,
            database=settings.clickhouse_database,
        )
        self._table = settings.clickhouse_table
        self._ensure_table()

    def _ensure_table(self) -> None:
        self._client.command(
            f"""
            CREATE TABLE IF NOT EXISTS {self._table}
            (
                measurement String,
                timestamp DateTime64(3),
                tags String,
                fields String
            )
            ENGINE = MergeTree
            ORDER BY (measurement, timestamp)
            """
        )

    def ping(self) -> bool:
        try:
            self._client.command("SELECT 1")
            return True
        except Exception:
            return False

    def write_points(self, points: list[TimeSeriesPoint]) -> int:
        rows = [
            [
                p.measurement,
                p.timestamp,
                json.dumps(p.tags, separators=(",", ":")),
                json.dumps(p.fields, separators=(",", ":"), default=str),
            ]
            for p in points
        ]
        if not rows:
            return 0

        self._client.insert(
            self._table,
            rows,
            column_names=["measurement", "timestamp", "tags", "fields"],
        )
        return len(rows)

    def query_points(
        self,
        measurement: str,
        start: datetime | None = None,
        end: datetime | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        conditions = ["measurement = %(measurement)s"]
        params: dict[str, Any] = {"measurement": measurement, "limit": limit}

        if start is not None:
            conditions.append("timestamp >= %(start)s")
            params["start"] = start
        if end is not None:
            conditions.append("timestamp <= %(end)s")
            params["end"] = end

        where_clause = " AND ".join(conditions)
        query = (
            f"SELECT measurement, timestamp, tags, fields "
            f"FROM {self._table} "
            f"WHERE {where_clause} "
            f"ORDER BY timestamp DESC "
            f"LIMIT %(limit)s"
        )
        result = self._client.query(query, parameters=params)

        records: list[dict[str, Any]] = []
        for measurement_value, ts, tags_raw, fields_raw in result.result_rows:
            records.append(
                {
                    "measurement": measurement_value,
                    "timestamp": ts,
                    "tags": json.loads(tags_raw) if tags_raw else {},
                    "fields": json.loads(fields_raw) if fields_raw else {},
                }
            )
        return records
