"""InfluxDB-backed implementation of the storage interface."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from influxdb_client import InfluxDBClient, Point, WritePrecision
from influxdb_client.client.write_api import SYNCHRONOUS

from time_series_app.config import settings
from time_series_app.models import TimeSeriesPoint
from time_series_app.storage.base import TimeSeriesBackend


class InfluxBackend(TimeSeriesBackend):
    """Stores and queries time-series data in InfluxDB."""

    def __init__(self) -> None:
        self._client = InfluxDBClient(
            url=settings.influxdb_url,
            token=settings.influxdb_token,
            org=settings.influxdb_org,
        )
        self._bucket = settings.influxdb_bucket
        self._org = settings.influxdb_org
        self._write_api = self._client.write_api(write_options=SYNCHRONOUS)
        self._query_api = self._client.query_api()

    def ping(self) -> bool:
        try:
            return bool(self._client.ping())
        except Exception:
            return False

    def write_points(self, points: list[TimeSeriesPoint]) -> int:
        payload: list[Point] = []
        for p in points:
            point = Point(p.measurement)
            for tag_key, tag_value in p.tags.items():
                point = point.tag(tag_key, tag_value)
            for field_key, field_value in p.fields.items():
                point = point.field(field_key, field_value)
            point = point.time(p.timestamp, WritePrecision.MS)
            payload.append(point)

        if not payload:
            return 0

        self._write_api.write(bucket=self._bucket, org=self._org, record=payload)
        return len(payload)

    def query_points(
        self,
        measurement: str,
        start: datetime | None = None,
        end: datetime | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        start_flux = (
            start.astimezone(timezone.utc).isoformat() if start else "-24h"
        )
        stop_flux = end.astimezone(timezone.utc).isoformat() if end else "now()"

        flux = f'''
from(bucket: "{self._bucket}")
  |> range(start: {start_flux}, stop: {stop_flux})
  |> filter(fn: (r) => r._measurement == "{measurement}")
  |> pivot(rowKey:["_time"], columnKey: ["_field"], valueColumn: "_value")
  |> sort(columns: ["_time"], desc: true)
  |> limit(n: {limit})
'''
        tables = self._query_api.query(flux, org=self._org)

        records: list[dict[str, Any]] = []
        for table in tables:
            for record in table.records:
                values = dict(record.values)
                values.pop("result", None)
                values.pop("table", None)
                records.append(
                    {
                        "measurement": values.get("_measurement", measurement),
                        "timestamp": values.get("_time"),
                        "tags": {
                            k: v
                            for k, v in values.items()
                            if isinstance(v, str) and k not in {"_measurement"}
                        },
                        "fields": {
                            k: v
                            for k, v in values.items()
                            if k
                            not in {
                                "_start",
                                "_stop",
                                "_time",
                                "_measurement",
                            }
                            and not isinstance(v, str)
                        },
                    }
                )
        return records
