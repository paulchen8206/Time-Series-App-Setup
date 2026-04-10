"""Factory helpers for selecting the configured storage backend."""

from time_series_app.config import settings
from time_series_app.storage.base import TimeSeriesBackend
from time_series_app.storage.clickhouse_backend import ClickHouseBackend
from time_series_app.storage.influx_backend import InfluxBackend


def get_backend() -> TimeSeriesBackend:
    """Instantiate the backend configured by TS_BACKEND."""
    backend = settings.backend.strip().lower()
    if backend == "clickhouse":
        return ClickHouseBackend()
    if backend in {"influx", "influxdb"}:
        return InfluxBackend()
    raise ValueError(
        f"Unsupported TS_BACKEND='{settings.backend}'. Use 'clickhouse' or 'influxdb'."
    )
