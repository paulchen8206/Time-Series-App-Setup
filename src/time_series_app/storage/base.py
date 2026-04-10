"""Abstract interface for time-series storage backends."""

from __future__ import annotations

from abc import ABC, abstractmethod
from datetime import datetime
from typing import Any

from time_series_app.models import TimeSeriesPoint


class TimeSeriesBackend(ABC):
    """Defines the required operations for all storage backends."""

    @abstractmethod
    def ping(self) -> bool:
        ...

    @abstractmethod
    def write_points(self, points: list[TimeSeriesPoint]) -> int:
        ...

    @abstractmethod
    def query_points(
        self,
        measurement: str,
        start: datetime | None = None,
        end: datetime | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        ...
