from datetime import datetime
from typing import Any

from pydantic import BaseModel, Field


class TimeSeriesPoint(BaseModel):
    measurement: str
    timestamp: datetime
    tags: dict[str, str] = Field(default_factory=dict)
    fields: dict[str, Any] = Field(default_factory=dict)


class WriteResponse(BaseModel):
    inserted: int


class QueryResponse(BaseModel):
    measurement: str
    count: int
    data: list[dict[str, Any]]
