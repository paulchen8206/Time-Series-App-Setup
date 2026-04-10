"""FastAPI application entrypoint and HTTP route definitions."""

from datetime import datetime
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Query

from time_series_app.models import QueryResponse, TimeSeriesPoint, WriteResponse
from time_series_app.storage.base import TimeSeriesBackend
from time_series_app.storage.factory import get_backend

_backend: TimeSeriesBackend | None = None
_backend_error: str | None = None


@asynccontextmanager
async def lifespan(_: FastAPI):
    """Initialize backend state once on application startup."""
    global _backend, _backend_error
    try:
        _backend = get_backend()
        _backend_error = None
    except Exception as exc:
        _backend = None
        _backend_error = str(exc)
    yield


app = FastAPI(title="Time Series App", version="0.1.0", lifespan=lifespan)


@app.get("/")
def root() -> dict[str, str]:
    """Return basic API navigation endpoints."""
    return {
        "message": "Time Series App API",
        "docs": "/docs",
        "health": "/health",
        "write": "/points",
        "read": "/series/{measurement}",
    }


@app.get("/health")
def health() -> dict[str, bool | str]:
    """Report backend readiness and reachability."""
    if _backend is None:
        return {
            "ok": False,
            "reason": _backend_error or "backend_not_initialized",
        }
    return {"ok": _backend.ping()}


@app.post("/points", response_model=WriteResponse)
def ingest_points(points: list[TimeSeriesPoint]) -> WriteResponse:
    """Ingest one or more time-series points."""
    if _backend is None:
        raise HTTPException(
            status_code=503,
            detail=_backend_error or "Backend unavailable",
        )
    inserted = _backend.write_points(points)
    return WriteResponse(inserted=inserted)


@app.get("/series/{measurement}", response_model=QueryResponse)
def read_series(
    measurement: str,
    start: datetime | None = Query(default=None),
    end: datetime | None = Query(default=None),
    limit: int = Query(default=100, ge=1, le=10000),
) -> QueryResponse:
    """Query points for a measurement with optional time bounds."""
    if _backend is None:
        raise HTTPException(
            status_code=503,
            detail=_backend_error or "Backend unavailable",
        )

    data = _backend.query_points(
        measurement=measurement,
        start=start,
        end=end,
        limit=limit,
    )
    return QueryResponse(measurement=measurement, count=len(data), data=data)
