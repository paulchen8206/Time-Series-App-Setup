#!/usr/bin/env python3
"""Generate synthetic time-series data and continuously ingest it."""

from __future__ import annotations

import argparse
import random
import signal
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

# Allow running from the repository root without requiring editable install.
ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from time_series_app.models import TimeSeriesPoint
from time_series_app.storage.factory import get_backend


def _clamp(value: float, min_value: float, max_value: float) -> float:
    return max(min_value, min(max_value, value))


def _build_points(
    measurement: str,
    hosts: list[str],
    region: str,
    batch_size: int,
    state: dict[str, dict[str, float]],
) -> list[TimeSeriesPoint]:
    now = datetime.now(timezone.utc)
    points: list[TimeSeriesPoint] = []

    for _ in range(batch_size):
        host = random.choice(hosts)
        host_state = state.setdefault(
            host,
            {
                "usage": random.uniform(25.0, 65.0),
                "temperature_c": random.uniform(40.0, 70.0),
                "memory_pct": random.uniform(20.0, 75.0),
            },
        )

        # Small random walk to make adjacent samples look realistic.
        host_state["usage"] = _clamp(host_state["usage"] + random.uniform(-4.0, 4.0), 0.0, 100.0)
        host_state["temperature_c"] = _clamp(
            host_state["temperature_c"] + random.uniform(-1.0, 1.0),
            20.0,
            95.0,
        )
        host_state["memory_pct"] = _clamp(
            host_state["memory_pct"] + random.uniform(-2.0, 2.0),
            0.0,
            100.0,
        )

        fields = {
            "usage": round(host_state["usage"], 2),
            "temperature_c": round(host_state["temperature_c"], 2),
            "memory_pct": round(host_state["memory_pct"], 2),
            "request_rate": int(max(0, random.gauss(120, 30))),
        }

        points.append(
            TimeSeriesPoint(
                measurement=measurement,
                timestamp=now,
                tags={"host": host, "region": region},
                fields=fields,
            )
        )

    return points


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Continuously generate and ingest synthetic time-series points."
    )
    parser.add_argument("--measurement", default="cpu", help="Measurement name")
    parser.add_argument(
        "--interval",
        type=float,
        default=1.0,
        help="Seconds between writes (default: 1.0)",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=5,
        help="Points written per iteration (default: 5)",
    )
    parser.add_argument(
        "--hosts",
        type=int,
        default=3,
        help="Number of synthetic hosts to emit (default: 3)",
    )
    parser.add_argument("--region", default="us-east", help="Region tag value")
    parser.add_argument(
        "--seed",
        type=int,
        default=None,
        help="Optional random seed for reproducible output",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()

    if args.batch_size < 1:
        print("--batch-size must be >= 1", file=sys.stderr)
        return 2
    if args.hosts < 1:
        print("--hosts must be >= 1", file=sys.stderr)
        return 2
    if args.interval <= 0:
        print("--interval must be > 0", file=sys.stderr)
        return 2

    if args.seed is not None:
        random.seed(args.seed)

    try:
        backend = get_backend()
    except Exception as exc:
        print(
            "Failed to initialize backend. "
            "Check TS_* settings, backend container status, and credentials.\n"
            f"Error: {exc}",
            file=sys.stderr,
        )
        return 1

    if not backend.ping():
        print("Backend is not reachable. Check TS_* settings and database status.", file=sys.stderr)
        return 1

    hosts = [f"host-{i:02d}" for i in range(1, args.hosts + 1)]
    state: dict[str, dict[str, float]] = {}
    stop = False

    def _request_stop(_: int, __) -> None:
        nonlocal stop
        stop = True

    signal.signal(signal.SIGINT, _request_stop)
    signal.signal(signal.SIGTERM, _request_stop)

    total_inserted = 0
    print(
        "Starting generator "
        f"(measurement={args.measurement}, interval={args.interval}s, "
        f"batch_size={args.batch_size}, hosts={args.hosts})."
    )

    while not stop:
        points = _build_points(
            measurement=args.measurement,
            hosts=hosts,
            region=args.region,
            batch_size=args.batch_size,
            state=state,
        )
        inserted = backend.write_points(points)
        total_inserted += inserted
        print(
            f"{datetime.now(timezone.utc).isoformat()} "
            f"inserted={inserted} total={total_inserted}",
            flush=True,
        )
        time.sleep(args.interval)

    print("Generator stopped.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
