#!/usr/bin/env python3
"""Generate synthetic Amazon freight delivery IoT events and ingest them continuously.

This simulates fleet telemetry and delivery lifecycle updates for a freight
network (vehicle status, location, ETA, delays, weather, and connectivity).
"""

from __future__ import annotations

import argparse
import random
import signal
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import clickhouse_connect

# Allow running from the repository root without an editable install.
ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from time_series_app.config import settings

STATUSES = [
    "created",
    "dispatched",
    "in_transit",
    "at_stop",
    "out_for_delivery",
    "delivered",
    "delayed",
    "failed",
]

# Weighted to keep most shipments in normal flow.
STATUS_POPULATION = (
    ["created"] * 8
    + ["dispatched"] * 12
    + ["in_transit"] * 36
    + ["at_stop"] * 10
    + ["out_for_delivery"] * 15
    + ["delivered"] * 12
    + ["delayed"] * 6
    + ["failed"] * 1
)

WEATHER_OPTIONS = ["clear", "rain", "fog", "wind", "storm"]
HUBS_BY_REGION = {
    "us-east": ["IAD-HUB", "ATL-HUB"],
    "us-west": ["LAX-HUB", "SEA-HUB"],
    "eu-central": ["FRA-HUB", "AMS-HUB"],
}


_COLUMNS = [
    "event_time",
    "delivery_id",
    "fleet_vehicle_id",
    "driver_id",
    "route_id",
    "status",
    "package_count",
    "weight_kg",
    "temperature_c",
    "speed_kmh",
    "fuel_pct",
    "battery_pct",
    "latitude",
    "longitude",
    "eta_minutes",
    "delay_minutes",
    "region",
    "hub",
    "weather",
    "signal_strength_dbm",
]


def _clamp(value: float, low: float, high: float) -> float:
    return max(low, min(high, value))


def _base_coordinates(region: str) -> tuple[float, float]:
    if region == "us-east":
        return 39.0, -77.0
    if region == "us-west":
        return 34.0, -118.0
    return 50.0, 8.5


def _build_rows(
    batch_size: int,
    delivery_pool: list[str],
    vehicle_pool: list[str],
    driver_pool: list[str],
    route_pool: list[str],
    region: str,
) -> list[tuple]:
    now = datetime.now(timezone.utc)
    rows: list[tuple] = []

    base_lat, base_lon = _base_coordinates(region)
    hubs = HUBS_BY_REGION.get(region, ["GENERIC-HUB"])

    for _ in range(batch_size):
        status = random.choice(STATUS_POPULATION)
        speed_kmh = random.uniform(0.0, 95.0)
        if status in {"at_stop", "created", "delivered", "failed"}:
            speed_kmh = random.uniform(0.0, 8.0)

        fuel_pct = random.uniform(12.0, 100.0)
        battery_pct = random.uniform(15.0, 100.0)

        eta_minutes = random.randint(5, 480)
        delay_minutes = 0
        if status == "delayed":
            delay_minutes = random.randint(10, 180)
        if status in {"delivered", "failed"}:
            eta_minutes = 0

        weather = random.choice(WEATHER_OPTIONS)
        if weather in {"storm", "fog"} and status not in {"delivered", "failed"}:
            delay_minutes = max(delay_minutes, random.randint(5, 60))

        rows.append(
            (
                now,
                random.choice(delivery_pool),
                random.choice(vehicle_pool),
                random.choice(driver_pool),
                random.choice(route_pool),
                status,
                random.randint(1, 140),
                round(random.uniform(5.0, 1800.0), 2),
                round(_clamp(random.gauss(4.0, 8.0), -20.0, 42.0), 2),
                round(speed_kmh, 2),
                round(fuel_pct, 2),
                round(battery_pct, 2),
                round(base_lat + random.uniform(-2.5, 2.5), 6),
                round(base_lon + random.uniform(-2.5, 2.5), 6),
                eta_minutes,
                delay_minutes,
                region,
                random.choice(hubs),
                weather,
                random.randint(-110, -58),
            )
        )

    return rows


def _ensure_table(client: clickhouse_connect.driver.Client) -> None:
    client.command(
        """
        CREATE TABLE IF NOT EXISTS default.amazon_delivery_iot
        (
            event_time          DateTime64(3),
            delivery_id         String,
            fleet_vehicle_id    String,
            driver_id           String,
            route_id            String,
            status              LowCardinality(String),
            package_count       UInt16,
            weight_kg           Float32,
            temperature_c       Float32,
            speed_kmh           Float32,
            fuel_pct            Float32,
            battery_pct         Float32,
            latitude            Float64,
            longitude           Float64,
            eta_minutes         UInt16,
            delay_minutes       UInt16,
            region              LowCardinality(String),
            hub                 LowCardinality(String),
            weather             LowCardinality(String),
            signal_strength_dbm Int16
        )
        ENGINE = MergeTree
        ORDER BY (event_time, status, delivery_id)
        """
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Continuously generate and ingest synthetic Amazon freight delivery IoT events."
    )
    parser.add_argument("--interval", type=float, default=1.0, help="Seconds between writes")
    parser.add_argument("--batch-size", type=int, default=8, help="Rows per iteration")
    parser.add_argument("--deliveries", type=int, default=300, help="Synthetic delivery IDs")
    parser.add_argument("--vehicles", type=int, default=120, help="Synthetic fleet vehicles")
    parser.add_argument("--drivers", type=int, default=160, help="Synthetic drivers")
    parser.add_argument("--routes", type=int, default=60, help="Synthetic route IDs")
    parser.add_argument("--region", default="us-east", help="Region tag value")
    parser.add_argument("--seed", type=int, default=None, help="Optional random seed")
    return parser.parse_args()


def main() -> int:
    args = parse_args()

    if args.batch_size < 1:
        print("--batch-size must be >= 1", file=sys.stderr)
        return 2
    if args.deliveries < 1 or args.vehicles < 1 or args.drivers < 1 or args.routes < 1:
        print("--deliveries/--vehicles/--drivers/--routes must be >= 1", file=sys.stderr)
        return 2
    if args.interval <= 0:
        print("--interval must be > 0", file=sys.stderr)
        return 2

    if args.seed is not None:
        random.seed(args.seed)

    try:
        client = clickhouse_connect.get_client(
            host=settings.clickhouse_host,
            port=settings.clickhouse_port,
            username=settings.clickhouse_username,
            password=settings.clickhouse_password,
            database=settings.clickhouse_database,
        )
        client.command("SELECT 1")
    except Exception as exc:
        print(
            "Failed to connect to ClickHouse. "
            "Check TS_CLICKHOUSE_* settings and container status.\n"
            f"Error: {exc}",
            file=sys.stderr,
        )
        return 1

    _ensure_table(client)

    delivery_pool = [f"DLV-{i:06d}" for i in range(1, args.deliveries + 1)]
    vehicle_pool = [f"VHC-{i:05d}" for i in range(1, args.vehicles + 1)]
    driver_pool = [f"DRV-{i:05d}" for i in range(1, args.drivers + 1)]
    route_pool = [f"RTE-{i:04d}" for i in range(1, args.routes + 1)]

    stop = False

    def _request_stop(_: int, __) -> None:
        nonlocal stop
        stop = True

    signal.signal(signal.SIGINT, _request_stop)
    signal.signal(signal.SIGTERM, _request_stop)

    total_inserted = 0
    print(
        "Starting Amazon delivery IoT generator "
        f"(interval={args.interval}s, batch_size={args.batch_size}, region={args.region})."
    )

    while not stop:
        rows = _build_rows(
            batch_size=args.batch_size,
            delivery_pool=delivery_pool,
            vehicle_pool=vehicle_pool,
            driver_pool=driver_pool,
            route_pool=route_pool,
            region=args.region,
        )
        client.insert("amazon_delivery_iot", rows, column_names=_COLUMNS)
        total_inserted += len(rows)
        print(
            f"{datetime.now(timezone.utc).isoformat()} inserted={len(rows)} total={total_inserted}",
            flush=True,
        )
        time.sleep(args.interval)

    print("Generator stopped.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
