#!/usr/bin/env python3
"""Generate synthetic appointment-booking events and continuously ingest them.

Mimics an online appointment booking application: users book, cancel,
reschedule, complete, or no-show their appointments.  Each emitted row is
one lifecycle event written to the `default.appointments` ClickHouse table.
"""

from __future__ import annotations

import argparse
import random
import signal
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import clickhouse_connect

# Allow running from the repository root without an editable install.
ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from time_series_app.config import settings

# ---------------------------------------------------------------------------
# Domain data
# ---------------------------------------------------------------------------

SERVICES = [
    "consultation",
    "checkup",
    "follow_up",
    "vaccination",
    "lab_test",
]

PROVIDERS = [
    "Dr. Alice Chen",
    "Dr. Bob Patel",
    "Dr. Carol Smith",
    "Dr. David Kim",
    "Nurse Jamie Lee",
]

LOCATIONS = [
    "Downtown Clinic",
    "North Campus",
    "South Branch",
    "Telehealth",
]

CHANNELS = ["web", "mobile_app", "phone", "walk_in"]

# Weighted status distribution: mostly booked, some lifecycle transitions.
STATUS_WEIGHTS = {
    "booked": 55,
    "completed": 25,
    "cancelled": 10,
    "rescheduled": 7,
    "no_show": 3,
}
STATUSES = list(STATUS_WEIGHTS.keys())
STATUS_POPULATION = [s for s, w in STATUS_WEIGHTS.items() for _ in range(w)]

DURATION_BY_SERVICE: dict[str, tuple[int, int]] = {
    "consultation": (20, 60),
    "checkup": (30, 60),
    "follow_up": (15, 30),
    "vaccination": (10, 20),
    "lab_test": (15, 45),
}

# ---------------------------------------------------------------------------
# Event builder
# ---------------------------------------------------------------------------


def _build_events(
    batch_size: int,
    user_count: int,
) -> list[tuple]:
    """Return a batch of appointment event rows."""
    now = datetime.now(timezone.utc)
    rows: list[tuple] = []

    for _ in range(batch_size):
        service = random.choice(SERVICES)
        dur_min, dur_max = DURATION_BY_SERVICE[service]
        wait_days = int(max(0, random.gauss(5, 3)))
        scheduled_at = now + timedelta(days=wait_days, hours=random.randint(0, 8))

        rows.append((
            now,                              # event_time
            str(uuid.uuid4()),                # appointment_id
            f"user-{random.randint(1, user_count):04d}",  # user_id
            random.choice(STATUS_POPULATION), # status
            service,
            random.choice(PROVIDERS),         # provider
            random.choice(LOCATIONS),         # location
            random.choice(CHANNELS),          # channel
            scheduled_at,                     # scheduled_at
            random.randint(dur_min, dur_max), # duration_min
            wait_days,                        # wait_days
        ))

    return rows


def _ensure_table(client: clickhouse_connect.driver.Client) -> None:
    client.command("""
        CREATE TABLE IF NOT EXISTS default.appointments
        (
            event_time       DateTime64(3),
            appointment_id   String,
            user_id          String,
            status           LowCardinality(String),
            service          LowCardinality(String),
            provider         String,
            location         LowCardinality(String),
            channel          LowCardinality(String),
            scheduled_at     DateTime64(3),
            duration_min     UInt16,
            wait_days        Int16
        )
        ENGINE = MergeTree
        ORDER BY (event_time, status)
    """)


_COLUMNS = [
    "event_time",
    "appointment_id",
    "user_id",
    "status",
    "service",
    "provider",
    "location",
    "channel",
    "scheduled_at",
    "duration_min",
    "wait_days",
]

# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Continuously generate and ingest synthetic appointment-booking events."
    )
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
        help="Events written per iteration (default: 5)",
    )
    parser.add_argument(
        "--users",
        type=int,
        default=200,
        help="Size of the synthetic user pool (default: 200)",
    )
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
    if args.users < 1:
        print("--users must be >= 1", file=sys.stderr)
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

    stop = False

    def _request_stop(_: int, __) -> None:
        nonlocal stop
        stop = True

    signal.signal(signal.SIGINT, _request_stop)
    signal.signal(signal.SIGTERM, _request_stop)

    total_inserted = 0
    print(
        "Starting appointments generator "
        f"(interval={args.interval}s, batch_size={args.batch_size}, users={args.users})."
    )

    while not stop:
        rows = _build_events(batch_size=args.batch_size, user_count=args.users)
        client.insert("appointments", rows, column_names=_COLUMNS)
        total_inserted += len(rows)
        print(
            f"{datetime.now(timezone.utc).isoformat()} "
            f"inserted={len(rows)} total={total_inserted}",
            flush=True,
        )
        time.sleep(args.interval)

    print("Generator stopped.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
