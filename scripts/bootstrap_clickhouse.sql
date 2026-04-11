CREATE TABLE IF NOT EXISTS default.time_series_points
(
    measurement String,
    timestamp DateTime64(3),
    tags String,
    fields String
)
ENGINE = MergeTree
ORDER BY (measurement, timestamp);

-- Appointment booking events for the online appointment application.
-- Each row represents a single booking lifecycle event (created, cancelled, etc.)
CREATE TABLE IF NOT EXISTS default.appointments
(
    event_time       DateTime64(3),
    appointment_id   String,
    user_id          String,
    status           LowCardinality(String),   -- booked | cancelled | rescheduled | completed | no_show
    service          LowCardinality(String),   -- consultation | checkup | follow_up | vaccination | lab_test
    provider         String,
    location         LowCardinality(String),
    channel          LowCardinality(String),   -- web | mobile_app | phone | walk_in
    scheduled_at     DateTime64(3),
    duration_min     UInt16,
    wait_days        Int16
)
ENGINE = MergeTree
ORDER BY (event_time, status);
