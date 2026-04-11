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

-- Streaming application logs from Flink and Spark jobs.
CREATE TABLE IF NOT EXISTS default.streaming_app_logs
(
    event_time            DateTime64(3),
    source                LowCardinality(String), -- flink | spark
    application           String,                 -- flink job or spark app identifier
    cluster               String,
    region                LowCardinality(String),
    log_level             LowCardinality(String), -- INFO | WARN | ERROR
    event                 String,
    status                LowCardinality(String), -- healthy | degraded
    records_in            UInt64,
    records_out           UInt64,
    lag_ms                UInt32,
    input_rows            UInt64,
    output_rows           UInt64,
    duration_ms           UInt32,
    active_executors      UInt16,
    operator_parallelism  UInt16
)
ENGINE = MergeTree
ORDER BY (event_time, source, application);

-- Amazon freight delivery IoT fleet telemetry and delivery status events.
CREATE TABLE IF NOT EXISTS default.amazon_delivery_iot
(
    event_time          DateTime64(3),
    delivery_id         String,
    fleet_vehicle_id    String,
    driver_id           String,
    route_id            String,
    status              LowCardinality(String), -- created | dispatched | in_transit | at_stop | out_for_delivery | delivered | delayed | failed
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
ORDER BY (event_time, status, delivery_id);
