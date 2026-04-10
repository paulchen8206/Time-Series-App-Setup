CREATE TABLE IF NOT EXISTS default.time_series_points
(
    measurement String,
    timestamp DateTime64(3),
    tags String,
    fields String
)
ENGINE = MergeTree
ORDER BY (measurement, timestamp);
