CREATE DATABASE IF NOT EXISTS nyc;

CREATE TABLE IF NOT EXISTS nyc.trip_events
(
    trip_id String,
    pickup_time DateTime64(3, 'UTC'),
    event_time DateTime64(3, 'UTC') CODEC(DoubleDelta, ZSTD),
    pickup_zone_id Nullable(UInt16),
    dropoff_zone_id Nullable(UInt16),
    duration_seconds UInt32,
    trip_distance Nullable(Float64),
    total_amount_cents Nullable(Int64)
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(event_time)
ORDER BY (event_time, trip_id);

ALTER TABLE nyc.trip_events
    ADD COLUMN IF NOT EXISTS passenger_count Nullable(UInt8),
    ADD COLUMN IF NOT EXISTS payment_type Nullable(UInt8),
    ADD COLUMN IF NOT EXISTS tip_amount_cents Nullable(Int64);

CREATE TABLE IF NOT EXISTS nyc.trips_completed_1m
(
    window_start DateTime64(3, 'UTC'),
    trip_count UInt64
)
ENGINE = ReplacingMergeTree
ORDER BY window_start;

GRANT INSERT ON nyc.trip_events TO flink_writer;
GRANT INSERT ON nyc.trips_completed_1m TO flink_writer;
GRANT SELECT(window_start) ON nyc.trips_completed_1m TO flink_writer;
