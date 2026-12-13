CREATE TABLE IF NOT EXISTS nyc.taxi_zones
(
    location_id UInt16,
    borough String,
    zone String,
    service_zone String
)
ENGINE = MergeTree
ORDER BY location_id;

CREATE DICTIONARY IF NOT EXISTS nyc.zone_lookup
(
    location_id UInt16,
    borough String,
    zone String
)
PRIMARY KEY location_id
SOURCE(CLICKHOUSE(DB 'nyc' TABLE 'taxi_zones'))
LAYOUT(FLAT())
LIFETIME(0);

SET allow_experimental_refreshable_materialized_view = 1;

CREATE MATERIALIZED VIEW IF NOT EXISTS nyc.trip_hourly
REFRESH EVERY 5 MINUTE
ENGINE = MergeTree
ORDER BY (hour_start, zone_id)
AS
SELECT
    toStartOfHour(event_time) AS hour_start,
    ifNull(pickup_zone_id, 0) AS zone_id,
    count() AS trips,
    sum(trip_distance) AS total_miles,
    count(trip_distance) AS known_distances,
    sum(total_amount_cents) AS amount_cents,
    count(total_amount_cents) AS known_amounts
FROM nyc.trip_events FINAL
GROUP BY hour_start, zone_id;
