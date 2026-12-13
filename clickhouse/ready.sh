#!/bin/sh
set -eu

for table in trip_events trips_completed_1m; do
    clickhouse-client --user wiki_admin --query "SELECT * FROM nyc.${table} LIMIT 0" >/dev/null
done

CLICKHOUSE_PASSWORD="$FLINK_WRITER_PASSWORD" clickhouse-client \
    --host clickhouse --user flink_writer --multiquery --query "
    INSERT INTO nyc.trip_events (trip_id, pickup_time, event_time, duration_seconds)
        SELECT '', toDateTime64(0, 3, 'UTC'), toDateTime64(0, 3, 'UTC'), toUInt32(0) WHERE 0;
    INSERT INTO nyc.trips_completed_1m (window_start, trip_count)
        SELECT toDateTime64(0, 3, 'UTC'), toUInt64(0) WHERE 0;"
