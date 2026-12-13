# NYC replay architecture

The stack runs in one Docker Compose project. Kafka has a single broker and the replay topic has one partition. Flink runs with parallelism one. The producer and Grafana start through their respective Compose profiles. [Compose configuration](../compose.yaml)

| Stage | Responsibility |
| --- | --- |
| [Python replay producer](../producer/taxi_replay.py) | Read the selected historical range from Parquet, keep original event times, pace the replay, and advance the cursor after Kafka ACK. |
| [Kafka](../compose.yaml) | Buffer replayed trips and retain offsets independently of Flink. |
| [PyFlink](../pyflink-job/nyc_trips.py) | Validate the trip contract, deduplicate, assign event time, and finalize one-minute trip counts. |
| [ClickHouse](../clickhouse/init/) | Store detail and finalized minutes. The detail table is partitioned by month and sorted by event time and trip ID. A snapshot groups observed trips by UTC hour and pickup zone. |
| [Grafana](../grafana/dashboards/nyc-trips.json) | Query finalized minutes and observed detail with a shared UTC time range. The Trip Analysis dashboard also reads `nyc.trip_hourly`. |

## Event time and finalized minutes

The Kafka source reads from the earliest available offsets on a fresh job. The parser validates the v1 and v2 contracts and drops trips whose drop-off exceeds Kafka append time by more than `NYC_FUTURE_SKEW_SECONDS`, which defaults to 15 seconds. The job deduplicates by `trip_id` with a default 24-hour processing-time TTL before assigning drop-off timestamps and generating the 30-second out-of-order watermark.

Every trip that passes validation and deduplication goes to detail. The KPI branch closes each UTC minute when the watermark reaches the end of its window. A late trip stays in detail and leaves the finalized count unchanged. A continuous job can leave the latest minute open. A bounded job closes the remaining windows when it reaches its ending offsets. [Data and KPI](data.md)

## Writes and recovery

The writers flush batches of up to 512 rows, after 500 ms of processing time, or on the final watermark of a bounded run. The live Flink job checkpoints Kafka offsets, timer and batch state, deduplication, and minute counts every five seconds by default. A recovery can repeat HTTP writes. The detail table reconciles rows with the same `(event_time, trip_id)` key in `FINAL` reads. The minute writer checks for existing `window_start` keys before inserting. [Recovery](recovery.md)

The hourly snapshot uses a refreshable materialized view. Each scheduled refresh scans all retained trip detail with `FINAL` to reconcile duplicate rows before aggregating them. An incremental view that sums each inserted batch would also count retried trips. Later merges in the source table would leave those contributions in the aggregate. [Incremental materialized views](https://clickhouse.com/docs/concepts/features/materialized-views/incremental-materialized-view)

The snapshot refreshes every five minutes, so refresh work grows with the amount of retained detail and the dashboard reflects the last successful refresh. ClickHouse 24.8 requires `allow_experimental_refreshable_materialized_view` for this feature. Exact-range detail queries serve partial hours directly. [ClickHouse release notes](https://presentations.clickhouse.com/2024-release-24.10/#refreshable-materialized-views) · [Query measurements](operations.md#january-2023-result)

## Why Flink

ClickHouse SQL can count trip rows by minute. The streaming KPI also defines when each minute becomes final and what to do when an eligible trip arrives later. Flink owns that decision using event-time watermarks, keyed deduplication, timers, and restore state. ClickHouse serves the published minute counts and independently aggregates observed detail.

An active-trip KPI would require pickup and drop-off events in event-time order, an initial count for trips already in progress at the replay boundary, and a rule for late corrections. The current source selects records by drop-off for completed-trip replay. Counting its pickup timestamps as live arrivals would omit trips whose drop-off falls outside the selected slice.
