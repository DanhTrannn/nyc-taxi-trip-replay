# NYC replay architecture

The stack runs in one Docker Compose project. Kafka has a single broker and the replay topic has one partition. Flink runs with parallelism one. The producer and Grafana start through their respective Compose profiles. [Compose configuration](../compose.yaml)

| Stage | Responsibility |
| --- | --- |
| [Python replay producer](../producer/taxi_replay.py) | Read the selected historical range from Parquet, keep original event times, pace the replay, and advance the cursor after Kafka ACK. |
| [Kafka](../compose.yaml) | Buffer replayed trips and retain offsets independently of Flink. |
| [PyFlink](../pyflink-job/nyc_trips.py) | Validate the trip contract, deduplicate, assign event time, and finalize one-minute trip counts. |
| [ClickHouse](../clickhouse/init/) | Store detail and finalized minutes. The detail table is partitioned by month and sorted by event time and trip ID. |
| [Grafana](../grafana/dashboards/nyc-trips.json) | Show both tables in one dashboard with a shared UTC time range. KPI panels read `nyc.trips_completed_1m` and trip analysis panels read `nyc.trip_events`. |

## Event time and finalized minutes

The Kafka source reads from the earliest available offsets on a fresh job. The parser validates the eight-field contract and drops trips whose drop-off exceeds Kafka's append timestamp by more than 15 seconds. The job deduplicates by `trip_id` before assigning drop-off timestamps and generating the 30-second out-of-order watermark.

Every trip that passes validation and deduplication goes to detail. The KPI branch closes each UTC minute when the watermark reaches the end of its window. A late trip stays in detail and leaves the finalized count unchanged. A continuous job can leave the latest minute open. A bounded job closes the remaining windows when it reaches its ending offsets. [Data and KPI](data.md)

## Writes and recovery

The ClickHouse writer sends synchronous HTTP requests with bounded retries. The live Flink job checkpoints Kafka offsets and operator state every five seconds by default. A recovery can repeat HTTP writes. The detail table reconciles rows with the same `(event_time, trip_id)` key in `FINAL` reads. The minute writer checks for an existing `window_start` before inserting. The detail table uses monthly partitions and has no automatic expiration. [Recovery](recovery.md)
