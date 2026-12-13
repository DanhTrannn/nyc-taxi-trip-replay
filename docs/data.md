# NYC trip data and KPI

The input is NYC TLC Yellow Taxi trip history. A replayed event represents one completed trip selected by drop-off time. The reference file is January 2023. [NYC data catalog](https://catalog.data.gov/dataset/2023-yellow-taxi-trip-data)

| Field | Rule |
| --- | --- |
| `trip_id` | SHA-256 of the Parquet file followed by its original file row index. The identity is local to that file version. |
| `pickup_time`, `event_time` | Pickup and drop-off respectively, emitted as UTC to the millisecond. |
| `pickup_zone_id`, `dropoff_zone_id` | Optional TLC zone identifiers in the range 1–65,535. |
| `duration_seconds` | Whole seconds between the normalized pickup and drop-off times. |
| `trip_distance` | Optional finite, nonnegative distance in miles. |
| `total_amount_cents` | Optional TLC total amount in integer US cents. Negative amounts remain signed. |

The producer interprets the timezone-free Parquet timestamps as New York local time. It rejects ambiguous or nonexistent local times and trips with pickup after drop-off. Missing analytical fields remain null. The producer selects a half-open UTC range by drop-off and uses the original file row index to break timestamp ties. Kafka receives exactly the eight fields above.

## Finalized minutes and observed detail

`nyc.trip_events` contains observed trips, including late arrivals. `nyc.trips_completed_1m` holds the trip count per finalized UTC minute. Flink closes the minute based on drop-off time and its watermark. A trip that arrives after its minute closes can increase the detail count while the finalized KPI keeps the earlier count. The dashboard leaves minutes without a finalized row blank.

The producer can resend the same trip ID when delivery or cursor persistence is interrupted. Flink deduplicates by ID for 24 hours of processing time. ClickHouse uses `ReplacingMergeTree` and reads with `FINAL` to reconcile duplicate physical rows with the same storage key.

The NYC dashboard displays finalized counts per minute, their total, the peak, and the latest finalized minute. Separate panels use observed trip detail to display the ten busiest pickup zone IDs, approximate p95 duration in seconds by UTC hour, and the net amount in USD by UTC day. The amount panel includes a count of known amounts.

## Verification

For the January 10, 2023 sample from 13:00 to 14:00 UTC, the bounded job and Grafana matched the direct Parquet reference for every finalized minute. All 4,629 acknowledged trips appeared in ClickHouse. A second producer run using the completed cursor acknowledged zero additional trips.

Grafana's top ten pickup zones matched the Parquet reference. The total amount was **$110,636.61** across 4,629 known amounts. The approximate p95 from ClickHouse was **2,228.6 seconds**, compared with an exact continuous p95 of **2,228 seconds** in the reference query. These amounts describe the selected hour, grouped under its UTC date.
