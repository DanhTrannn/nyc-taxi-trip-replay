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
| `passenger_count` | Optional whole number of passengers, stored as an unsigned byte. |
| `payment_type` | Optional TLC payment code, stored as an unsigned byte. |
| `tip_amount_cents` | Optional TLC-reported tip in integer US cents. TLC records card tips in this field. |

The producer interprets the timezone-free Parquet timestamps as New York local time. It rejects ambiguous or nonexistent local times and trips with pickup after drop-off. Missing analytical fields remain null. The producer selects a half-open UTC range by drop-off and uses the original file row index to break ties before applying optional seeded delay. The v2 Kafka contract has the eleven fields above. Flink still accepts v1 messages and fills the three newer fields with null.

## Finalized minutes and observed detail

`nyc.trip_events` contains observed trips, including late arrivals. `nyc.trips_completed_1m` holds the trip count per finalized UTC minute. Flink closes the minute based on drop-off time and its watermark. A trip that arrives after its minute closes can increase the detail count while the finalized KPI keeps the earlier count. The dashboard leaves minutes without a finalized row blank.

The producer can resend the same trip ID when delivery or cursor persistence is interrupted. Flink deduplicates by ID for 24 hours of processing time. ClickHouse uses `ReplacingMergeTree` and reads with `FINAL` to reconcile duplicate physical rows with the same storage key.

The NYC dashboard displays finalized counts per minute, their total, the peak, and the latest finalized minute. Separate panels use observed trip detail to display the ten busiest pickup zone IDs, approximate p95 duration in seconds by UTC hour, and the net amount in USD by UTC day. The amount panel includes a count of known amounts.

The Trip Analysis dashboard shows p95 in minutes across the selected range, then breaks out distance, passengers, and tips by payment type. Zone names and boroughs come from `nyc.zone_lookup`. The hourly panel reads `nyc.trip_hourly`, a five-minute refresh of deduplicated detail grouped by UTC hour and pickup zone. It shows whole hours within the selection. [TLC zone lookup](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) · [TLC Yellow Taxi data dictionary](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf)

## Verification

For the January 10, 2023 sample from 13:00 to 14:00 UTC, the bounded job and Grafana matched the direct Parquet reference for every finalized minute. All 4,629 acknowledged trips appeared in ClickHouse. A second producer run using the completed cursor acknowledged zero additional trips.

Grafana's top ten pickup zones matched the Parquet reference. The total amount was **$110,636.61** across 4,629 known amounts. The approximate p95 from ClickHouse was **2,228.6 seconds**, compared with an exact continuous p95 of **2,228 seconds** in the reference query. These amounts describe the selected hour, grouped under its UTC date.

A continuous replay of 13:00–13:10 UTC using `--speed 15 --jitter-seconds 90 --seed 9` produced 306 event-time reversals between adjacent Kafka messages. ClickHouse stored all 666 trips. Across the nine finalized minutes, detail held 611 trips and the KPI held 537, a difference of 74 valid late trips. The count of late trips depends on when the job processes watermark updates.
