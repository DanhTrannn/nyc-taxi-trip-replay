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

The producer can resend the same trip ID when delivery or cursor persistence is interrupted. The default Flink deduplication TTL is 24 hours of processing time. ClickHouse uses `ReplacingMergeTree` and reads with `FINAL` to reconcile duplicate physical rows with the same storage key.

The replay dashboard displays finalized counts per minute, their total, the peak, and the latest finalized minute. Separate panels use observed trip detail to display the ten busiest pickup zones with names and boroughs, approximate p95 duration in seconds by UTC hour, and the net amount in USD by UTC day. The amount panel includes a count of known amounts.

The late-trips chart subtracts the finalized KPI from the observed detail count for each whole UTC minute that has a finalized row. An open minute has no point. If the detail writer is still catching up to the finalized count, the chart leaves a gap.

The Trip Analysis dashboard shows p95 in minutes across the selected range, then breaks out distance, passengers, and tips by payment type. Zone names and boroughs come from `nyc.zone_lookup`. The hourly panel reads `nyc.trip_hourly`, a five-minute refresh of deduplicated detail grouped by UTC hour and pickup zone. It shows whole hours within the selection. [TLC zone lookup](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) · [TLC Yellow Taxi data dictionary](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf)

## Verification

### Full January 2023

The Parquet file contains 3,066,766 rows. The New York January interval, from January 1 at 05:00 UTC through February 1 at 05:00 UTC with the end excluded, contains 3,066,124 candidate rows. Three invalid trips were rejected. The producer received 3,066,121 Kafka ACKs, and ClickHouse stored the same number of distinct trip IDs. Parquet, ClickHouse, and Grafana matched on the 44,582 UTC minutes with trips. The other 58 minutes in the interval had no trips. The hourly snapshot matched the Parquet counts for all 71,463 hour and pickup-zone combinations. [Monthly measurements](operations.md#january-2023-result)

### One-hour reference slice

For January 10, 2023 from 13:00 to 14:00 UTC, the bounded job, Grafana, and the direct Parquet reference matched across 60 finalized minutes. All 4,629 acknowledged trips appeared in ClickHouse. A second producer run using the completed cursor acknowledged zero additional trips. The peak was 102 trips at 13:41 UTC, and pickup zone 236 led with 319 trips.

Grafana's top ten pickup zones matched the Parquet reference. The total amount was **$110,636.61** across 4,629 known amounts. The approximate p95 from ClickHouse was **2,228.6 seconds**, compared with an exact continuous p95 of **2,228 seconds** in the reference query. These amounts describe the selected hour, grouped under its UTC date.

### Seeded ten-minute streaming replay

The January 10 slice from 13:00 to 13:10 UTC was replayed with `--speed 15 --jitter-seconds 90 --seed 9`. One run saw 306 event-time decreases between adjacent Kafka messages, 537 finalized trips, and 74 late trips. The README recording used the same settings and showed 555 finalized trips and 56 late trips. Both runs stored all 666 trips, with 611 in the nine finalized minutes. The seed fixes the scheduled order, while the timing of watermark updates affects which trips arrive late. [Streaming demo](../README.md#streaming-replay)
