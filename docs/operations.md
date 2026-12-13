# NYC replay operations

Run commands in the same Compose project used to submit the job.

```sh
docker compose ps
docker compose exec -T jobmanager flink list
python3 scripts/flink_status.py --url "http://127.0.0.1:${FLINK_UI_PORT:-8081}" --job-id "$JOB_ID"
```

The REST command samples the source, Kafka backlog, watermark, writer counters, and checkpoints. Unavailable measurements appear as `null`. Use `--watch` to observe consecutive samples. A source that has caught up can leave the final minute open until later event time arrives. Compare `clickhouse_inserts` and `clickhouse_rows` to observe batch size. The minute writer may skip rows already present.

## Verify the two tables

```sh
docker compose exec -T clickhouse clickhouse-client --user default --query \
  'SELECT count() AS logical_rows, uniqExact(trip_id) AS trip_ids FROM nyc.trip_events FINAL'

docker compose exec -T clickhouse clickhouse-client --user default --query \
  'SELECT window_start, trip_count FROM nyc.trips_completed_1m FINAL ORDER BY window_start'
```

Use the producer ACK total to check accepted Kafka writes. A repeated producer run with a completed cursor may report zero new ACKs. Compare the Grafana time series to the finalized minute query for the same UTC range. Check detail separately when the last minute is open or late arrivals add observed trips.

| Symptom | Check |
| --- | --- |
| ClickHouse fails readiness | Confirm this is an NYC project with the NYC tables and the writer password used to initialize the volume. |
| The job is running and SQL remains empty | Check that the producer and Flink use the same topic and look at the producer ACK summary. |
| Grafana is blank | Select the absolute UTC replay range, check the data source login, and allow event time to advance far enough to close the first minute. |
| Grafana stays on old counts during replay | Enable auto-refresh and check `currentInputWatermark` and `pendingRecords` in the Flink REST sample. |
| Kafka backlog grows while ClickHouse writes slow down | Check the Flink exceptions and `clickhouse_retries` in the REST sample. |

## Measure a monthly replay

Use a fresh Compose project and topic. This example uses January boundaries in New York local time, converted to UTC, and a disk-backed state store.

```sh
export COMPOSE_PROJECT_NAME=nyc-january-measurement KAFKA_TOPIC=nyc-january-v2
export NYC_STATE_BACKEND=rocksdb NYC_PYTHON_EXECUTION_MODE=thread
make up
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 --create --topic "$KAFKA_TOPIC" \
  --partitions 1 --replication-factor 1
docker compose --profile producer build producer
time docker compose --profile producer run --rm producer \
  --file /data/yellow_tripdata_2023-01.parquet \
  --from 2023-01-01T05:00:00Z --to 2023-02-01T05:00:00Z \
  --rate 50000 --delivery-batch-size 512 --cursor-file /state/january.json
./scripts/submit.sh --topic "$KAFKA_TOPIC" --bounded
```

Measure producer wall time through its last ACK summary. Measure the bounded Flink duration from the job's REST response once the state is `FINISHED`. Those phases run sequentially in this procedure. Compare the minute rows to Parquet and Grafana using the same UTC range.

For query latency, compare the full-month hourly grouping on detail with the corresponding read of `nyc.trip_hourly`. Run `SYSTEM REFRESH VIEW nyc.trip_hourly` and wait for the snapshot to include all trips. Assign a unique ClickHouse query ID to each timed run and read `query_duration_ms` from `system.query_log` after `SYSTEM FLUSH LOGS`. Use `FORMAT Null` to avoid measuring transfer of result rows.

```sql
SELECT toStartOfHour(event_time), ifNull(pickup_zone_id, 0), count()
FROM nyc.trip_events FINAL
GROUP BY 1, 2
FORMAT Null;

SELECT hour_start, zone_id, trips
FROM nyc.trip_hourly
FORMAT Null;

SELECT table, sum(rows), sum(data_uncompressed_bytes), sum(data_compressed_bytes)
FROM system.parts
WHERE active AND database = 'nyc' AND table IN ('trip_events', 'trips_completed_1m')
GROUP BY table
ORDER BY table;
```

Divide uncompressed by compressed data bytes to get the column-data compression ratio. Reads against the hourly snapshot use MergeTree directly. Exact-range detail reads and snapshot refreshes include the cost of deduplicating detail.

### January 2023 result

The January TLC file has 3,066,766 rows. The New York January interval excludes 642 rows with drop-offs outside the month and three invalid trips. Parquet, ClickHouse, and Grafana agreed on each of the 44,582 populated minutes. ClickHouse contained 3,066,121 distinct trip IDs, and the hourly snapshot matched all 71,463 UTC hour and pickup-zone groups.

The local run used a Ryzen 7 5700U, one Kafka broker and partition, and one Flink slot. The producer sent trips in drop-off order with jitter disabled and requested ACK groups of 512. The bounded Flink job used RocksDB and PyFlink thread mode and read the retained broker offsets. Compose defaults to HashMap and process mode. The total adds both measured phases and excludes setup and verification.

| Phase | Duration | Trips/s |
| --- | ---: | ---: |
| Producer through Kafka ACKs | 176.665 s | 17,356 |
| Bounded Flink job through ClickHouse | 2,164.766 s | 1,416 |
| Sum of measured phases | 2,341.431 s | 1,310 |

The detail writer sent 6,398 HTTP inserts, averaging 479.2 rows per request. ClickHouse server time was 4 ms at p50 and 5 ms at p95 for those inserts.

The hourly query timings measure reads after the snapshot refresh finished. Refresh duration is a separate cost. [Snapshot design](architecture.md#writes-and-recovery)

| Hourly pickup-zone query | Four server timings | Median |
| --- | --- | ---: |
| Group detail with `FINAL` | 38, 43, 32, 32 ms | 35 ms |
| Read `nyc.trip_hourly` | 3, 2, 2, 3 ms | 2.5 ms |

| Active table parts | Uncompressed bytes | Compressed bytes | Ratio |
| --- | ---: | ---: | ---: |
| `nyc.trip_events` | 397,484,682 | 82,973,950 | 4.79× |
| `nyc.trips_completed_1m` | 713,312 | 393,737 | 1.81× |

## Local test results

The unit suite passed 53 tests on both Python 3.10 and 3.12. The three Docker integration tests passed. They cover late data and checkpoint restore, bounded replay and Grafana reconciliation, and TTL expiry. The bounded test also passed in PyFlink thread mode. [Integration tests](../tests/integration/test_nyc_pipeline.py)

The GitHub Actions integration job passed both Docker test steps for commit `673c9a1`. [GitHub Actions run](https://github.com/DanhTrannn/nyc-taxi-trip-replay/actions/runs/49102548018/job/151043757081)

Unit-only line coverage was 52% across the Python files in `producer/`, `pyflink-job/`, and `scripts/`. The Flink job, operators, and ClickHouse sink each had 0% unit-only line coverage. Combining the unit run with line tracing inside the Docker integration containers covered 579 of 694 statements (83.4%), including 98 of 102 in `trip_operators.py` (96.1%).

## Stop the stack

```sh
docker compose --profile grafana down
```

This stops the project's containers and preserves its named volumes. Create a savepoint first when you want to resume the continuous NYC job. [Recovery](recovery.md)
