# NYC replay operations

Run commands in the same Compose project used to submit the job.

```sh
docker compose ps
docker compose exec -T jobmanager flink list
python3 scripts/flink_status.py --url "http://127.0.0.1:${FLINK_UI_PORT:-8081}" --job-id "$JOB_ID"
```

The REST command samples the source, Kafka backlog, watermark, writer counters, and checkpoints. Unavailable measurements appear as `null`. Use `--watch` to observe consecutive samples. A source that has caught up can leave the final minute open until later event time arrives.

## Verify the two tables

```sh
docker compose exec -T clickhouse clickhouse-client --user wiki_admin --query \
  'SELECT count() AS logical_rows, uniqExact(trip_id) AS trip_ids FROM nyc.trip_events FINAL'

docker compose exec -T clickhouse clickhouse-client --user wiki_admin --query \
  'SELECT window_start, trip_count FROM nyc.trips_completed_1m FINAL ORDER BY window_start'
```

Use the producer ACK total to check accepted Kafka writes. A repeated producer run with the same cursor may report zero new ACKs. Compare finalized minutes with the selected historical range. Use the detail query to account for open minutes or late arrivals.

| Symptom | Check |
| --- | --- |
| ClickHouse fails readiness | Confirm this is an NYC project with the NYC tables and the writer password used to initialize the volume. |
| The job is running and SQL remains empty | Check that the producer and Flink use the same topic and look at the producer ACK summary. |
| Grafana is blank | Select the historical date in UTC and check the data source login. |
| Kafka backlog grows while ClickHouse writes slow down | Check the Flink exceptions and `clickhouse_retries` in the REST sample. |

```sh
docker compose --profile grafana down
```

This stops the project's containers and preserves its named volumes. Create a savepoint first when you want to resume the continuous NYC job. [Recovery](recovery.md)
