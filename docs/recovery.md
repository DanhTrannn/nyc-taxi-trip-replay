# NYC recovery and historical replay

## Continue the same run

The replay producer saves its latest acknowledged position in `/state` when passed `--cursor-file`. Reuse the same file, UTC range, topic, and cursor to continue the producer. For seeded replay, keep the same jitter and seed. A crash after Kafka ACK and before the cursor reaches disk can replay recent trips. Flink deduplicates within its default TTL of 24 hours of processing time, and the detail table uses a stable storage key.

For a planned Flink stop, take a savepoint without draining the open windows. Resume with the original topic after the TaskManager has a free slot.

```sh
docker compose exec -T jobmanager flink stop --savepointPath file:///opt/flink/checkpoints "$JOB_ID"
```

Set `SAVED_PATH` to the savepoint path printed by Flink, then submit the job again.

```sh
./scripts/submit.sh --topic "$KAFKA_TOPIC" --savepoint "$SAVED_PATH"
```

The submission script reads the latest persisted finalized minute from ClickHouse when restoring. Check the restored state and source attempt through [Flink REST](operations.md).

In the Docker checkpoint test, a late trip brought the first minute to four detail rows while the finalized KPI stayed at three. After restarting the TaskManager, Flink restored a completed checkpoint, filtered a repeated trip, and finalized the previously open minute with one trip. A separate test verified deduplication expiry with a four-second processing-time TTL. [Integration tests](../tests/integration/test_nyc_pipeline.py)

## Compare all trips in a historical slice

Use a fresh Compose project and topic for a run that must include the final minute. Export `COMPOSE_PROJECT_NAME` and `KAFKA_TOPIC`, run `make up`, and create the input topic. Then complete the [producer run](setup.md#3-replay-trips).

```sh
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 --create --if-not-exists --topic "$KAFKA_TOPIC" \
  --partitions 1 --replication-factor 1
```

After the producer exits, run:

```sh
./scripts/submit.sh --topic "$KAFKA_TOPIC" --bounded
```

The bounded source reads from the earliest available offsets to the Kafka end offsets captured at startup. When it finishes, Flink finalizes the remaining windows. Verify the job is `FINISHED`, then compare the UTC minute counts in ClickHouse and Grafana against the Parquet reference. The submit script rejects a fresh job if either NYC table already contains rows.

The January 2023 bounded run reconciled 3,066,121 trips across 44,582 populated UTC minutes. Its run time was under the default 24-hour processing-time TTL. [Monthly replay commands and results](operations.md#measure-a-monthly-replay)
