# NYC recovery and historical replay

## Continue the same run

The replay producer saves its latest acknowledged position in `/state` when passed `--cursor-file`. Reuse the same file, UTC range, topic, and cursor to continue the producer. A crash after Kafka ACK and before the cursor reaches disk can replay recent trips. Flink deduplicates within its state TTL, and the detail table uses a stable storage key.

For a planned Flink stop, take a savepoint without draining the open windows. Resume with the original topic after the TaskManager has a free slot.

```sh
docker compose exec -T jobmanager flink stop --savepointPath file:///opt/flink/checkpoints "$JOB_ID"
```

Set `SAVED_PATH` to the savepoint path printed by Flink, then submit the job again.

```sh
./scripts/submit.sh --topic "$KAFKA_TOPIC" --savepoint "$SAVED_PATH"
```

The submission script reads the latest persisted finalized minute from ClickHouse when restoring. Check the restored state and source attempt through [Flink REST](operations.md).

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
