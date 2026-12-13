# NYC recovery and historical replay

## Continue the same run

The replay producer saves its latest acknowledged position in `/state` when passed `--cursor-file`. Reuse the same file, UTC range, topic, and cursor to continue the producer. A crash after Kafka ACK and before the cursor reaches disk can replay recent trips. Flink deduplicates within its state TTL, and the detail table uses a stable storage key.

For a planned Flink stop, take a savepoint without draining the open windows. Resume with the original topic after the TaskManager has a free slot.

```sh
docker compose exec -T jobmanager flink stop --savepointPath file:///opt/flink/checkpoints "$JOB_ID"
./scripts/submit.sh --topic "$KAFKA_TOPIC" --savepoint "$SAVED_PATH"
```

Check the restored checkpoint and source attempt through [Flink REST](operations.md). Savepoints from the Wikipedia pipeline belong to the previous graph and data contract.

## Compare all trips in a historical slice

Use a fresh project and topic for a run that must include the final minute. Start the stack with `make up`, create the input topic, and complete the producer run in [setup](setup.md) before submitting the bounded job.

```sh
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 --create --if-not-exists --topic "$KAFKA_TOPIC" \
  --partitions 1 --replication-factor 1
```

After the producer exits, run:

```sh
./scripts/submit.sh --topic "$KAFKA_TOPIC" --bounded
```

The source reads to the Kafka end offsets captured at startup. When it finishes, Flink finalizes the remaining windows. Verify the job is `FINISHED`, then compare the ClickHouse minute counts against the Parquet reference. The submit script protects populated NYC destinations from a fresh job. Use a new Compose project for another historical comparison.
