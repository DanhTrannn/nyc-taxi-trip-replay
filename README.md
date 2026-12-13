<div align="center">
  <h1>NYC Taxi Trip Replay</h1>
  <p>Replay historical NYC Yellow Taxi trips through a local stream processing pipeline.</p>
</div>

The default pipeline replays NYC TLC Parquet into Kafka, counts completed trips in PyFlink, and stores detail and finalized counts in ClickHouse. Grafana shows the finalized KPI alongside historical trip analysis.

```mermaid
flowchart LR
    A[NYC TLC Parquet] --> B[Python replay producer]
    B --> C[Kafka]
    C --> D[PyFlink]
    D --> E[(ClickHouse trip detail)]
    D --> F[(ClickHouse finalized minutes)]
    E --> G[Grafana]
    F --> G
```

- **Historical event time.** Each Kafka record describes a completed trip. The producer keeps the drop-off timestamp as event time and controls the rate separately.
- **Finalized minutes.** Flink deduplicates trips by ID and finalizes UTC minutes using a watermark. A valid late trip still reaches detail.
- **Historical analysis.** ClickHouse answers queries about pickup zones, trip duration, and trip amounts from the observed trip rows.

## Run the NYC pipeline

Use a Linux shell with Docker Engine and Compose, GNU Make, Python 3, and `flock`.

```sh
export COMPOSE_PROJECT_NAME=nyc-taxi-local
export KAFKA_TOPIC=nyc-trips-v1

mkdir -p data
curl -fL https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2023-01.parquet \
  -o data/yellow_tripdata_2023-01.parquet
make up
./scripts/submit.sh --topic "$KAFKA_TOPIC"
```

Open the Flink UI at <http://127.0.0.1:8081> and wait for the NYC job to run. Build the producer once for this project, then replay one historical hour.

```sh
docker compose --profile producer build producer
docker compose --profile producer run --rm producer \
  --file /data/yellow_tripdata_2023-01.parquet \
  --from 2023-01-10T13:00:00Z --to 2023-01-10T14:00:00Z \
  --speed 12 --cursor-file /state/january-10-13.json
```

The producer prints Kafka acknowledgments and the selected trip count. Use `--rate` instead of `--speed` to specify a maximum offered rate in trips per second. [NYC TLC data catalog](https://catalog.data.gov/dataset/2023-yellow-taxi-trip-data) · [Setup and Grafana credentials](docs/setup.md)

## Dashboard

Run `make grafana-up` after setting the Grafana credentials. Open the **NYC Yellow Taxi Trip Replay** dashboard at <http://127.0.0.1:3000>. Select the replayed UTC range, January 10, 2023 from 13:00 to 14:00 for the example above.

The main panels read finalized minute counts. Pickup zones, p95 trip duration, and daily trip amounts read observed trip detail, which includes late trips. A quiet source may leave the last minute open. For a complete reference comparison with the file, use the bounded procedure in [Recovery and historical replay](docs/recovery.md).

## Verified run

A bounded replay of January 10, 2023, from 13:00 to 14:00 UTC produced **4,629 Kafka acknowledgments and 4,629 distinct ClickHouse trip IDs**. The **60 finalized minute counts** matched a direct Parquet query and the Grafana time series. The peak was **102 trips at 13:41 UTC**, and pickup zone **236** led the observed trips with **319**.

A separate streaming fixture retained **KPI 3** after a late trip appeared in detail. Restarting the TaskManager restored checkpoint 3 and preserved deduplication state. [Verification details](docs/data.md#verification)

## Development checks

```sh
python -m pip install -r requirements-dev.txt
ruff check producer pyflink-job clickhouse scripts tests/unit
ruff format --check producer pyflink-job clickhouse scripts tests/unit
python -m pytest
```

## Documentation

| Document | Contents |
| --- | --- |
| [Architecture](docs/architecture.md) | Responsibilities, checkpointing, and ClickHouse queries |
| [Data and KPI](docs/data.md) | Trip contract, event time, and analytical measures |
| [Local setup](docs/setup.md) | Profiles, credentials, and replay commands |
| [Operations](docs/operations.md) | Flink REST, SQL checks, and pipeline troubleshooting |
| [Recovery and historical replay](docs/recovery.md) | Resume, savepoints, and a bounded comparison |
| [Wikipedia project history](docs/wikipedia.md) | Previous pipeline, GIFs, and evidence |
