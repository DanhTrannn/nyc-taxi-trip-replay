<div align="center">
  <h1>NYC Taxi Trip Replay</h1>
  <p>Replay historical NYC Yellow Taxi trips through a local stream processing pipeline.</p>
</div>

The local pipeline replays NYC TLC Parquet through Python, Kafka, and PyFlink into ClickHouse. It counts completed trips by drop-off minute in UTC. Grafana reads finalized counts for the KPI and trip detail for pickup zones, duration, and trip amounts.

## Architecture

![Animated pipeline from TLC Parquet through Python, Kafka, and PyFlink to ClickHouse detail and minute counts, then Grafana](docs/images/nyc-pipeline.gif)

## Streaming replay

The recordings replay January 10, 2023, from 13:00 to 13:10 UTC at 15× historical speed. The Flink job and finalized KPI GIFs show the same run. The trip analysis GIF uses a separate replay of the same slice.

### Flink job

![Flink lists the submitted job, opens its operator graph, and stays running during the Kafka replay](docs/images/nyc-flink-job.gif)

### Grafana finalized KPI

![Grafana refreshes as the replay closes UTC windows, ending at 611 trips across nine finalized minutes](docs/images/nyc-grafana-dashboard.gif)

The replay dashboard shows finalized KPI and trip analysis for the same UTC range. The KPI panels query `nyc.trips_completed_1m` and reach **611 trips across nine finalized minutes**. The 13:09 UTC window remains open when the producer stops.

### Grafana trip analysis

![The Trip Analysis dashboard refreshes pickup zone rankings, p95 trip duration in minutes, and daily trip amounts as NYC trips arrive](docs/images/nyc-grafana-trip-analysis.gif)

The dedicated **NYC Yellow Taxi Trip Analysis** dashboard queries `nyc.trip_events` for pickup zones, p95 duration, and trip amounts. The p95 card shows one value in minutes for the selected range. Trip detail includes valid late arrivals and reaches **666 observed trips** in this slice.

## Run the NYC pipeline

Use a Linux shell with Docker Engine and Compose, GNU Make, Python 3, and `flock`.

```sh
export COMPOSE_PROJECT_NAME=nyc-taxi-local
export KAFKA_TOPIC=nyc-trips-v2

mkdir -p data
curl -fL https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2023-01.parquet \
  -o data/yellow_tripdata_2023-01.parquet
make up
./scripts/submit.sh --topic "$KAFKA_TOPIC"
```

Open the Flink UI at <http://127.0.0.1:8081> and wait for the NYC job to reach `RUNNING`. Follow the [Grafana setup](docs/setup.md#2-open-grafana), select the dashboard and UTC range **2023-01-10 13:00 → 13:10**, and choose **5s** auto-refresh. Then replay the ten-minute slice from the recording.

```sh
docker compose --profile producer build producer
docker compose --profile producer run --rm producer \
  --file /data/yellow_tripdata_2023-01.parquet \
  --from 2023-01-10T13:00:00Z --to 2023-01-10T13:10:00Z \
  --speed 15 --cursor-file /state/january-10-demo.json
```

The producer prints Kafka acknowledgments and the selected trip count. The streaming job can leave the final minute open until a later drop-off advances the watermark. Use the bounded replay procedure when comparing a complete historical slice. [NYC TLC data catalog](https://catalog.data.gov/dataset/2023-yellow-taxi-trip-data) · [Recovery and historical replay](docs/recovery.md)

Use `--speed 15 --jitter-seconds 90 --seed 9` to replay with reproducible out-of-order arrivals. Load the TLC zone lookup to see zone names and boroughs, and use the Trip Analysis dashboard to explore payment type, recorded tips, passengers, distance, and hourly pickup summaries. [Local setup](docs/setup.md)

## Verified run

A bounded replay of January 10, 2023, from 13:00 to 14:00 UTC produced **4,629 Kafka acknowledgments and 4,629 distinct ClickHouse trip IDs**. The **60 finalized minute counts** matched a direct Parquet query and the Grafana time series. The peak was **102 trips at 13:41 UTC**, and pickup zone **236** led the observed trips with **319**.

In a separate streaming fixture, a late trip raised the detail count for the minute to **4** while the finalized KPI stayed at **3**. Restarting the TaskManager restored checkpoint 3 and preserved deduplication state. [Verification details](docs/data.md#verification)

The January 2023 replay processed **3,066,121 trips**. Parquet, ClickHouse, and Grafana agreed on all **44,582 populated minutes**. Kafka publishing averaged **17,356 trips/s**, and the bounded Flink and ClickHouse phase averaged **1,416 trips/s**. [Monthly measurement and reproduction](docs/operations.md#january-2023-result)

## Development checks

```sh
python -m pip install -r requirements-dev.txt
ruff check producer pyflink-job clickhouse scripts tests/unit tests/integration
ruff format --check producer pyflink-job clickhouse scripts tests/unit tests/integration
python -m pytest
python -m pytest tests/integration
```

The integration suite starts its own Docker Compose projects and uses synthetic trips to verify late events, checkpoint restore, deduplication TTL, bounded batch flushing, and Grafana queries. It stops the test containers and preserves the named volumes.

## Documentation

| Document | Contents |
| --- | --- |
| [Architecture](docs/architecture.md) | Responsibilities, checkpointing, and ClickHouse queries |
| [Data and KPI](docs/data.md) | Trip contract, event time, and analytical measures |
| [Local setup](docs/setup.md) | Profiles, credentials, and replay commands |
| [Operations](docs/operations.md) | Flink REST, SQL checks, and pipeline troubleshooting |
| [Recovery and historical replay](docs/recovery.md) | Resume, savepoints, and a bounded comparison |

## License

This repository currently has no software license.
