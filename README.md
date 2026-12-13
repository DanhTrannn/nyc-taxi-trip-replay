<div align="center">
  <h1>NYC Taxi Trip Replay</h1>
  <p>Replay historical NYC Yellow Taxi trips through a local stream processing pipeline.</p>
</div>

The local pipeline replays NYC TLC Parquet through Python, Kafka, and PyFlink into ClickHouse. It counts completed trips by drop-off minute in UTC. Grafana reads finalized counts for the KPI and trip detail for pickup zones, duration, and trip amounts.

## Architecture

![Animated pipeline from TLC Parquet through Python, Kafka, and PyFlink to ClickHouse trip detail, hourly summaries, and finalized minute counts in Grafana](docs/images/nyc-pipeline.gif)

## Streaming replay

The Flink and Grafana recordings show the same replay of January 10, 2023, from 13:00 to 13:10 UTC. It runs at 15× historical speed with up to 90 historical seconds of delay per trip and seed 9.

### Flink job

![Flink runs the NYC job with separate batch writers for trip detail and finalized minutes](docs/images/nyc-flink-job.gif)

### Grafana finalized KPI

![Grafana refreshes as the replay closes UTC windows, ending at 555 trips across nine finalized minutes](docs/images/nyc-grafana-dashboard.gif)

The KPI shows **555 trips across nine finalized minutes**. Trip detail holds **611 trips** in those minutes, including **56 late trips**. The 13:09 UTC window remains open when the producer stops. [Data verification](docs/data.md#seeded-ten-minute-streaming-replay)

### Grafana trip analysis

![The Trip Analysis dashboard refreshes named pickup zones, p95 duration, and trip amounts, then shows payment types and hourly pickup groups](docs/images/nyc-grafana-trip-analysis.gif)

The **NYC Yellow Taxi Trip Analysis** dashboard shows **666 observed trips**, a p95 duration of **39.6 minutes**, and **$16,503.35** in recorded trip amounts. The final frame shows payment types and the refreshed hourly pickup summary for those same trips.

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
  --speed 15 --jitter-seconds 90 --seed 9 \
  --cursor-file /state/january-10-jitter-demo.json
```

The producer prints Kafka acknowledgments and the selected trip count. The streaming job can leave the final minute open until a later drop-off advances the watermark. Use the bounded replay procedure when comparing a complete historical slice. [NYC TLC data catalog](https://catalog.data.gov/dataset/2023-yellow-taxi-trip-data) · [Recovery and historical replay](docs/recovery.md)

Load the TLC zone lookup to see zone names and boroughs, and use the Trip Analysis dashboard to explore payment type, recorded tips, passengers, distance, and hourly pickup summaries. [Local setup](docs/setup.md)

## Verified run

The full January 2023 bounded replay processed **3,066,121 trips**. Parquet, ClickHouse, and Grafana agreed on all **44,582 populated minutes**. The two measured phases took **39 min 1 s** in total. The producer averaged **17,356 trips/s** with ordered replay, jitter disabled, and Kafka ACK groups of 512. The bounded Flink phase averaged **1,416 trips/s** through ClickHouse using **RocksDB and PyFlink thread mode**. Compose defaults to HashMap and process mode. [Measurement and reproduction](docs/operations.md#january-2023-result)

For the January data, the hourly pickup-zone query took **32–43 ms** on detail and **2–3 ms** on the hourly snapshot. Detail column data compressed **4.79×**. [ClickHouse measurements](docs/operations.md#january-2023-result)

## Development checks

```sh
python -m pip install -r requirements-dev.txt
ruff check producer pyflink-job clickhouse scripts tests/unit tests/integration
ruff format --check producer pyflink-job clickhouse scripts tests/unit tests/integration
python -m pytest
python -m pytest tests/integration
```

The integration suite starts its own Docker Compose projects and uses synthetic trips to verify late events, checkpoint restore, deduplication TTL, bounded batch flushing, and Grafana queries. It stops the test containers and preserves the named volumes.

The local verification passed **53 unit tests** on Python 3.10 and 3.12 and **3 Docker integration tests**. The bounded Docker case also passed in PyFlink thread mode. [Test and coverage results](docs/operations.md#local-test-results)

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
