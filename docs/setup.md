# Local setup

Run from the repository root in a Linux shell with Docker Engine and Compose, GNU Make, Python 3, and `flock`. The stack pins Kafka 3.8.0, Flink and PyFlink 1.20.3 with Java 17 and Kafka connector 3.4.0-1.20, ClickHouse 24.8.14.39, and Grafana 11.6.0 with ClickHouse plugin 4.8.0. [Compose configuration](../compose.yaml) · [Flink image](../pyflink-job/Dockerfile) · [Grafana image](../grafana/Dockerfile)

## 1. Start an NYC project

```sh
export COMPOSE_PROJECT_NAME=nyc-taxi-local
export KAFKA_TOPIC=nyc-trips-v1
make up
./scripts/submit.sh --topic "$KAFKA_TOPIC"
```

Use a new Compose project for NYC. Initialization scripts create the NYC tables on a fresh ClickHouse volume. The first `make up` generates `CLICKHOUSE_PASSWORD` in `.env` if neither the variable nor the file exists. Reuse the same writer password when reopening a volume. The probe checks that the writer can insert into both NYC tables.

| Variable | Purpose |
| --- | --- |
| `COMPOSE_PROJECT_NAME` | Isolates Kafka, ClickHouse, replay cursors and Flink checkpoints. |
| `KAFKA_TOPIC` | Share this value between the NYC producer and submit command. The producer defaults to `nyc-trips-v1`. |
| `CLICKHOUSE_PASSWORD` | Writer password, 64 lowercase hexadecimal characters. |
| `FLINK_UI_PORT` | Flink UI and REST loopback port. Defaults to `8081`. |
| `GRAFANA_UI_PORT` | Grafana loopback port. Defaults to `3000`. |
| `GRAFANA_CLICKHOUSE_PASSWORD` | Data source password, 64 lowercase hexadecimal characters. |
| `GRAFANA_ADMIN_PASSWORD` | Password for the Grafana `admin` account. |

## 2. Open Grafana

Generate these credentials when provisioning a new project. Reuse them for the same project.

```sh
export GRAFANA_CLICKHOUSE_PASSWORD="$(python3 -c 'import secrets; print(secrets.token_hex(32))')"
export GRAFANA_ADMIN_PASSWORD="$(python3 -c 'import secrets; print(secrets.token_hex(32))')"
make grafana-up
```

Sign in as `admin` at <http://127.0.0.1:3000>. Open **NYC Yellow Taxi Trip Replay**, select the absolute UTC range for the replay, and choose **5s** auto-refresh to watch the panels update while the producer runs. In the [README demo](../README.md#streaming-replay), the range is **2023-01-10 13:00 → 13:10 UTC**. Grafana queries both NYC tables through `grafana_reader`. [Operations](operations.md)

## 3. Replay trips

Place the TLC file under `data/`, which the producer sees at `/data`. The files under `data/` stay local. Replay bounds are UTC and use `[from, to)`. This example selects the one-hour reference slice.

```sh
docker compose --profile producer build producer
docker compose --profile producer run --rm producer \
  --file /data/yellow_tripdata_2023-01.parquet \
  --from 2023-01-10T13:00:00Z --to 2023-01-10T14:00:00Z \
  --speed 12 --cursor-file /state/january-10-13.json
```

Use `--speed` to scale historical playback time or `--rate` to cap trips offered per second. The cursor binds the file checksum, range, and Kafka topic. Use the same file, range, topic, and cursor path to resume. A repeat with a completed cursor acknowledges zero new trips. The rejected-candidate counter covers malformed trips considered while selecting the range. [Data contract](data.md)
