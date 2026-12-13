# Local setup

Run from the repository root in a Linux shell with Docker Engine and Compose, GNU Make, Python 3, and `flock`. The Flink image includes Java 17 and installs PyFlink and the Kafka connector. The NYC producer image uses DuckDB to read the Parquet file and confluent-kafka to publish trips.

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

## 2. Replay trips

Place the TLC file under `data/`, which the producer sees at `/data`. The files under `data/` stay local. Replay bounds are UTC and use `[from, to)`.

```sh
docker compose --profile producer build producer
docker compose --profile producer run --rm producer \
  --file /data/yellow_tripdata_2023-01.parquet \
  --from 2023-01-10T13:00:00Z --to 2023-01-10T14:00:00Z \
  --speed 12 --cursor-file /state/january-10-13.json
```

The cursor binds the file checksum, range, and Kafka topic. Use the same arguments and cursor path to continue after an interruption. Use a different cursor path for a different range. A replay with no acknowledged or previously completed selections exits with an error. The rejected-candidate counter covers malformed trips considered while selecting the range. [Data contract](data.md)

## 3. Open Grafana

Generate these credentials when provisioning a new project. Reuse them for the same project.

```sh
export GRAFANA_CLICKHOUSE_PASSWORD="$(python3 -c 'import secrets; print(secrets.token_hex(32))')"
export GRAFANA_ADMIN_PASSWORD="$(python3 -c 'import secrets; print(secrets.token_hex(32))')"
make grafana-up
```

Sign in as `admin` at <http://127.0.0.1:3000>. Select **NYC Yellow Taxi Trip Replay** and set the time range to the historical range you replayed. Grafana reads both NYC tables using `grafana_reader`. [Operations](operations.md)
