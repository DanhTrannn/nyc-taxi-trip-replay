# Local setup

Run from the repository root in a Linux shell with Docker Engine and Compose, GNU Make, Python 3, and `flock`. The stack pins Kafka 3.8.0, Flink and PyFlink 1.20.3 with Java 17 and Kafka connector 3.4.0-1.20, ClickHouse 24.8.14.39, and Grafana 11.6.0 with ClickHouse plugin 4.8.0. [Compose configuration](../compose.yaml) · [Flink image](../pyflink-job/Dockerfile) · [Grafana image](../grafana/Dockerfile)

## 1. Start an NYC project

```sh
export COMPOSE_PROJECT_NAME=nyc-taxi-local
export KAFKA_TOPIC=nyc-trips-v2
make up
./scripts/submit.sh --topic "$KAFKA_TOPIC"
```

Use a new Compose project for NYC. Initialization scripts create the NYC tables on a fresh ClickHouse volume. The first `make up` generates `CLICKHOUSE_PASSWORD` in `.env` if neither the variable nor the file exists. Reuse the same writer password when reopening a volume. The probe checks that the writer can insert into both NYC tables.

| Variable | Purpose |
| --- | --- |
| `COMPOSE_PROJECT_NAME` | Isolates Kafka, ClickHouse, replay cursors and Flink checkpoints. |
| `KAFKA_TOPIC` | Share this value between the NYC producer and submit command. The producer defaults to `nyc-trips-v2`. |
| `CLICKHOUSE_PASSWORD` | Writer password, 64 lowercase hexadecimal characters. |
| `FLINK_UI_PORT` | Flink UI and REST loopback port. Defaults to `8081`. |
| `GRAFANA_UI_PORT` | Grafana loopback port. Defaults to `3000`. |
| `GRAFANA_CLICKHOUSE_PASSWORD` | Data source password, 64 lowercase hexadecimal characters. |
| `GRAFANA_ADMIN_PASSWORD` | Password for the Grafana `admin` account. |
| `NYC_FUTURE_SKEW_SECONDS` | Maximum seconds beyond Kafka append time. Defaults to 15. |
| `NYC_DEDUP_TTL_SECONDS` | Processing-time retention of trip IDs in Flink. Defaults to 86,400 seconds. |
| `NYC_STATE_BACKEND` | Defaults to `hashmap`. Set `rocksdb` for an isolated large replay to keep keyed state on disk. |
| `NYC_PYTHON_EXECUTION_MODE` | Defaults to `process`. Use `thread` to run PyFlink functions inside the JVM for large bounded replays. |

The [environment template](../.env.example) lists the configuration. If you copy it to `.env`, fill in the writer password before running `make up`.

For an existing NYC volume, apply the two idempotent SQL scripts before submitting the updated job or starting Grafana.

```sh
docker compose exec -T clickhouse clickhouse-client --multiquery < clickhouse/init/003_nyc_tables.sql
docker compose exec -T clickhouse clickhouse-client --multiquery < clickhouse/init/003b_analytics.sql
```

## 2. Open Grafana

Generate these credentials when provisioning a new project. Reuse them for the same project.

```sh
export GRAFANA_CLICKHOUSE_PASSWORD="$(python3 -c 'import secrets; print(secrets.token_hex(32))')"
export GRAFANA_ADMIN_PASSWORD="$(python3 -c 'import secrets; print(secrets.token_hex(32))')"
make grafana-up
```

Load the official NYC TLC lookup once per project to show zone names and boroughs.

```sh
curl -fL https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv \
  -o data/taxi_zone_lookup.csv
make zones
```

Sign in as `admin` at <http://127.0.0.1:3000>. Open **NYC Yellow Taxi Trip Replay**, select the absolute UTC range for the replay, and choose **5s** auto-refresh to watch the panels update while the producer runs. The seeded README demo covers **2023-01-10 13:00 → 13:10 UTC** and shows **555 trips across nine finalized minutes**. Grafana uses `grafana_reader` to query finalized counts, detail, and the hourly snapshot. [Streaming demo](../README.md#streaming-replay) · [Operations](operations.md)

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

With `--speed`, set `--jitter-seconds 90 --seed 9` to add a reproducible delay of up to 90 historical seconds per trip. Jitter and seed are part of the cursor identity. With `--rate`, use `--delivery-batch-size 512` at rates of at least 512 trips per second to wait for ACKs in groups. A failed group can be replayed on resume.

Seeded jitter uses one Kafka ACK at a time. Kafka ACK batches use rate-based pacing. Flink still batches its ClickHouse writes in either replay mode.

The one-hour reference replay acknowledged **4,629 trips**. Its bounded run matched **60 finalized minutes** across Parquet, ClickHouse, and Grafana. [Reference results](data.md#one-hour-reference-slice) · [Full-month replay procedure](operations.md#measure-a-monthly-replay)
