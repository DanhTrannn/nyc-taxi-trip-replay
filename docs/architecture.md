# NYC replay architecture

| Stage | Responsibility |
| --- | --- |
| [Python replay producer](../producer/taxi_replay.py) | Read the selected historical range from Parquet, keep original event times, pace the replay, and advance the cursor after Kafka ACK. |
| [Kafka](../compose.yaml) | Buffer replayed trips and retain offsets independently of Flink. |
| [PyFlink](../pyflink-job/nyc_trips.py) | Validate the trip contract, deduplicate, assign event time, and finalize one-minute trip counts. |
| [ClickHouse](../clickhouse/init/003-nyc-tables.sql) | Store detail and finalized minutes. The detail table is partitioned by month and sorted by event time and trip ID. |
| [Grafana](../grafana/dashboards/nyc-trips.json) | Read both NYC tables and display finalized counts and historical analysis in UTC. |

The default job reads Kafka continuously. A 30-second bounded out-of-order watermark closes minute windows as later drop-offs arrive. Flink checkpoints the live job every five seconds by default. An isolated bounded job can consume a finite Kafka input and close the last window after source completion.

The default writer uses synchronous HTTP requests and bounded retries. Flink checkpoints Kafka offsets and operator state. ClickHouse inserts can be replayed after a failure, and the finalized KPI writer checks for the existing minute key before inserting. Read the tables with `FINAL` when verifying logical output. [Recovery](recovery.md)

The analytics queries run on observed trip detail. Sorting by event time keeps time-range queries aligned with storage order. Monthly partitions and the timestamp codec provide separate knobs for lifecycle and storage experiments. The replay keeps historical timestamps, so the default schema has no time-based expiration. [Data and KPI](data.md)
