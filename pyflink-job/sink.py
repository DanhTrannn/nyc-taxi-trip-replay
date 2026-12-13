import base64
from functools import partial
import json
import os
from time import perf_counter_ns
from urllib.parse import urlencode
from urllib.request import Request

from pyflink.common import Types
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream.connectors.base import DeliveryGuarantee
from pyflink.datastream.connectors.kafka import KafkaRecordSerializationSchema, KafkaSink
from pyflink.datastream.data_stream import DataStreamSink
from pyflink.datastream.functions import MapFunction
from pyflink.java_gateway import get_gateway

from http_insert import insert_with_retry
from nyc_schema import TRIP_FIELDS
from schema import FIELDS

OUTPUT_TOPICS = {
    "wiki_events": "wiki-output-events",
    "wiki_metrics_1m": "wiki-output-minutes",
}
NYC_TABLES = {"trip_events", "trips_completed_1m"}


def encode_row(value: dict, table: str) -> str:
    fields = FIELDS if table == "wiki_events" else TRIP_FIELDS if table == "trip_events" else value
    row = {key: value[key] for key in fields}
    return json.dumps(row, separators=(",", ":"), ensure_ascii=False)


def add_kafka_output(stream, table: str, bootstrap: str, input_topic: str) -> None:
    topic = OUTPUT_TOPICS[table]
    serializer = (
        KafkaRecordSerializationSchema.builder()
        .set_topic(topic)
        .set_value_serialization_schema(SimpleStringSchema())
        .build()
    )
    sink = (
        KafkaSink.builder()
        .set_bootstrap_servers(bootstrap)
        .set_record_serializer(serializer)
        .set_delivery_guarantee(DeliveryGuarantee.EXACTLY_ONCE)
        .set_transactional_id_prefix(f"wiki-{input_topic}-{topic}")
        .set_property("transaction.timeout.ms", "600000")
        .build()
    )
    encoded = stream.map(partial(encode_row, table=table), Types.STRING())
    encoded.name(f"encode-{topic}").uid(f"encode-{topic}")
    encoded.sink_to(sink).name(topic).uid(topic).set_parallelism(1)


class WriteRows(MapFunction):
    def __init__(self, table, database="wiki"):
        if table not in OUTPUT_TOPICS and table not in NYC_TABLES:
            raise ValueError("unknown ClickHouse table")
        self.table = table
        self.database = database
        self.protect_wiki = database == "wiki" and table == "wiki_metrics_1m"
        self.protect_nyc = database == "nyc" and table == "trips_completed_1m"

    def open(self, runtime_context):
        base_url = os.environ["CLICKHOUSE_URL"].rstrip("/")
        user = os.environ["CLICKHOUSE_USER"]
        with open("/run/secrets/pyflink_clickhouse_password", encoding="utf-8") as password_file:
            password = password_file.read().strip()
        credentials = base64.b64encode(f"{user}:{password}".encode()).decode("ascii")
        self.headers = {"Authorization": f"Basic {credentials}", "Content-Type": "application/json"}
        insert = f"INSERT INTO {self.database}.{self.table}"
        if self.protect_wiki:
            insert += (
                " SELECT {incoming_wiki:String}, toDateTime64({incoming_minute:String}, 3, 'UTC'), "
                "{incoming_count:UInt64} "
                "WHERE NOT EXISTS (SELECT 1 FROM wiki.wiki_metrics_1m "
                "WHERE wiki = {incoming_wiki:String} "
                "AND window_start = toDateTime64({incoming_minute:String}, 3, 'UTC'))"
            )
        elif self.protect_nyc:
            insert += (
                " SELECT toDateTime64({incoming_minute:String}, 3, 'UTC'), {incoming_count:UInt64} "
                "WHERE NOT EXISTS (SELECT 1 FROM nyc.trips_completed_1m "
                "WHERE window_start = toDateTime64({incoming_minute:String}, 3, 'UTC'))"
            )
        else:
            insert += " FORMAT JSONEachRow"
        self.url = f"{base_url}/?" + urlencode({"query": insert, "wait_end_of_query": 1})
        metrics = runtime_context.get_metrics_group()
        self.retries = metrics.counter("clickhouse_retries")
        self.inserts = metrics.counter("clickhouse_inserts")
        self.insert_time_us = metrics.counter("clickhouse_insert_time_us")

    def map(self, value):
        url = self.url
        if self.protect_wiki or self.protect_nyc:
            params = {"param_incoming_minute": value["window_start"]}
            if self.protect_wiki:
                params.update(
                    param_incoming_wiki=value["wiki"], param_incoming_count=value["edit_count"]
                )
            else:
                params["param_incoming_count"] = value["trip_count"]
            url += "&" + urlencode(params)
            payload = b""
        else:
            payload = (encode_row(value, self.table) + "\n").encode()
        request = Request(url, data=payload, headers=self.headers, method="POST")
        started = perf_counter_ns()
        self.inserts.inc()
        try:
            insert_with_retry(request, self.table, self.retries.inc)
        finally:
            self.insert_time_us.inc((perf_counter_ns() - started) // 1_000)
        return value


def add_discarding_sink(stream, name):
    jvm = get_gateway().jvm
    sink = jvm.org.apache.flink.streaming.api.functions.sink.DiscardingSink()
    return DataStreamSink(stream._j_data_stream.addSink(sink)).name(name).uid(name)
