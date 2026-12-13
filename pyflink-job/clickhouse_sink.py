import base64
import json
import os
from time import perf_counter_ns
from urllib.parse import urlencode
from urllib.request import Request

from pyflink.datastream.data_stream import DataStreamSink
from pyflink.datastream.functions import MapFunction
from pyflink.java_gateway import get_gateway

from http_insert import insert_with_retry
from trip_schema import TRIP_FIELDS


class WriteTripRows(MapFunction):
    def __init__(self, table):
        if table not in {"trip_events", "trips_completed_1m"}:
            raise ValueError("unknown ClickHouse table")
        self.table = table

    def open(self, runtime_context):
        base_url = os.environ["CLICKHOUSE_URL"].rstrip("/")
        user = os.environ["CLICKHOUSE_USER"]
        with open("/run/secrets/pyflink_clickhouse_password", encoding="utf-8") as password_file:
            password = password_file.read().strip()
        credentials = base64.b64encode(f"{user}:{password}".encode()).decode("ascii")
        self.headers = {"Authorization": f"Basic {credentials}", "Content-Type": "application/json"}
        insert = f"INSERT INTO nyc.{self.table}"
        if self.table == "trips_completed_1m":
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
        if self.table == "trips_completed_1m":
            url += "&" + urlencode(
                {
                    "param_incoming_minute": value["window_start"],
                    "param_incoming_count": value["trip_count"],
                }
            )
            payload = b""
        else:
            row = {key: value[key] for key in TRIP_FIELDS}
            payload = (json.dumps(row, separators=(",", ":"), ensure_ascii=False) + "\n").encode()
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
