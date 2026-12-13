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
                " SELECT toDateTime64(incoming.1, 3, 'UTC') AS incoming_minute, incoming.2 "
                "FROM (SELECT arrayJoin({rows:Array(Tuple(String, UInt64))}) AS incoming) "
                "WHERE incoming_minute NOT IN (SELECT window_start FROM nyc.trips_completed_1m)"
            )
        else:
            insert += " FORMAT JSONEachRow"
        self.url = f"{base_url}/?" + urlencode({"query": insert, "wait_end_of_query": 1})
        metrics = runtime_context.get_metrics_group()
        self.retries = metrics.counter("clickhouse_retries")
        self.inserts = metrics.counter("clickhouse_inserts")
        self.rows = metrics.counter("clickhouse_rows")
        self.insert_time_us = metrics.counter("clickhouse_insert_time_us")

    def map(self, rows):
        url = self.url
        if self.table == "trip_events":
            rows = [{key: row[key] for key in TRIP_FIELDS} for row in rows]
            payload = "".join(
                json.dumps(row, separators=(",", ":")) + "\n" for row in rows
            ).encode()
        else:
            parameters = [(row["window_start"], row["trip_count"]) for row in rows]
            url += "&" + urlencode({"param_rows": str(parameters)})
            payload = b""
        request = Request(url, data=payload, headers=self.headers, method="POST")
        started = perf_counter_ns()
        self.inserts.inc()
        try:
            insert_with_retry(request, self.table, self.retries.inc)
            self.rows.inc(len(rows))
        finally:
            self.insert_time_us.inc((perf_counter_ns() - started) // 1_000)
        return len(rows)


def add_discarding_sink(stream, name):
    jvm = get_gateway().jvm
    sink = jvm.org.apache.flink.streaming.api.functions.sink.DiscardingSink()
    return DataStreamSink(stream._j_data_stream.addSink(sink)).name(name).uid(name)
