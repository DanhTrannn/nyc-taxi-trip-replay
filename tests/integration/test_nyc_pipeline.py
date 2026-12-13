import base64
from datetime import datetime, timedelta, timezone
import json
import os
import re
import secrets
import socket
import subprocess
import time
from urllib.request import Request, urlopen

import pytest

from producer.taxi_replay import schedule_trips


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return str(sock.getsockname()[1])


class Stack:
    def __init__(self, **settings):
        self.project = f"nyc-e2e-{secrets.token_hex(5)}"
        self.topic = "trips-v2"
        self.env = (
            os.environ
            | {
                "COMPOSE_PROJECT_NAME": self.project,
                "COMPOSE_DISABLE_ENV_FILE": "1",
                "CLICKHOUSE_PASSWORD": secrets.token_hex(32),
                "GRAFANA_CLICKHOUSE_PASSWORD": secrets.token_hex(32),
                "GRAFANA_ADMIN_PASSWORD": secrets.token_hex(32),
                "FLINK_UI_PORT": free_port(),
                "GRAFANA_UI_PORT": free_port(),
                "NYC_STATE_BACKEND": "hashmap",
                "NYC_FUTURE_SKEW_SECONDS": "15",
                "NYC_DEDUP_TTL_SECONDS": "86400",
            }
            | settings
        )
        self.job_id = None

    def run(self, *args, input_text=None):
        result = subprocess.run(
            args, env=self.env, text=True, input=input_text, capture_output=True, timeout=300
        )
        if result.returncode:
            diagnostic = result.stderr + result.stdout
            for key in (
                "CLICKHOUSE_PASSWORD",
                "GRAFANA_CLICKHOUSE_PASSWORD",
                "GRAFANA_ADMIN_PASSWORD",
            ):
                diagnostic = diagnostic.replace(self.env[key], "[redacted]")
            pytest.fail(f"{' '.join(args[:3])} failed:\n{diagnostic[-3000:]}")
        return result.stdout.strip()

    def compose(self, *args, input_text=None):
        return self.run("docker", "compose", *args, input_text=input_text)

    def broker(self, command, *args, input_text=None):
        return self.compose(
            "exec",
            "-T",
            "kafka",
            f"/opt/kafka/bin/kafka-{command}.sh",
            "--bootstrap-server",
            "kafka:9092",
            *args,
            input_text=input_text,
        )

    def publish(self, *events):
        payload = "\n".join(
            event if isinstance(event, str) else json.dumps(event) for event in events
        )
        self.broker("console-producer", "--topic", self.topic, input_text=payload + "\n")

    def submit(self, *args):
        output = self.run("./scripts/submit.sh", "--topic", self.topic, *args)
        self.job_id = re.search(r"JobID\s+([0-9a-f]{32})", output)[1]

    def sql(self, query):
        return self.compose("exec", "-T", "clickhouse", "clickhouse-client", "--query", query)

    def job(self, endpoint=""):
        address = f"http://127.0.0.1:{self.env['FLINK_UI_PORT']}"
        with urlopen(f"{address}/jobs/{self.job_id}{endpoint}", timeout=10) as response:
            return json.load(response)

    def counter(self, name, operator):
        vertex = next(item for item in self.job()["vertices"] if operator in item["name"])
        base = f"/vertices/{vertex['id']}/subtasks/0/metrics"
        ids = [item["id"] for item in self.job(base) if item["id"].endswith(f".{name}")]
        values = self.job(base + "?get=" + ",".join(ids)) if ids else []
        return sum(int(item["value"]) for item in values)

    def panels(self, dashboard, *, end_ms=1_673_359_200_000):
        credentials = base64.b64encode(
            f"admin:{self.env['GRAFANA_ADMIN_PASSWORD']}".encode()
        ).decode()
        host = f"http://127.0.0.1:{self.env['GRAFANA_UI_PORT']}"

        def api(endpoint, data=None):
            request = Request(
                f"{host}/api/{endpoint}",
                data=None if data is None else json.dumps(data).encode(),
                headers={
                    "Authorization": f"Basic {credentials}",
                    "Content-Type": "application/json",
                },
            )
            with urlopen(request, timeout=10) as response:
                return json.load(response)

        panels = api(f"dashboards/uid/{dashboard}")["dashboard"]["panels"]
        results = {}
        for panel in panels:
            (target,) = panel["targets"]
            raw = api(
                "ds/query",
                {
                    "from": "1673355600000",
                    "to": str(end_ms),
                    "queries": [target | {"intervalMs": 60_000, "maxDataPoints": 1000}],
                },
            )["results"][target["refId"]]
            assert "error" not in raw, (panel["title"], raw.get("error"))
            results[panel["id"]] = [
                dict(
                    zip((field["name"] for field in frame["schema"]["fields"]), values, strict=True)
                )
                for frame in raw.get("frames", [])
                for values in zip(*frame["data"]["values"], strict=True)
            ]
        return results


@pytest.fixture
def start_stack():
    stacks = []

    def start(**settings):
        stack = Stack(**settings)
        stacks.append(stack)
        stack.run("make", "up")
        return stack

    yield start
    for stack in reversed(stacks):
        stack.compose("--profile", "grafana", "down")


def wait_until(read, expected, timeout=120):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = read()
        if value == expected:
            return value
        time.sleep(1)
    pytest.fail(f"Expected {expected!r}, last observed {value!r}")


def trip(index, dropoff, zone=236):
    pickup = dropoff - timedelta(minutes=5)
    return {
        "trip_id": f"{'a' * 64}_{index}",
        "pickup_time": pickup.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "event_time": dropoff.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "pickup_zone_id": zone,
        "dropoff_zone_id": 161,
        "duration_seconds": 300,
        "trip_distance": 3.5,
        "total_amount_cents": 1234,
        "passenger_count": 2,
        "payment_type": 1,
        "tip_amount_cents": 200,
    }


START = datetime(2023, 1, 10, 13, tzinfo=timezone.utc)
MINUTE = "2023-01-10 13:00:00"


def test_streaming_lateness_and_checkpoint(start_stack):
    stack = start_stack(NYC_FUTURE_SKEW_SECONDS="0")
    stack.submit()
    sample = [
        (trip(index, START + timedelta(seconds=second)), START + timedelta(seconds=second))
        for index, second in enumerate((5, 10, 20, 50, 100))
    ]
    ordered = [record for _, record in schedule_trips(sample, 90.0, 9)]
    first, second, third, watermark, late = ordered
    assert ordered == [sample[index][0] for index in (2, 1, 0, 4, 3)]
    wait_until(lambda: stack.job()["state"], "RUNNING")
    future = trip(5, datetime.now(timezone.utc) + timedelta(hours=1))
    stack.publish(first, second, third, first, {"bad": True}, future, watermark)
    kpi = f"SELECT trip_count FROM nyc.trips_completed_1m FINAL WHERE window_start = '{MINUTE}'"
    detail = (
        "SELECT count(), uniqExact(trip_id) FROM nyc.trip_events FINAL "
        f"WHERE toStartOfMinute(event_time) = '{MINUTE}'"
    )
    wait_until(lambda: stack.sql(kpi), "3")
    wait_until(lambda: stack.sql(detail), "3\t3")
    assert stack.sql(
        f"SELECT event_time FROM nyc.trip_events FINAL WHERE trip_id = '{first['trip_id']}'"
    ) == ("2023-01-10 13:00:20.000")
    stack.publish(late)
    wait_until(lambda: stack.sql(detail), "4\t4")
    assert stack.sql(kpi) == "3"
    stack.run("make", "grafana-up")
    start_ms = int(START.timestamp() * 1000)
    expected_late = [{"time": start_ms, "late_trips": 1}]
    assert stack.panels("nyc-trips")[8] == expected_late
    assert stack.panels("nyc-trips", end_ms=start_ms + 25_000)[8] == expected_late
    for operator, metric in [
        ("parse-trips", "invalid_events"),
        ("parse-trips", "future_events"),
        ("deduplicate-trips", "duplicate_events"),
        ("nyc-protect-finalized-minutes", "late_events"),
    ]:
        wait_until(lambda: stack.counter(metric, operator), 1)
    observed = time.time_ns() // 1_000_000

    def has_checkpoint():
        latest = stack.job("/checkpoints")["latest"]["completed"] or {}
        return latest.get("trigger_timestamp", 0) >= observed

    wait_until(has_checkpoint, True)
    known = stack.job("/checkpoints")["latest"]["completed"]["id"]
    stack.compose("restart", "taskmanager")

    def restored():
        latest = stack.job("/checkpoints")["latest"]["restored"] or {}
        return stack.job()["state"] == "RUNNING" and latest.get("id", -1) >= known

    wait_until(restored, True)
    stack.publish(first, trip(6, START + timedelta(seconds=160)))
    wait_until(lambda: stack.counter("duplicate_events", "deduplicate-trips"), 1)
    wait_until(lambda: stack.sql(kpi.replace(MINUTE, "2023-01-10 13:01:00")), "1")
    assert stack.sql(kpi) == "3"


def test_bounded_tail_and_grafana_rollup(start_stack, tmp_path):
    stack = start_stack()
    stack.broker(
        "topics",
        "--create",
        "--topic",
        stack.topic,
        "--partitions",
        "1",
        "--replication-factor",
        "1",
    )
    stack.sql(
        "INSERT INTO nyc.taxi_zones VALUES "
        "(236, 'Manhattan', 'Upper East Side North', 'Yellow Zone'), "
        "(237, 'Manhattan', 'Upper East Side South', 'Yellow Zone')"
    )
    stack.sql("SYSTEM RELOAD DICTIONARY nyc.zone_lookup")
    fixture_mount = f"{tmp_path}:/fixture"
    fixture_query = """
        COPY (
            SELECT ts - INTERVAL 5 MINUTE AS tpep_pickup_datetime, ts AS tpep_dropoff_datetime,
                   CASE WHEN ts < TIMESTAMP '2023-01-10 08:01:00'
                        THEN 236 ELSE 237 END AS PULocationID,
                   161 AS DOLocationID, 3.5 AS trip_distance,
                   12.34 AS total_amount, 2 AS passenger_count, 1 AS payment_type, 2 AS tip_amount
            FROM (
                SELECT TIMESTAMP '2023-01-10 08:00:00' + INTERVAL 1 MILLISECOND *
                       CASE WHEN i < 513 THEN i WHEN i = 513 THEN 60000 ELSE 600000 END AS ts
                FROM range(515) AS trip(i)
            )
        ) TO '/fixture/trips.parquet' (FORMAT PARQUET)
    """
    stack.compose(
        "--profile",
        "producer",
        "run",
        "--rm",
        "--build",
        "-v",
        fixture_mount,
        "--entrypoint",
        "python",
        "producer",
        "-c",
        f"import duckdb; duckdb.execute({fixture_query!r})",
    )
    replay = stack.compose(
        "--profile",
        "producer",
        "run",
        "--rm",
        "-v",
        f"{fixture_mount}:ro",
        "producer",
        "--file",
        "/fixture/trips.parquet",
        "--topic",
        stack.topic,
        "--from",
        "2023-01-10T13:00:00Z",
        "--to",
        "2023-01-10T13:10:00Z",
        "--rate",
        "10000",
        "--delivery-batch-size",
        "512",
    )
    assert "Kafka ACKs=514; selected=514;" in replay
    stack.submit("--bounded")
    wait_until(lambda: stack.job()["state"], "FINISHED")
    assert stack.sql("SELECT count(), uniqExact(trip_id) FROM nyc.trip_events FINAL") == "514\t514"
    assert (
        stack.sql("SELECT trip_count FROM nyc.trips_completed_1m FINAL ORDER BY window_start")
        == "513\n1"
    )
    stack.sql("SYSTEM REFRESH VIEW nyc.trip_hourly")
    wait_until(lambda: stack.sql("SELECT sum(trips) FROM nyc.trip_hourly"), "514")

    stack.run("make", "grafana-up")
    kpi = stack.panels("nyc-trips")
    assert [row["trip_count"] for row in kpi[1]] == [513, 1]
    assert kpi[2] == [{"total_trips": 514}]
    assert [row["late_trips"] for row in kpi[8]] == [0, 0]
    analysis = stack.panels("nyc-trip-analysis")
    assert analysis[1][0]["zone"] == "Upper East Side North"
    assert analysis[1][0]["borough"] == "Manhattan"
    assert analysis[4][0]["known_tips"] == 514
    assert {row["zone_id"]: row["trips"] for row in analysis[5]} == {236: 513, 237: 1}


def test_processing_time_ttl(start_stack):
    stack = start_stack(NYC_DEDUP_TTL_SECONDS="4")
    stack.submit()
    wait_until(lambda: stack.job()["state"], "RUNNING")
    original = trip(1, START)
    stack.publish(original, original)
    wait_until(lambda: stack.counter("duplicate_events", "deduplicate-trips"), 1)
    time.sleep(4)
    stack.publish(trip(1, START + timedelta(seconds=1)))
    wait_until(lambda: stack.sql("SELECT count() FROM nyc.trip_events FINAL"), "2")
