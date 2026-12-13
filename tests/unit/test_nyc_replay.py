import argparse
from contextlib import nullcontext
from datetime import datetime, timezone
import hashlib
import json
import sys
from threading import Event
from types import SimpleNamespace

import pytest

from nyc_schema import parse_trip
from producer import taxi_replay
from producer.taxi_replay import local_to_utc, trip_record, utc_time


def fixture():
    fields = (
        123,
        datetime(2023, 1, 10, 8, 0, 0, 999999),
        datetime(2023, 1, 10, 8, 5, 1),
        161,
        186,
        2.5,
        -12.35,
    )
    return trip_record(fields, "a" * 64)


def test_parquet_row_becomes_a_utc_trip_with_a_stable_id():
    row, end = fixture()
    assert row["trip_id"] == "a" * 64 + "_123"
    assert row["pickup_time"] == "2023-01-10T13:00:00.999Z"
    assert row["event_time"] == "2023-01-10T13:05:01.000Z"
    assert end == datetime(2023, 1, 10, 13, 5, 1, tzinfo=timezone.utc)
    assert row["duration_seconds"] == 300
    assert row["total_amount_cents"] == -1235
    assert parse_trip(json.dumps(row))["event_time"] == "2023-01-10 13:05:01.000"


@pytest.mark.parametrize("timestamp", [datetime(2023, 3, 12, 2, 30), datetime(2023, 11, 5, 1, 30)])
def test_ambiguous_and_missing_local_hours_are_rejected(timestamp):
    with pytest.raises(ValueError, match="New York local time"):
        local_to_utc(timestamp)


def test_utc_bounds_require_a_timezone_and_reject_other_offsets():
    assert utc_time("2023-01-10T13:00:00Z").hour == 13
    for timestamp in ("2023-01-10T13:00:00", "2023-01-10T08:00:00-05:00"):
        with pytest.raises(argparse.ArgumentTypeError):
            utc_time(timestamp)


@pytest.mark.parametrize(
    "changes",
    [
        {"passenger_name": "discarded"},
        {"pickup_zone_id": True},
        {"trip_id": "missing"},
        {"duration_seconds": 301},
        {"trip_distance": float("inf")},
        {"total_amount_cents": 12.34},
    ],
)
def test_flink_rejects_invalid_trip_payloads(changes):
    record, _ = fixture()
    assert parse_trip(json.dumps(record | changes)) is None


def test_unknown_trip_dimensions_remain_null():
    fields = (0, datetime(2023, 1, 10, 8), datetime(2023, 1, 10, 8), None, None, None, None)
    record, _ = trip_record(fields, "f" * 64)
    trip = parse_trip(json.dumps(record))
    assert trip["pickup_zone_id"] is None
    assert trip["trip_distance"] is None
    assert trip["total_amount_cents"] is None


def test_replay_resumes_at_the_first_unacknowledged_trip(tmp_path, monkeypatch):
    file = tmp_path / "trips.parquet"
    contents = b"fixture" * 200_000
    file.write_bytes(contents)
    expected_hash = hashlib.sha256(contents).hexdigest()
    local_time = datetime(2023, 1, 10, 8)
    rows = [(index, local_time, local_time, 1, 1, 0.0, 0.0) for index in (50, 51)]

    def connect():
        batches = iter([rows, []])
        result = SimpleNamespace(fetchmany=lambda _: next(batches))
        return nullcontext(SimpleNamespace(execute=lambda *_: result))

    monkeypatch.setitem(sys.modules, "duckdb", SimpleNamespace(connect=connect))
    monkeypatch.setitem(
        sys.modules, "confluent_kafka", SimpleNamespace(Producer=lambda _: object())
    )
    args = SimpleNamespace(
        file=file,
        start=utc_time("2023-01-10T13:00:00Z"),
        end=utc_time("2023-01-10T14:00:00Z"),
        cursor_file=tmp_path / "cursor.json",
        topic="trips",
        bootstrap_servers="broker",
        rate=None,
        speed=12,
    )
    sent = []

    def publish(_producer, _topic, trip, _timeout):
        source_hash, row_number = trip["trip_id"].split("_")
        assert source_hash == expected_hash
        sent.append(row_number)
        if sent == ["50", "51"]:
            raise taxi_replay.KafkaPublishError("ACK missing")

    monkeypatch.setattr(taxi_replay, "publish_with_ack", publish)
    with pytest.raises(taxi_replay.KafkaPublishError):
        taxi_replay.replay(args, Event())
    assert taxi_replay.replay(args, Event()) == (1, 0, 2)
    assert sent == ["50", "51", "51"]
