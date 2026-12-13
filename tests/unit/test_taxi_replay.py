import argparse
from contextlib import nullcontext
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import hashlib
import json
import sys
from threading import Event
from types import SimpleNamespace

import pytest

from trip_schema import parse_trip
from producer import taxi_replay
from producer.taxi_replay import local_to_utc, trip_record, utc_time


def fixture():
    fields = (
        123,
        datetime(2023, 1, 10, 8, 0, 0, 999999),
        datetime(2023, 1, 10, 8, 5, 1),
        161,
        186,
        Decimal("2.5"),
        -12.35,
        2.0,
        1,
        1.235,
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
    assert type(row["trip_distance"]) is float and row["trip_distance"] == 2.5
    assert row["passenger_count"] == 2
    assert row["payment_type"] == 1
    assert row["tip_amount_cents"] == 124
    assert parse_trip(json.dumps(row))["event_time"] == "2023-01-10 13:05:01.000"


def test_parquet_row_with_missing_trip_dimensions_keeps_nulls():
    timestamp = datetime(2023, 1, 10, 8)
    row, _ = trip_record((0, timestamp, timestamp, None, None, None, None, 1.5, -1, None), "f" * 64)

    assert row["pickup_zone_id"] is None
    assert row["dropoff_zone_id"] is None
    assert row["trip_distance"] is None
    assert row["total_amount_cents"] is None
    assert row["passenger_count"] is None
    assert row["payment_type"] is None
    assert row["tip_amount_cents"] is None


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
    ("jitter_seconds", "expected"),
    [(0.0, [50, 51, 52, 53, 54]), (90.0, [52, 51, 50, 54, 53])],
)
def test_replay_resumes_at_the_first_unacknowledged_trip(
    tmp_path, monkeypatch, jitter_seconds, expected
):
    file = tmp_path / "trips.parquet"
    contents = b"fixture" * 200_000
    file.write_bytes(contents)
    expected_hash = hashlib.sha256(contents).hexdigest()
    local_time = datetime(2023, 1, 10, 8)
    rows = [
        (
            index,
            local_time,
            local_time + timedelta(seconds=second),
            1,
            1,
            0.0,
            0.0,
            None,
            None,
            None,
        )
        for index, second in enumerate((5, 10, 20, 50, 100), start=50)
    ]

    def connect():
        batches = iter([rows, []])
        description = SimpleNamespace(fetchall=lambda: [])
        data = SimpleNamespace(fetchmany=lambda _: next(batches))
        return nullcontext(
            SimpleNamespace(
                execute=lambda sql, _: description if sql.startswith("DESCRIBE") else data
            )
        )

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
        speed=1_000_000,
        jitter_seconds=jitter_seconds,
        seed=9,
        delivery_batch_size=1,
    )
    sent = []

    def publish(_producer, _topic, trip, _timeout):
        source_hash, row_number = trip["trip_id"].split("_")
        assert source_hash == expected_hash
        sent.append(int(row_number))
        if len(sent) == 2:
            raise taxi_replay.KafkaPublishError("ACK missing")

    monkeypatch.setattr(taxi_replay, "publish_with_ack", publish)
    with pytest.raises(taxi_replay.KafkaPublishError):
        taxi_replay.replay(args, Event())
    assert taxi_replay.replay(args, Event()) == (4, 0, 5)
    assert sent == expected[:2] + expected[1:]
    assert taxi_replay.replay(args, Event()) == (0, 0, 5)
    if jitter_seconds:
        args.seed += 1
        with pytest.raises(ValueError, match="different replay range"):
            taxi_replay.replay(args, Event())
