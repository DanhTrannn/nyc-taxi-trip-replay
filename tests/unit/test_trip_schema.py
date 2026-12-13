import json

import pytest

from trip_schema import parse_trip


def trip_payload():
    return {
        "trip_id": f"{'a' * 64}_123",
        "pickup_time": "2023-01-10T13:00:00.999Z",
        "event_time": "2023-01-10T13:05:01.000Z",
        "pickup_zone_id": 161,
        "dropoff_zone_id": 186,
        "duration_seconds": 300,
        "trip_distance": 2.5,
        "total_amount_cents": -1235,
    }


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
    record = trip_payload()
    assert parse_trip(json.dumps(record | changes)) is None


def test_unknown_trip_dimensions_remain_null():
    record = trip_payload() | {
        "pickup_zone_id": None,
        "trip_distance": None,
        "total_amount_cents": None,
    }
    trip = parse_trip(json.dumps(record))
    assert trip["pickup_zone_id"] is None
    assert trip["trip_distance"] is None
    assert trip["total_amount_cents"] is None
    assert trip["passenger_count"] is None
    assert trip["payment_type"] is None
    assert trip["tip_amount_cents"] is None


@pytest.mark.parametrize(
    "changes",
    [{}, {"passenger_count": 256}, {"payment_type": True}, {"tip_amount_cents": 0.2}],
)
def test_v2_trip_dimensions_must_be_nullable_integers(changes):
    dimensions = {"passenger_count": 2, "payment_type": 1, "tip_amount_cents": -500}
    trip = parse_trip(json.dumps(trip_payload() | dimensions | changes))
    if changes:
        assert trip is None
    else:
        assert {key: trip[key] for key in dimensions} == dimensions


def test_partial_v2_contract_is_rejected():
    assert parse_trip(json.dumps(trip_payload() | {"passenger_count": 2})) is None


def test_trip_schema_rejects_duplicate_json_keys():
    payload = json.dumps(trip_payload()).replace(
        '"duration_seconds": 300', '"duration_seconds": 300, "duration_seconds": 300'
    )
    assert parse_trip(payload) is None
