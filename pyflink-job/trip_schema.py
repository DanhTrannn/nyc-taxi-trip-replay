from datetime import datetime, timedelta, timezone
import json
import math
import re

LEGACY_TRIP_FIELDS = {
    "trip_id",
    "pickup_time",
    "event_time",
    "pickup_zone_id",
    "dropoff_zone_id",
    "duration_seconds",
    "trip_distance",
    "total_amount_cents",
}
TRIP_DIMENSIONS = {"passenger_count", "payment_type", "tip_amount_cents"}
TRIP_FIELDS = LEGACY_TRIP_FIELDS | TRIP_DIMENSIONS
TRIP_ID = re.compile(r"[0-9a-f]{64}_[0-9]{1,20}")
UTC_MILLISECOND = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{3}Z")


def reject_json_constant(_value: str) -> None:
    raise ValueError("invalid JSON number")


def unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result


def read_timestamp(value):
    if not isinstance(value, str) or not UTC_MILLISECOND.fullmatch(value):
        raise ValueError("expected a UTC timestamp with three fractional digits")
    parsed = datetime.fromisoformat(value[:-1] + "+00:00")
    if not 1900 <= parsed.year < 2300:
        raise ValueError("timestamp outside the ClickHouse range")
    return parsed


def parse_trip(raw):
    try:
        row = json.loads(raw, object_pairs_hook=unique_object, parse_constant=reject_json_constant)
        if not isinstance(row, dict):
            return None
        if row.keys() == LEGACY_TRIP_FIELDS:
            row.update(dict.fromkeys(TRIP_DIMENSIONS))
        elif row.keys() != TRIP_FIELDS:
            return None
        if not isinstance(row["trip_id"], str) or not TRIP_ID.fullmatch(row["trip_id"]):
            return None
        pickup = read_timestamp(row["pickup_time"])
        event = read_timestamp(row["event_time"])
        duration = row["duration_seconds"]
        if (
            pickup > event
            or type(duration) is not int
            or not 0 <= duration < 2**32
            or duration != (event - pickup) // timedelta(seconds=1)
        ):
            return None
        for zone in (row["pickup_zone_id"], row["dropoff_zone_id"]):
            if zone is not None and (type(zone) is not int or not 1 <= zone <= 65535):
                return None
        distance = row["trip_distance"]
        if distance is not None and (
            type(distance) not in (int, float) or not math.isfinite(distance) or distance < 0
        ):
            return None
        for name in ("passenger_count", "payment_type"):
            value = row[name]
            if value is not None and (type(value) is not int or not 0 <= value <= 255):
                return None
        for name in ("total_amount_cents", "tip_amount_cents"):
            value = row[name]
            if value is not None and (type(value) is not int or not -(2**63) <= value < 2**63):
                return None
        return {
            **row,
            "pickup_time": pickup.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
            "event_time": event.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
            "event_time_ms": (event - datetime(1970, 1, 1, tzinfo=timezone.utc))
            // timedelta(milliseconds=1),
        }
    except (TypeError, ValueError, OverflowError, RecursionError):
        return None
