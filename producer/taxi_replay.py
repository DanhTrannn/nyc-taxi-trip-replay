from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP
import hashlib
import math
import os
from pathlib import Path
import signal
import sys
from threading import Event
import time
from zoneinfo import ZoneInfo

if __package__:
    from .cursor import Cursor
    from .producer import KafkaPublishError, publish_with_ack
else:
    from cursor import Cursor
    from producer import KafkaPublishError, publish_with_ack

NYC = ZoneInfo("America/New_York")


def utc_time(value: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(
            value.removesuffix("Z") + "+00:00" if value.endswith("Z") else value
        )
        if parsed.utcoffset() == timedelta(0):
            return parsed.astimezone(timezone.utc)
    except ValueError:
        pass
    raise argparse.ArgumentTypeError("use an ISO timestamp with Z or a +00:00 offset")


def local_to_utc(value: datetime) -> datetime:
    earlier = value.replace(tzinfo=NYC, fold=0)
    later = value.replace(tzinfo=NYC, fold=1)
    if earlier.utcoffset() != later.utcoffset():
        raise ValueError("ambiguous or nonexistent New York local time")
    return earlier.astimezone(timezone.utc)


def nullable_zone(value: int | None) -> int | None:
    return value if value is not None and 1 <= value <= 65535 else None


def trip_record(row, source_hash):
    row_number, pickup, dropoff, pickup_zone, dropoff_zone, distance, total = row
    if pickup is None:
        raise ValueError("missing pickup time")
    start = local_to_utc(pickup)
    end = local_to_utc(dropoff)
    if start > end or not 1900 <= start.year <= end.year < 2300:
        raise ValueError("invalid pickup and drop-off timestamps")
    start, end = (
        value.replace(microsecond=value.microsecond // 1000 * 1000) for value in (start, end)
    )
    return {
        "trip_id": f"{source_hash}_{row_number}",
        "pickup_time": start.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "event_time": end.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "pickup_zone_id": nullable_zone(pickup_zone),
        "dropoff_zone_id": nullable_zone(dropoff_zone),
        "duration_seconds": (end - start) // timedelta(seconds=1),
        "trip_distance": distance
        if distance is not None and math.isfinite(distance) and distance >= 0
        else None,
        "total_amount_cents": int(
            (Decimal(str(total)) * 100).to_integral_value(rounding=ROUND_HALF_UP)
        )
        if total is not None and math.isfinite(total) and abs(total) < 10**14
        else None,
    }, end


def replay(args, stop):
    import duckdb
    from confluent_kafka import Producer

    digest = hashlib.sha256()
    with args.file.open("rb") as file:
        for block in iter(lambda: file.read(1024 * 1024), b""):
            digest.update(block)
    source_hash = digest.hexdigest()
    scope = f"{source_hash}:{args.start.isoformat()}:{args.end.isoformat()}"
    cursor = Cursor(args.cursor_file, scope, args.topic) if args.cursor_file else None
    cursor_value = cursor.latest if cursor and cursor.latest is not None else "0"
    if not cursor_value.isascii() or not cursor_value.isdecimal() or len(cursor_value) > 20:
        raise ValueError("invalid replay cursor")
    resume_at = int(cursor_value)
    local_bounds = sorted(
        value.astimezone(NYC).replace(tzinfo=None) for value in (args.start, args.end)
    )
    producer = Producer(
        {
            "bootstrap.servers": args.bootstrap_servers,
            "acks": "all",
            "enable.idempotence": True,
            "message.timeout.ms": 15000,
        }
    )
    sent = rejected = candidates = 0
    first_event = None
    try:
        with duckdb.connect() as connection:
            rows = connection.execute(
                """SELECT file_row_number, tpep_pickup_datetime, tpep_dropoff_datetime,
                          PULocationID, DOLocationID, trip_distance, total_amount
                   FROM read_parquet(?, file_row_number = true)
                   WHERE tpep_dropoff_datetime >= ? AND tpep_dropoff_datetime < ?
                   ORDER BY tpep_dropoff_datetime, file_row_number""",
                [
                    str(args.file),
                    local_bounds[0] - timedelta(hours=1),
                    local_bounds[1] + timedelta(hours=1),
                ],
            )
            while batch := rows.fetchmany(1024):
                for row in batch:
                    if stop.is_set():
                        return sent, rejected, candidates
                    try:
                        record, event_time = trip_record(row, source_hash)
                    except ValueError:
                        rejected += 1
                        continue
                    if not args.start <= event_time < args.end:
                        continue
                    candidates += 1
                    if candidates <= resume_at:
                        continue
                    if first_event is None:
                        first_event, pacing_start = event_time, time.monotonic()
                    offset = (
                        sent / args.rate
                        if args.rate
                        else ((event_time - first_event).total_seconds() / args.speed)
                    )
                    if stop.wait(max(0, pacing_start + offset - time.monotonic())):
                        return sent, rejected, candidates
                    publish_with_ack(producer, args.topic, record, 12)
                    sent += 1
                    if cursor:
                        cursor.latest = str(candidates)
                        cursor.flush()
                    if sent % 1000 == 0:
                        print(f"Kafka acknowledged {sent} trips", flush=True)
        if resume_at > candidates:
            raise ValueError("replay cursor exceeds the selected range")
        return sent, rejected, candidates
    finally:
        if cursor:
            cursor.flush(force=True)


def main() -> int:
    parser = argparse.ArgumentParser(description="Replay NYC TLC Yellow Taxi trips to Kafka")
    parser.add_argument("--file", type=Path, required=True)
    parser.add_argument("--from", dest="start", type=utc_time, required=True)
    parser.add_argument("--to", dest="end", type=utc_time, required=True)
    parser.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", "nyc-trips-v1"))
    parser.add_argument(
        "--bootstrap-servers", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    )
    parser.add_argument("--cursor-file", type=Path)
    pacing = parser.add_mutually_exclusive_group()
    pacing.add_argument("--speed", type=float, default=12, help="Historical time multiplier")
    pacing.add_argument("--rate", type=float, help="Maximum offered trips per second")
    args = parser.parse_args()
    if args.start >= args.end:
        parser.error("--from must precede --to")
    rate = args.rate if args.rate is not None else args.speed
    if not math.isfinite(rate) or rate <= 0:
        parser.error("pacing must be positive and finite")
    stop = Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    try:
        if args.cursor_file:
            from fcntl import LOCK_EX, LOCK_NB, flock

            with args.cursor_file.with_suffix(".lock").open("a") as lock:
                flock(lock, LOCK_EX | LOCK_NB)
                sent, rejected, candidates = replay(args, stop)
        else:
            sent, rejected, candidates = replay(args, stop)
    except (KafkaPublishError, ValueError, OSError) as error:
        print(f"Replay failed: {error}", file=sys.stderr)
        return 1
    print(f"Kafka ACKs={sent}; selected={candidates}; rejected_candidates={rejected}")
    if stop.is_set():
        return 130
    return 0 if candidates else 1


if __name__ == "__main__":
    sys.exit(main())
