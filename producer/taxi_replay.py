from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP
import hashlib
from heapq import heappop, heappush
from itertools import islice
import math
import os
from pathlib import Path
from random import Random
import signal
import sys
from threading import Event
import time
from zoneinfo import ZoneInfo

if __package__:
    from .replay_cursor import ReplayCursor
    from .kafka_delivery import KafkaPublishError, publish_batch_with_ack, publish_with_ack
else:
    from replay_cursor import ReplayCursor
    from kafka_delivery import KafkaPublishError, publish_batch_with_ack, publish_with_ack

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


def unsigned_byte(value):
    if value is not None and 0 <= value <= 255 and value % 1 == 0:
        return int(value)
    return None


def to_cents(value):
    if value is not None and math.isfinite(value) and abs(value) < 10**14:
        return int((Decimal(str(value)) * 100).to_integral_value(rounding=ROUND_HALF_UP))
    return None


def trip_record(row, source_hash):
    (
        row_number,
        pickup,
        dropoff,
        pickup_zone,
        dropoff_zone,
        distance,
        total,
        passengers,
        payment,
        tip,
    ) = row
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
        "trip_distance": float(distance)
        if distance is not None and math.isfinite(distance) and distance >= 0
        else None,
        "total_amount_cents": to_cents(total),
        "passenger_count": unsigned_byte(passengers),
        "payment_type": unsigned_byte(payment),
        "tip_amount_cents": to_cents(tip),
    }, end


def schedule_trips(trips, jitter_seconds, seed):
    first_event = None
    pending = []
    random = Random(seed)
    for position, (record, event_time) in enumerate(trips):
        if first_event is None:
            first_event = event_time
        offset = (event_time - first_event).total_seconds()
        if not jitter_seconds:
            yield offset, record
            continue
        while pending and pending[0][0] <= offset:
            due, _, scheduled = heappop(pending)
            yield due, scheduled
        due = offset + random.uniform(0, jitter_seconds)
        heappush(pending, (due, position, record))
    while pending:
        due, _, scheduled = heappop(pending)
        yield due, scheduled


def replay(args, stop):
    import duckdb
    from confluent_kafka import Producer

    digest = hashlib.sha256()
    with args.file.open("rb") as file:
        for block in iter(lambda: file.read(1024 * 1024), b""):
            digest.update(block)
    source_hash = digest.hexdigest()
    scope = f"{source_hash}:{args.start.isoformat()}:{args.end.isoformat()}"
    if args.jitter_seconds:
        scope += f":jitter={args.jitter_seconds.hex()}:seed={args.seed}"
    cursor = ReplayCursor(args.cursor_file, scope, args.topic) if args.cursor_file else None
    resume_at = int(cursor.latest or "0") if cursor else 0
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

    def selected_trips(rows):
        nonlocal rejected
        while batch := rows.fetchmany(1024):
            for row in batch:
                if stop.is_set():
                    return
                try:
                    record, event_time = trip_record(row, source_hash)
                except ValueError:
                    rejected += 1
                    continue
                if args.start <= event_time < args.end:
                    yield record, event_time

    def ready_records(rows):
        nonlocal candidates
        first_due = None
        for due, record in schedule_trips(selected_trips(rows), args.jitter_seconds, args.seed):
            candidates += 1
            if candidates <= resume_at:
                continue
            if first_due is None:
                first_due, pacing_start = due, time.monotonic()
            if args.rate:
                offset = (candidates - resume_at - 1) / args.rate
            else:
                offset = (due - first_due) / args.speed
            remaining = pacing_start + offset - time.monotonic()
            if stop.is_set() or (remaining > 0 and stop.wait(remaining)):
                return
            yield record

    def acknowledge(count):
        nonlocal sent
        previously_sent = sent
        sent += count
        if cursor:
            cursor.latest = str(resume_at + sent)
            cursor.flush()
        if previously_sent // 1000 < sent // 1000:
            print(f"Kafka acknowledged {sent} trips", flush=True)

    try:
        with duckdb.connect() as connection:
            columns = {
                row[0]
                for row in connection.execute(
                    "DESCRIBE SELECT * FROM read_parquet(?)", [str(args.file)]
                ).fetchall()
            }
            extra_columns = ", ".join(
                column if column in columns else "NULL"
                for column in ("passenger_count", "payment_type", "tip_amount")
            )
            rows = connection.execute(
                f"""SELECT file_row_number, tpep_pickup_datetime, tpep_dropoff_datetime,
                          PULocationID, DOLocationID, trip_distance, total_amount, {extra_columns}
                   FROM read_parquet(?, file_row_number = true)
                   WHERE tpep_dropoff_datetime >= ? AND tpep_dropoff_datetime < ?
                   ORDER BY tpep_dropoff_datetime, file_row_number""",
                [
                    str(args.file),
                    local_bounds[0] - timedelta(hours=1),
                    local_bounds[1] + timedelta(hours=1),
                ],
            )
            ready = ready_records(rows)
            if args.delivery_batch_size == 1:
                for record in ready:
                    publish_with_ack(producer, args.topic, record, 12)
                    acknowledge(1)
            else:
                while count := publish_batch_with_ack(
                    producer, args.topic, islice(ready, args.delivery_batch_size), 12
                ):
                    acknowledge(count)
        if not stop.is_set() and resume_at > candidates:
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
    parser.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", "nyc-trips-v2"))
    parser.add_argument(
        "--bootstrap-servers", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    )
    parser.add_argument("--cursor-file", type=Path)
    pacing = parser.add_mutually_exclusive_group()
    pacing.add_argument("--speed", type=float, default=12, help="Historical time multiplier")
    pacing.add_argument("--rate", type=float, help="Maximum offered trips per second")
    parser.add_argument(
        "--jitter-seconds", type=float, default=0.0, help="Random delay in historical seconds"
    )
    parser.add_argument("--seed", type=int, default=0, help="Seed for trip delays")
    parser.add_argument(
        "--delivery-batch-size", type=int, default=1, help="Kafka ACKs per cursor checkpoint"
    )
    args = parser.parse_args()
    if args.start >= args.end:
        parser.error("--from must precede --to")
    rate = args.rate if args.rate is not None else args.speed
    if not math.isfinite(rate) or rate <= 0:
        parser.error("pacing must be positive and finite")
    if not math.isfinite(args.jitter_seconds) or args.jitter_seconds < 0:
        parser.error("--jitter-seconds must be nonnegative and finite")
    if args.jitter_seconds and args.rate is not None:
        parser.error("--jitter-seconds requires speed-based replay")
    if not 1 <= args.delivery_batch_size <= 1000:
        parser.error("--delivery-batch-size must be between 1 and 1000")
    if args.delivery_batch_size > 1 and (args.rate is None or args.delivery_batch_size > args.rate):
        parser.error("--delivery-batch-size above 1 requires --rate at least as high")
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
