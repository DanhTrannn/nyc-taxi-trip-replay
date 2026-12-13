import argparse
from datetime import datetime, timezone
import os

from pyflink.common import Types
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.time import Duration, Time
from pyflink.common.watermark_strategy import WatermarkStrategy
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaOffsetsInitializer, KafkaSource
from pyflink.datastream.functions import ProcessFunction, ProcessWindowFunction
from pyflink.datastream.window import TumblingEventTimeWindows

from trip_schema import parse_trip
from trip_operators import (
    LATE,
    MIN_WATERMARK,
    BatchRows,
    CountTrips,
    CountLate,
    Deduplicate,
    EventTimestampAssigner,
    ProtectFinalizedMinutes,
    configure_checkpoints,
)
from clickhouse_sink import WriteTripRows, add_discarding_sink


class ParseTrips(ProcessFunction):
    def __init__(self, future_skew_seconds):
        self.future_skew_ms = future_skew_seconds * 1000

    def open(self, runtime_context):
        counters = runtime_context.get_metrics_group()
        self.invalid = counters.counter("invalid_events")
        self.future = counters.counter("future_events")

    def process_element(self, raw, context):
        trip = parse_trip(raw)
        kafka_time = context.timestamp()
        if trip is None or kafka_time is None or kafka_time < 0:
            self.invalid.inc()
        elif trip["event_time_ms"] > kafka_time + self.future_skew_ms:
            self.future.inc()
        else:
            yield trip


class CountTripMinute(ProcessWindowFunction):
    def process(self, _key, context, counts):
        minute = datetime.fromtimestamp(context.window().start // 1000, timezone.utc)
        yield {
            "window_start": minute.strftime("%Y-%m-%d %H:%M:%S.000"),
            "trip_count": next(iter(counts)),
        }


def main():
    parser = argparse.ArgumentParser(description="Count completed NYC taxi trips per UTC minute")
    parser.add_argument("--topic", required=True)
    parser.add_argument("--checkpoint", action=argparse.BooleanOptionalAction, default=True)
    parser.add_argument("--bounded", action="store_true")
    parser.add_argument("--finalized-through", type=int, default=MIN_WATERMARK)
    parser.add_argument(
        "--future-skew-seconds", type=int, default=os.environ.get("NYC_FUTURE_SKEW_SECONDS", "15")
    )
    parser.add_argument(
        "--dedup-ttl-seconds", type=int, default=os.environ.get("NYC_DEDUP_TTL_SECONDS", "86400")
    )
    args = parser.parse_args()
    if args.future_skew_seconds < 0 or args.dedup_ttl_seconds <= 0:
        parser.error("future skew must be nonnegative and deduplication TTL must be positive")
    env = StreamExecutionEnvironment.get_execution_environment()
    if args.checkpoint and not args.bounded:
        configure_checkpoints(env)
    source = (
        KafkaSource.builder()
        .set_bootstrap_servers(os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"))
        .set_topics(args.topic)
        .set_group_id(f"nyc-taxi-{args.topic}")
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())
        .set_value_only_deserializer(SimpleStringSchema())
    )
    if args.bounded:
        source.set_bounded(KafkaOffsetsInitializer.latest())
    raw = env.from_source(source.build(), WatermarkStrategy.no_watermarks(), "kafka-events").uid(
        f"nyc-source:{args.topic}"
    )
    trips = (
        raw.process(ParseTrips(args.future_skew_seconds))
        .name("parse-trips")
        .uid("parse-trips")
        .key_by(lambda trip: trip["trip_id"], Types.STRING())
        .process(Deduplicate(args.dedup_ttl_seconds))
        .name("deduplicate-trips")
        .uid("deduplicate-trips")
        .assign_timestamps_and_watermarks(
            WatermarkStrategy.for_bounded_out_of_orderness(Duration.of_seconds(30))
            .with_idleness(Duration.of_minutes(1))
            .with_timestamp_assigner(EventTimestampAssigner())
        )
        .uid("nyc-event-time")
    )
    detail_batches = (
        trips.key_by(lambda _: "nyc", Types.STRING())
        .process(BatchRows())
        .name("batch-trip-events")
        .uid("nyc-batch-trip-events")
    )
    details = detail_batches.map(WriteTripRows("trip_events"), Types.PICKLED_BYTE_ARRAY())
    details.name("write-trip-events").uid("write-trip-events")
    add_discarding_sink(details, "clickhouse-trip-events").set_parallelism(1)
    protected = (
        trips.key_by(lambda _: "nyc", Types.STRING())
        .process(ProtectFinalizedMinutes(args.finalized_through))
        .name("nyc-protect-finalized-minutes")
        .uid("nyc-protect-finalized-minutes")
    )
    counts = (
        protected.key_by(lambda _: "nyc", Types.STRING())
        .window(TumblingEventTimeWindows.of(Time.minutes(1)))
        .allowed_lateness(0)
        .side_output_late_data(LATE)
        .aggregate(CountTrips(), CountTripMinute())
        .name("finalized-minute-kpi")
        .uid("nyc-finalized-minute-kpi")
    )
    minute_batches = (
        counts.key_by(lambda _: "nyc", Types.STRING())
        .process(BatchRows())
        .name("batch-trip-minutes")
        .uid("nyc-batch-trip-minutes")
    )
    rows = minute_batches.map(WriteTripRows("trips_completed_1m"), Types.PICKLED_BYTE_ARRAY())
    rows.name("write-trip-minutes").uid("write-trip-minutes")
    add_discarding_sink(rows, "clickhouse-trip-minutes").set_parallelism(1)
    late = counts.get_side_output(LATE).process(CountLate()).name("nyc-late").uid("nyc-late")
    add_discarding_sink(late, "nyc-discard-late")
    env.execute(f"nyc-taxi-trips-{args.topic}")


if __name__ == "__main__":
    main()
