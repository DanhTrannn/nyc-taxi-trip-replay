from pyflink.common import Configuration, Types
from pyflink.common.time import Time
from pyflink.common.watermark_strategy import TimestampAssigner
from pyflink.datastream.checkpointing_mode import CheckpointingMode
from pyflink.datastream.functions import (
    AggregateFunction,
    KeyedProcessFunction,
    ProcessFunction,
)
from pyflink.datastream.output_tag import OutputTag
from pyflink.datastream.state import ListStateDescriptor, StateTtlConfig, ValueStateDescriptor

LATE = OutputTag("late-events", Types.PICKLED_BYTE_ARRAY())
MINUTE_MS = 60_000
MIN_WATERMARK = -(2**63)
END_OF_INPUT = 2**63 - 2


def configure_checkpoints(env):
    config = Configuration()
    config.set_string("restart-strategy.type", "exponential-delay")
    config.set_string("restart-strategy.exponential-delay.initial-backoff", "5 s")
    config.set_string("restart-strategy.exponential-delay.max-backoff", "1 min")
    config.set_string("restart-strategy.exponential-delay.reset-backoff-threshold", "10 min")
    config.set_integer("restart-strategy.exponential-delay.attempts-before-reset-backoff", 8)
    env.configure(config)
    env.enable_checkpointing(5000)
    checkpoint = env.get_checkpoint_config()
    checkpoint.set_checkpointing_mode(CheckpointingMode.EXACTLY_ONCE)
    checkpoint.set_checkpoint_storage_dir("file:///opt/flink/checkpoints")


class Deduplicate(KeyedProcessFunction):
    def __init__(self, ttl_seconds):
        self.ttl_seconds = ttl_seconds

    def open(self, runtime_context):
        ttl = (
            StateTtlConfig.new_builder(Time.seconds(self.ttl_seconds))
            .set_update_type(StateTtlConfig.UpdateType.OnCreateAndWrite)
            .set_state_visibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
            .build()
        )
        descriptor = ValueStateDescriptor("seen-event-id", Types.BOOLEAN())
        descriptor.enable_time_to_live(ttl)
        self.seen = runtime_context.get_state(descriptor)
        self.duplicates = runtime_context.get_metrics_group().counter("duplicate_events")

    def process_element(self, event, _context):
        if self.seen.value():
            self.duplicates.inc()
        else:
            self.seen.update(True)
            yield event


class EventTimestampAssigner(TimestampAssigner):
    def extract_timestamp(self, event, _record_timestamp):
        return event["event_time_ms"]


class BatchRows(KeyedProcessFunction):
    def open(self, runtime_context):
        self.rows = runtime_context.get_list_state(
            ListStateDescriptor("trip-rows", Types.PICKLED_BYTE_ARRAY())
        )
        self.batch = runtime_context.get_state(
            ValueStateDescriptor("trip-batch", Types.TUPLE([Types.INT(), Types.LONG()]))
        )

    def process_element(self, row, context):
        timers = context.timer_service()
        batch = self.batch.value()
        if batch is None:
            count = 0
            deadline = timers.current_processing_time() + 500
            timers.register_processing_time_timer(deadline)
            timers.register_event_time_timer(END_OF_INPUT)
        else:
            count, deadline = batch
        self.rows.add(row)
        if count + 1 == 512:
            yield self.flush(timers, deadline)
        else:
            self.batch.update((count + 1, deadline))

    def on_timer(self, timestamp, context):
        batch = self.batch.value()
        if batch is not None and timestamp in (batch[1], END_OF_INPUT):
            yield self.flush(context.timer_service(), batch[1])

    def flush(self, timers, deadline):
        rows = list(self.rows.get())
        self.rows.clear()
        self.batch.clear()
        timers.delete_processing_time_timer(deadline)
        timers.delete_event_time_timer(END_OF_INPUT)
        return rows


class ProtectFinalizedMinutes(KeyedProcessFunction):
    def __init__(self, finalized_through):
        self.finalized_through = finalized_through

    def open(self, runtime_context):
        self.closed = runtime_context.get_state(
            ValueStateDescriptor("finalized-through", Types.LONG())
        )
        self.late = runtime_context.get_metrics_group().counter("late_events")

    def closed_through(self, timers):
        saved = self.closed.value()
        return max(
            self.finalized_through,
            MIN_WATERMARK if saved is None else saved,
            timers.current_watermark(),
        )

    def process_element(self, event, context):
        end = (event["event_time_ms"] // MINUTE_MS + 1) * MINUTE_MS - 1
        timers = context.timer_service()
        if end <= self.closed_through(timers):
            self.late.inc()
        else:
            timers.register_event_time_timer(end)
            yield event

    def on_timer(self, timestamp, context):
        self.closed.update(max(timestamp, self.closed_through(context.timer_service())))
        return ()


class CountTrips(AggregateFunction):
    def create_accumulator(self):
        return 0

    def add(self, _event, count):
        return count + 1

    def get_result(self, count):
        return count

    def merge(self, left, right):
        return left + right


class CountLate(ProcessFunction):
    def open(self, runtime_context):
        self.late = runtime_context.get_metrics_group().counter("late_events")

    def process_element(self, _event, _context):
        self.late.inc()
        return ()
