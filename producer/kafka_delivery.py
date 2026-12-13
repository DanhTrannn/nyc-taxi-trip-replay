from __future__ import annotations

import json
import time
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from confluent_kafka import Producer


class KafkaPublishError(Exception):
    pass


def publish_with_ack(producer: Producer, topic: str, record: dict, timeout: float) -> None:
    publish_batch_with_ack(producer, topic, [record], timeout)


def publish_batch_with_ack(producer: Producer, topic: str, records, timeout: float) -> int:
    pending = offered = 0
    error_received = False

    def delivered(error, _message):
        nonlocal pending, error_received
        pending -= 1
        error_received |= error is not None

    for record in records:
        producer.produce(
            topic, json.dumps(record, separators=(",", ":")).encode(), on_delivery=delivered
        )
        pending += 1
        offered += 1
    deadline = time.monotonic() + timeout
    while pending and not error_received:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise KafkaPublishError("Kafka ACK timed out; delivery outcome may be ambiguous")
        producer.poll(min(remaining, 0.2))
    if error_received:
        raise KafkaPublishError("Kafka delivery failed before ACK")
    return offered
