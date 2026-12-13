from __future__ import annotations

import json
import time
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from confluent_kafka import Producer


class KafkaPublishError(Exception):
    pass


def publish_with_ack(
    producer: Producer, topic: str, record: dict[str, str | int], timeout: float
) -> None:
    result = {"done": False, "error": None}

    def delivered(error, _message):
        result["error"] = error
        result["done"] = True

    producer.produce(
        topic, json.dumps(record, separators=(",", ":")).encode(), on_delivery=delivered
    )
    deadline = time.monotonic() + timeout
    while not result["done"]:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise KafkaPublishError("Kafka ACK timed out; delivery outcome may be ambiguous")
        producer.poll(min(remaining, 0.2))
    if result["error"]:
        raise KafkaPublishError("Kafka delivery failed before ACK")
