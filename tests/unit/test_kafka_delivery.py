from unittest.mock import Mock

import pytest

from producer.kafka_delivery import KafkaPublishError, publish_with_ack


@pytest.mark.parametrize("delivery_error", [None, "broker rejected the record"])
def test_delivery_waits_for_kafka_ack(delivery_error):
    producer = Mock()

    def finish_delivery(_timeout):
        callback = producer.produce.call_args.kwargs["on_delivery"]
        callback(delivery_error, None)

    producer.poll.side_effect = finish_delivery
    record = {"trip_id": "example"}
    if delivery_error is None:
        publish_with_ack(producer, "nyc-trips", record, 1)
    else:
        with pytest.raises(KafkaPublishError, match="Kafka delivery failed before ACK"):
            publish_with_ack(producer, "nyc-trips", record, 1)
    assert producer.produce.call_args.args == ("nyc-trips", b'{"trip_id":"example"}')
    producer.poll.assert_called_once()
