import json

import pytest

from producer.events import normalize_event
from schema import parse_event


@pytest.mark.parametrize(
    ("event_id", "accepted"),
    [
        ("", False),
        ("a", True),
        ("a" * 128, True),
        ("a" * 129, False),
        ("A_z-09", True),
        ("has space", False),
        ("ends-with-newline\n", False),
        ("đ", False),
        ("a.b", False),
        (None, False),
    ],
)
def test_producer_and_flink_agree_on_event_id(event_id, accepted):
    fields = {"wiki": "viwiki", "namespace": 0, "type": "edit"}
    source = dict(fields, meta={"id": event_id}, timestamp=1577959205)
    record = dict(fields, event_id=event_id, event_time="2020-01-02T10:00:05Z")

    normalized = normalize_event(source)

    assert (normalized is not None) == accepted
    assert (parse_event(json.dumps(record)) is not None) == accepted
    if accepted:
        assert normalized == record
