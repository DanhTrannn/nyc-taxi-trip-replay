import json

import pytest

from producer import replay_cursor
from producer.replay_cursor import ReplayCursor, load_cursor


def test_existing_cursor_format_resumes_and_saves_next_position(tmp_path):
    path = tmp_path / "trips.json"
    path.write_text('{"stream": "file-and-range", "topic": "nyc-trips", "id": "12"}')
    cursor = ReplayCursor(path, "file-and-range", "nyc-trips")
    assert cursor.latest == "12"
    cursor.latest = "13"
    cursor.flush(force=True)
    assert json.loads(path.read_text()) == {
        "stream": "file-and-range",
        "topic": "nyc-trips",
        "id": "13",
    }


def test_cursor_coalesces_saves_and_flushes_at_shutdown(tmp_path, monkeypatch):
    now = 100
    monkeypatch.setattr(replay_cursor.time, "monotonic", lambda: now)
    path = tmp_path / "trips.json"
    cursor = ReplayCursor(path, "scope", "nyc-trips")
    for position in ("1", "2"):
        cursor.latest = position
        cursor.flush()
    assert not path.exists()

    now += replay_cursor.CURSOR_FLUSH_SECONDS
    cursor.flush()
    assert load_cursor(path, "scope", "nyc-trips") == "2"

    cursor.latest = "3"
    cursor.flush(force=True)
    assert load_cursor(path, "scope", "nyc-trips") == "3"


@pytest.mark.parametrize("position", ["-1", "NaN", 12, "５", "1" * 21])
def test_cursor_rejects_invalid_positions(tmp_path, position):
    path = tmp_path / "trips.json"
    path.write_text(json.dumps({"stream": "scope", "topic": "nyc-trips", "id": position}))

    with pytest.raises(ValueError, match="Replay cursor file is corrupt"):
        load_cursor(path, "scope", "nyc-trips")


@pytest.mark.parametrize(("scope", "topic"), [("other", "nyc-trips"), ("scope", "other")])
def test_cursor_rejects_a_changed_range_or_topic(tmp_path, scope, topic):
    path = tmp_path / "trips.json"
    path.write_text('{"stream": "scope", "topic": "nyc-trips", "id": "12"}')

    with pytest.raises(ValueError, match="different replay range or Kafka topic"):
        load_cursor(path, scope, topic)
