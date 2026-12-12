from datetime import datetime, timezone
import json
import os
from pathlib import Path
import tempfile
import time
from typing import TypeGuard

CURSOR_FLUSH_SECONDS = 5


def valid_cursor(cursor: object) -> TypeGuard[str]:
    return (
        isinstance(cursor, str)
        and bool(cursor)
        and cursor.isprintable()
        and not cursor[0].isspace()
        and "\ufffd" not in cursor
    )


def load_cursor(path: Path, stream: str, topic: str) -> str | None:
    try:
        state = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return None
    except ValueError:
        raise ValueError("SSE cursor file is corrupt") from None
    if not isinstance(state, dict) or not valid_cursor(state.get("id")):
        raise ValueError("SSE cursor file is corrupt")
    if state.get("stream") != stream or state.get("topic") != topic:
        raise ValueError("SSE cursor belongs to a different stream or Kafka topic")
    return state["id"]


def save_cursor(path: Path, stream: str, topic: str, cursor: str) -> None:
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=path.parent, prefix=path.name + ".", delete=False
        ) as output:
            temporary = Path(output.name)
            json.dump({"stream": stream, "topic": topic, "id": cursor}, output)
            output.flush()
            os.fsync(output.fileno())
        os.replace(temporary, path)
        directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


class Cursor:
    def __init__(self, path: Path, stream: str, topic: str):
        self.path = path
        self.stream = stream
        self.topic = topic
        self.saved = self.latest = load_cursor(path, stream, topic)
        self.flush_at = time.monotonic() + CURSOR_FLUSH_SECONDS

    def flush(self, *, force: bool = False) -> None:
        if self.latest is None or self.latest == self.saved:
            return
        if not force and time.monotonic() < self.flush_at:
            return
        try:
            save_cursor(self.path, self.stream, self.topic, self.latest)
        except OSError:
            raise RuntimeError("Could not persist SSE cursor") from None
        self.saved = self.latest
        self.flush_at = time.monotonic() + CURSOR_FLUSH_SECONDS

    def reject(self, reason: str, frame_cursor: str | None) -> None:
        entry = {"error_code": reason, "observed_at": datetime.now(timezone.utc).isoformat()}
        try:
            with self.path.with_suffix(".dead-letter.jsonl").open("a", encoding="utf-8") as output:
                output.write(json.dumps(entry) + "\n")
                output.flush()
                os.fsync(output.fileno())
        except OSError:
            raise RuntimeError("Could not persist SSE dead letter") from None
        if valid_cursor(frame_cursor):
            self.latest = frame_cursor
