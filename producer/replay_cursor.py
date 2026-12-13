import json
import os
from pathlib import Path
import re
import tempfile
import time

CURSOR_FLUSH_SECONDS = 5


def load_cursor(path: Path, scope: str, topic: str) -> str | None:
    try:
        state = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return None
    except ValueError:
        raise ValueError("Replay cursor file is corrupt") from None
    position = state.get("id") if isinstance(state, dict) else None
    if not isinstance(position, str) or not re.fullmatch(r"[0-9]{1,20}", position):
        raise ValueError("Replay cursor file is corrupt")
    if state.get("stream") != scope or state.get("topic") != topic:
        raise ValueError("Replay cursor belongs to a different replay range or Kafka topic")
    return position


def save_cursor(path: Path, scope: str, topic: str, cursor: str) -> None:
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=path.parent, prefix=path.name + ".", delete=False
        ) as output:
            temporary = Path(output.name)
            json.dump({"stream": scope, "topic": topic, "id": cursor}, output)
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


class ReplayCursor:
    def __init__(self, path: Path, scope: str, topic: str):
        self.path = path
        self.scope = scope
        self.topic = topic
        self.saved = self.latest = load_cursor(path, scope, topic)
        self.flush_at = time.monotonic() + CURSOR_FLUSH_SECONDS

    def flush(self, *, force: bool = False) -> None:
        if self.latest is None or self.latest == self.saved:
            return
        if not force and time.monotonic() < self.flush_at:
            return
        try:
            save_cursor(self.path, self.scope, self.topic, self.latest)
        except OSError:
            raise RuntimeError("Could not persist Replay cursor") from None
        self.saved = self.latest
        self.flush_at = time.monotonic() + CURSOR_FLUSH_SECONDS
