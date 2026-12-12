from collections.abc import Callable, Iterable, Iterator
from datetime import datetime, timezone
import re

EVENT_ID = re.compile(r"[A-Za-z0-9_-]{1,128}")


def iter_sse_frames(
    lines: Iterable[str | bytes],
    should_stop: Callable[[], bool] = lambda: False,
) -> Iterator[tuple[str | None, str]]:
    data = []
    cursor = None
    for line in lines:
        if should_stop():
            return
        if isinstance(line, bytes):
            line = line.decode("utf-8", errors="replace")
        line = line.rstrip("\r\n")
        if not line:
            if data:
                yield cursor, "\n".join(data)
                data.clear()
            cursor = None
        elif line.startswith("data:"):
            data.append(line[5:].removeprefix(" "))
        elif line.startswith("id:"):
            cursor = line[3:].removeprefix(" ")


def normalize_event(event: object) -> dict[str, str | int] | None:
    if not isinstance(event, dict):
        return None
    wiki, namespace, event_type = event.get("wiki"), event.get("namespace"), event.get("type")
    if wiki != "viwiki" or type(namespace) is not int or namespace != 0 or event_type != "edit":
        return None
    meta = event.get("meta")
    if not isinstance(meta, dict) or meta.get("domain") == "canary":
        return None
    event_id = meta.get("id")
    timestamp = event.get("timestamp")
    if not isinstance(event_id, str) or not EVENT_ID.fullmatch(event_id):
        return None
    if type(timestamp) is not int or timestamp < 0:
        return None
    try:
        utc_time = datetime.fromtimestamp(timestamp, timezone.utc)
    except (OverflowError, OSError, ValueError):
        return None
    if not 1900 <= utc_time.year <= 2299:
        return None
    return dict(
        event_id=event_id,
        event_time=utc_time.isoformat(timespec="seconds").replace("+00:00", "Z"),
        wiki=wiki,
        namespace=namespace,
        type=event_type,
    )


def unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result
