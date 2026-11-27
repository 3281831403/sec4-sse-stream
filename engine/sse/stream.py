"""Server-sent event helpers for per-session private message delivery."""

from __future__ import annotations

import re
from typing import Any, Iterable, Mapping

MAX_ID_LENGTH = 40
MAX_SESSION_LENGTH = 24
SEQ_WIDTH = 6

_SESSION_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_-]*$")


def _split_id(event_id: Any) -> tuple[str | None, int | None]:
    if not isinstance(event_id, str):
        return None, None
    if event_id.count(":") != 1:
        return None, None
    session, sequence = event_id.split(":")
    if not _SESSION_RE.match(session):
        return None, None
    if not sequence.isdigit():
        return None, None
    return session, int(sequence)


def _session_state(store: dict, session: str) -> dict:
    sessions = store.setdefault("sessions", {})
    return sessions.setdefault(
        session, {"last_id": None, "used": set(), "events": []}
    )


def parse_event(raw: str | Mapping[str, Any]) -> dict:
    """Parse one event frame into its identifier, type and data."""
    if isinstance(raw, Mapping):
        fields = dict(raw)
    elif isinstance(raw, str):
        fields = {}
        data_lines: list[str] = []
        for line in raw.splitlines():
            if not line or line.startswith(":"):
                continue
            field, separator, value = line.partition(":")
            if not separator:
                continue
            if value.startswith(" "):
                value = value[1:]
            if field == "data":
                data_lines.append(value)
            elif field in ("id", "event"):
                fields[field] = value
        if data_lines:
            fields["data"] = "\n".join(data_lines)
    else:
        raise TypeError("event must be text or a mapping")

    return {
        "id": fields.get("id"),
        "type": fields.get("event") or "message",
        "data": fields.get("data", ""),
    }


def check_id_format(event_id: Any) -> bool:
    """Return whether an event identifier has an acceptable shape."""
    if not isinstance(event_id, str):
        return False
    if event_id.count(":") != 1:
        return False
    session, sequence = event_id.split(":")
    if not _SESSION_RE.match(session):
        return False
    return sequence.isdigit()


def check_monotonic(store: dict, session: str, event_id: str) -> bool:
    """Return whether the identifier may follow the session history."""
    if not check_id_format(event_id):
        return False
    id_session, _ = _split_id(event_id)
    if id_session != session:
        return False
    state = store.get("sessions", {}).get(session)
    if not state:
        return True
    last_id = state.get("last_id")
    if not last_id:
        return True
    return event_id != last_id


def resume_point(last_id: str | None, store: dict, session: str) -> int:
    """Return the index of the first event that follows the resume point."""
    state = store.get("sessions", {}).get(session)
    events = state.get("events", []) if state else []
    if not last_id:
        return 0
    id_session, _ = _split_id(last_id)
    if id_session is None or id_session != session:
        return 0
    for index, event in enumerate(events):
        if event.get("id") == last_id:
            return index
    return 0


def check_session(event_id: str, session: str) -> bool:
    """Return whether the identifier belongs to the given session."""
    if not session:
        return False
    return check_id_format(event_id)


def emit(
    store: dict,
    session: str,
    events: Iterable[Mapping[str, Any]],
    now: Any = None,
) -> list:
    """Push events for one session and return them in delivery order."""
    state = _session_state(store, session)
    emitted: list[dict] = []
    for sequence, item in enumerate(reversed(list(events)), start=1):
        event_id = f"{sequence:0{SEQ_WIDTH}d}"
        record = {
            "id": event_id,
            "type": item.get("type", item.get("event", "message")),
            "data": item.get("data", ""),
            "now": now,
        }
        emitted.append(record)
        state["events"].append(record)
    return emitted


def validate_stream(events: Iterable[Mapping[str, Any]], policy: Mapping[str, Any] | None) -> list[str]:
    """Return the problems found in a batch of events."""
    session = (policy or {}).get("session")
    problems: list[str] = []
    seen: set[str] = set()
    for event in events:
        event_id = event.get("id")
        if not event_id:
            problems.append("missing_id")
            continue
        if event_id in seen:
            problems.append("duplicate_id")
            continue
        seen.add(event_id)
        if not check_id_format(event_id):
            problems.append("malformed_id")
            continue
        if session and not check_session(event_id, session):
            problems.append("cross_session")
    return problems


def stream_batch(connections: Iterable[Mapping[str, Any]], store: dict) -> dict:
    """Process several connections and group the emitted events by session."""
    result: dict[str, list] = {}
    ordered = list(connections)
    if not ordered:
        return result
    session = ordered[0]["session"]
    for connection in ordered:
        events = list(connection.get("events", []))
        start = resume_point(connection.get("last_id"), store, session)
        emitted = emit(store, session, events[start:], connection.get("now"))
        result[connection["session"]] = emitted
    return result