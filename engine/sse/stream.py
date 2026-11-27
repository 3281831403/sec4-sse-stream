"""Server-sent event helpers for per-session private message delivery."""

from __future__ import annotations

import re
from typing import Any, Iterable, Mapping

MAX_ID_LENGTH = 40
MAX_SESSION_LENGTH = 24
SEQ_WIDTH = 6

_SESSION_RE = re.compile(r"[A-Za-z][A-Za-z0-9_-]*")
_SEQUENCE_RE = re.compile(r"[0-9]+")


def _valid_session(session: Any) -> bool:
    return (
        isinstance(session, str)
        and 0 < len(session) <= MAX_SESSION_LENGTH
        and _SESSION_RE.fullmatch(session) is not None
    )


def _split_id(event_id: Any) -> tuple[str | None, int | None]:
    """Return the session and numeric sequence of a valid identifier."""
    if not isinstance(event_id, str):
        return None, None
    if len(event_id) > MAX_ID_LENGTH:
        return None, None
    if event_id.count(":") != 1:
        return None, None
    session, sequence = event_id.split(":")
    if not _valid_session(session):
        return None, None
    if _SEQUENCE_RE.fullmatch(sequence) is None:
        return None, None
    if len(sequence) < SEQ_WIDTH:
        return None, None
    return session, int(sequence)


def _session_state(store: dict, session: str) -> dict:
    sessions = store.setdefault("sessions", {})
    state = sessions.setdefault(
        session, {"last_id": None, "used": set(), "events": []}
    )
    state.setdefault("last_id", None)
    state.setdefault("used", set())
    state.setdefault("events", [])
    return state


def _parse_sequence(event_id: Any, session: str) -> int | None:
    """Return the sequence of an identifier bound to ``session``, else None."""
    id_session, sequence = _split_id(event_id)
    if id_session is None or id_session != session:
        return None
    return sequence


def _last_sequence(state: Mapping[str, Any], session: str) -> int:
    """Return the highest sequence already delivered for a session."""
    sequences: list[int] = []
    last_sequence = _parse_sequence(state.get("last_id"), session)
    if last_sequence is not None:
        sequences.append(last_sequence)
    for used_id in state.get("used", ()):  # be defensive about partial stores
        sequence = _parse_sequence(used_id, session)
        if sequence is not None:
            sequences.append(sequence)
    for event in state.get("events", ()):
        if isinstance(event, Mapping):
            sequence = _parse_sequence(event.get("id"), session)
            if sequence is not None:
                sequences.append(sequence)
    return max(sequences) if sequences else 0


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

    event_id = fields.get("id")
    if not event_id:
        # An event without an identifier cannot be resumed or de-duplicated,
        # so it must never enter a private message stream.
        raise ValueError("event is missing an id")

    return {
        "id": event_id,
        "type": fields.get("event") or fields.get("type") or "message",
        "data": fields.get("data", ""),
    }


def check_id_format(event_id: Any) -> bool:
    """Return whether an event identifier has an acceptable shape."""
    return _split_id(event_id)[0] is not None


def check_monotonic(store: dict, session: str, event_id: str) -> bool:
    """Return whether the identifier may follow the session history."""
    session_sequence = _parse_sequence(event_id, session)
    if session_sequence is None:
        return False
    state = store.get("sessions", {}).get(session)
    if not state:
        return True
    if event_id in (state.get("used") or set()):
        return False
    for event in state.get("events", ()):
        if isinstance(event, Mapping) and event.get("id") == event_id:
            return False
    last_sequence = _parse_sequence(state.get("last_id"), session)
    if last_sequence is None:
        return True
    return session_sequence > last_sequence


def resume_point(last_id: str | None, store: dict, session: str) -> int:
    """Return the index of the first event that follows the resume point."""
    state = store.get("sessions", {}).get(session)
    events = state.get("events", []) if state else []
    if not last_id:
        return 0
    if _parse_sequence(last_id, session) is None:
        # Identifiers from another session are not valid resume tokens.
        return 0
    for index, event in enumerate(events):
        if isinstance(event, Mapping) and event.get("id") == last_id:
            return index + 1
    return 0


def check_session(event_id: str, session: str) -> bool:
    """Return whether the identifier belongs to the given session."""
    if not _valid_session(session):
        return False
    id_session, _sequence = _split_id(event_id)
    return id_session == session


def emit(
    store: dict,
    session: str,
    events: Iterable[Mapping[str, Any]],
    now: Any = None,
) -> list:
    """Push events for one session and return them in delivery order."""
    state = _session_state(store, session)
    sequence = _last_sequence(state, session)
    emitted: list[dict] = []
    for item in events:
        sequence += 1
        event_id = f"{session}:{sequence:0{SEQ_WIDTH}d}"
        record = {
            "id": event_id,
            "type": item.get("type") or item.get("event") or "message",
            "data": item.get("data", ""),
            "now": now,
        }
        emitted.append(record)
        state["events"].append(record)
        state["used"].add(event_id)
        state["last_id"] = event_id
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
        if isinstance(event_id, str) and event_id in seen:
            problems.append("duplicate_id")
            continue
        if isinstance(event_id, str):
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
    for connection in connections:
        session = connection["session"]
        events = list(connection.get("events", []))
        start = resume_point(connection.get("last_id"), store, session)
        emitted = emit(store, session, events[start:], connection.get("now"))
        result.setdefault(session, []).extend(emitted)
    return result
