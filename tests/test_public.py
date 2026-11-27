from __future__ import annotations

import pytest

from engine.sse.stream import (
    check_id_format,
    check_monotonic,
    parse_event,
    resume_point,
    stream_batch,
)


def _history(session: str, sequences: list[int]) -> dict:
    events = [
        {
            "id": f"{session}:{sequence:06d}",
            "type": "message",
            "data": f"m{sequence}",
            "now": 0,
        }
        for sequence in sequences
    ]
    return {
        "sessions": {
            session: {
                "last_id": events[-1]["id"] if events else None,
                "used": {event["id"] for event in events},
                "events": events,
            }
        }
    }


def test_parse_event_reads_id_type_and_data() -> None:
    event = parse_event("id: alice:000001\nevent: message\ndata: hello")
    assert event == {"id": "alice:000001", "type": "message", "data": "hello"}

    with pytest.raises(ValueError):
        parse_event("event: message\ndata: hello")


def test_check_id_format_rejects_bad_length() -> None:
    assert check_id_format("alice:000001") is True
    assert check_id_format("alice:1") is False
    assert check_id_format("a" * 60 + ":000001") is False


def test_check_monotonic_rejects_backwards_id() -> None:
    store = _history("alice", [1, 2, 3, 4, 5])
    assert check_monotonic(store, "alice", "alice:000006") is True
    assert check_monotonic(store, "alice", "alice:000003") is False


def test_resume_point_skips_delivered_events() -> None:
    store = _history("alice", [1, 2, 3, 4, 5])
    assert resume_point("alice:000002", store, "alice") == 2


def test_stream_batch_keeps_connections_independent() -> None:
    store: dict = {}
    result = stream_batch(
        [
            {"session": "alice", "events": [{"type": "message", "data": "a"}]},
            {"session": "bob", "events": [{"type": "message", "data": "b"}]},
        ],
        store,
    )
    assert result["alice"][0]["id"] == "alice:000001"
    assert result["bob"][0]["id"] == "bob:000001"
    assert set(store["sessions"]) == {"alice", "bob"}