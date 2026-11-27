from __future__ import annotations

import pytest

from engine.sse.stream import (
    check_id_format,
    check_monotonic,
    check_session,
    emit,
    parse_event,
    resume_point,
    stream_batch,
    validate_stream,
)


def _store_for(session: str, count: int) -> dict:
    store: dict = {}
    emit(store, session, [{"data": f"m{i}"} for i in range(1, count + 1)])
    return store


def test_emit_assigns_monotonic_session_scoped_ids() -> None:
    store: dict = {}
    first = emit(store, "alice", [{"data": "a"}, {"data": "b"}])
    assert [e["id"] for e in first] == ["alice:000001", "alice:000002"]
    assert [e["data"] for e in first] == ["a", "b"]
    second = emit(store, "alice", [{"data": "c"}], now=1)
    assert second[0]["id"] == "alice:000003"
    assert store["sessions"]["alice"]["last_id"] == "alice:000003"
    assert store["sessions"]["alice"]["used"] == {
        "alice:000001",
        "alice:000002",
        "alice:000003",
    }


def test_emit_continues_after_loaded_history() -> None:
    store = _store_for("alice", 3)
    emitted = emit(store, "alice", [{"data": "next"}])
    assert emitted[0]["id"] == "alice:000004"
    assert len(store["sessions"]["alice"]["events"]) == 4


def test_check_monotonic_rejects_used_and_equal_ids() -> None:
    store = _store_for("alice", 2)
    assert check_monotonic(store, "alice", "alice:000003") is True
    assert check_monotonic(store, "alice", "alice:000002") is False
    assert check_monotonic(store, "alice", "alice:000001") is False
    assert check_monotonic(store, "alice", "bob:000001") is False


def test_check_id_format_enforces_length_and_width() -> None:
    assert check_id_format("alice:000001") is True
    assert check_id_format("alice:0000") is False  # narrower than the id width
    assert check_id_format("alice:0000001") is True  # may widen past 6 digits
    assert check_id_format("a" * 30 + ":000001") is False  # exceeds max length
    assert check_id_format("alice:") is False
    assert check_id_format("alice:00000a") is False
    assert check_id_format(None) is False


def test_check_session_binds_id_to_session() -> None:
    assert check_session("alice:000001", "alice") is True
    assert check_session("bob:000001", "alice") is False
    assert check_session("alice:000001", "bob") is False
    assert check_session("alice:000001", "") is False


def test_resume_point_returns_next_event_and_rejects_foreign_ids() -> None:
    store = _store_for("alice", 5)
    assert resume_point(None, store, "alice") == 0
    assert resume_point("alice:000002", store, "alice") == 2
    assert resume_point("alice:000005", store, "alice") == 5
    # A marker from another session is not accepted as a resume token.
    assert resume_point("bob:000002", store, "alice") == 0
    # No history for the session means there is nothing to skip.
    assert resume_point("carol:000001", store, "carol") == 0


def test_reconnect_does_not_repeat_delivered_ids() -> None:
    store = _store_for("alice", 3)
    replayed = stream_batch(
        [
            {"session": "alice", "events": [{"data": f"m{i}"} for i in range(1, 6)],
             "last_id": "alice:000003"},
        ],
        store,
    )
    assert [e["id"] for e in replayed["alice"]] == ["alice:000004", "alice:000005"]
    tracked = list(store["sessions"]["alice"]["events"])
    assert len({event["id"] for event in tracked}) == len(tracked)


def test_stream_batch_keeps_sessions_independent() -> None:
    store: dict = {}
    result = stream_batch(
        [
            {"session": "alice", "events": [{"data": "a1"}, {"data": "a2"}]},
            {"session": "bob", "events": [{"data": "b1"}]},
            {"session": "alice", "events": [{"data": "a3"}]},
        ],
        store,
    )
    assert [e["id"] for e in result["alice"]] == [
        "alice:000001",
        "alice:000002",
        "alice:000003",
    ]
    assert [e["id"] for e in result["bob"]] == ["bob:000001"]
    assert set(store["sessions"]) == {"alice", "bob"}
    assert store["sessions"]["alice"]["last_id"] == "alice:000003"
    assert store["sessions"]["bob"]["last_id"] == "bob:000001"


def test_validate_stream_flags_all_problem_kinds() -> None:
    events = [
        {"id": "alice:000001", "data": "ok"},
        {"data": "no id"},
        {"id": "alice:000001", "data": "dup"},
        {"id": "alice:1", "data": "malformed"},
        {"id": "bob:000002", "data": "other session"},
    ]
    assert validate_stream(events, {"session": "alice"}) == [
        "missing_id",
        "duplicate_id",
        "malformed_id",
        "cross_session",
    ]


def test_parse_event_reads_id_type_and_data() -> None:
    assert parse_event("id: alice:000001\nevent: private\ndata: hi") == {
        "id": "alice:000001",
        "type": "private",
        "data": "hi",
    }
    assert parse_event({"id": "alice:000001", "type": "private", "data": "hi"}) == {
        "id": "alice:000001",
        "type": "private",
        "data": "hi",
    }
    with pytest.raises(ValueError):
        parse_event("event: message\ndata: hi")
    with pytest.raises(ValueError):
        parse_event({"data": "hi"})
