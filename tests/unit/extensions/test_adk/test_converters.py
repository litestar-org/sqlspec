"""Unit tests for ADK session/event converters and scoped state helpers.

Tests the NEW contract specified in Chapter 1 of the ADK Clean-Break Overhaul:
- StoredEvent has exactly 7 keys (id, app_name, user_id, session_id, invocation_id, timestamp, event_data)
- event_to_record takes (event, app_name, user_id, session_id)
- record_to_event uses Event.model_validate for full round-trip fidelity
- filter_temp_state, split_scoped_state, merge_scoped_state for scoped state handling
- session_to_record strips temp: keys from state
"""

import importlib.util
from datetime import UTC, datetime, timedelta, timezone
from typing import cast

import pytest

if importlib.util.find_spec("google.genai") is None or importlib.util.find_spec("google.adk") is None:
    pytest.skip("google-adk not installed", allow_module_level=True)

from google.adk.events.event import Event
from google.adk.events.event_actions import EventActions
from google.adk.sessions.session import Session
from google.genai import types

from sqlspec.extensions.adk.converters import (
    compute_update_marker,
    event_to_record,
    filter_temp_state,
    merge_scoped_state,
    record_to_event,
    record_to_session,
    session_to_record,
    split_scoped_state,
)

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_event(
    *,
    event_id: str = "evt-1",
    invocation_id: str = "inv-1",
    author: str = "user",
    text: str | None = None,
    state_delta: dict | None = None,
    branch: str | None = None,
    isolation_scope: str | None = None,
    partial: bool | None = None,
    turn_complete: bool | None = None,
    custom_metadata: dict | None = None,
) -> Event:
    content = types.Content(parts=[types.Part(text=text)]) if text is not None else None
    actions = EventActions(state_delta=state_delta or {})
    return Event(
        id=event_id,
        invocation_id=invocation_id,
        author=author,
        content=content,
        actions=actions,
        timestamp=datetime(2024, 1, 15, 12, 0, 0, tzinfo=UTC).timestamp(),
        branch=branch,
        isolation_scope=isolation_scope,
        partial=partial,
        turn_complete=turn_complete,
        custom_metadata=custom_metadata,
    )


def _make_session(
    *, session_id: str = "session-1", app_name: str = "test-app", user_id: str = "user-1", state: "dict | None" = None
) -> Session:
    return Session(
        id=session_id,
        app_name=app_name,
        user_id=user_id,
        state=state or {},
        last_update_time=datetime(2024, 1, 15, 12, 0, 0, tzinfo=UTC).timestamp(),
    )


# ---------------------------------------------------------------------------
# filter_temp_state
# ---------------------------------------------------------------------------


def test_filter_temp_state_removes_temp_keys() -> None:
    """temp:-prefixed keys are removed; all other keys are kept."""
    state = {"x": 1, "temp:y": 2, "app:z": 3, "user:w": 4}
    result = filter_temp_state(state)
    assert result == {"x": 1, "app:z": 3, "user:w": 4}


def test_filter_temp_state_empty_dict() -> None:
    """Empty dict returns empty dict."""
    assert filter_temp_state({}) == {}


def test_filter_temp_state_all_temp_keys() -> None:
    """Dict with only temp: keys returns empty dict."""
    state = {"temp:a": 1, "temp:b": 2, "temp:": 3}
    assert filter_temp_state(state) == {}


def test_filter_temp_state_no_temp_keys() -> None:
    """Dict with no temp: keys is returned unchanged."""
    state = {"x": 1, "app:y": 2, "user:z": 3}
    result = filter_temp_state(state)
    assert result == state


def test_filter_temp_state_does_not_mutate_input() -> None:
    """Input dict is not mutated."""
    state = {"key": "v", "temp:remove": "gone"}
    original = dict(state)
    filter_temp_state(state)
    assert state == original


# ---------------------------------------------------------------------------
# split_scoped_state
# ---------------------------------------------------------------------------


def test_split_scoped_state_separates_buckets() -> None:
    """app:, user:, and plain keys go into the correct buckets."""
    state = {"app:shared": "a", "user:profile": "u", "session_key": "s", "another": "v"}
    app, user, session = split_scoped_state(state)
    assert app == {"app:shared": "a"}
    assert user == {"user:profile": "u"}
    assert session == {"session_key": "s", "another": "v"}


def test_split_scoped_state_empty() -> None:
    """Empty state produces three empty dicts."""
    app, user, session = split_scoped_state({})
    assert app == {}
    assert user == {}
    assert session == {}


def test_split_scoped_state_only_app_keys() -> None:
    """State with only app: keys puts everything in app bucket."""
    state = {"app:x": 1, "app:y": 2}
    app, user, session = split_scoped_state(state)
    assert app == {"app:x": 1, "app:y": 2}
    assert user == {}
    assert session == {}


def test_split_scoped_state_only_user_keys() -> None:
    """State with only user: keys puts everything in user bucket."""
    state = {"user:a": "one", "user:b": "two"}
    app, user, session = split_scoped_state(state)
    assert app == {}
    assert user == {"user:a": "one", "user:b": "two"}
    assert session == {}


def test_split_scoped_state_only_session_keys() -> None:
    """State with no prefix puts everything in session bucket."""
    state = {"key1": 1, "key2": 2}
    app, user, session = split_scoped_state(state)
    assert app == {}
    assert user == {}
    assert session == {"key1": 1, "key2": 2}


def test_split_scoped_state_preserves_full_key_names() -> None:
    """Keys are not stripped of their prefix in the returned buckets."""
    state = {"app:my_key": "val", "user:my_key": "val2"}
    app, user, _ = split_scoped_state(state)
    assert "app:my_key" in app
    assert "user:my_key" in user


# ---------------------------------------------------------------------------
# merge_scoped_state
# ---------------------------------------------------------------------------


def test_merge_scoped_state_combines_all_buckets() -> None:
    """All three buckets appear in the merged result."""
    merged = merge_scoped_state(session_state={"key": "s"}, app_state={"app:x": "a"}, user_state={"user:y": "u"})
    assert merged == {"key": "s", "app:x": "a", "user:y": "u"}


def test_merge_scoped_state_overlay_priority_app_over_session() -> None:
    """app_state overlays session_state for the same key."""
    merged = merge_scoped_state(session_state={"app:x": "old"}, app_state={"app:x": "new"})
    assert merged["app:x"] == "new"


def test_merge_scoped_state_overlay_priority_user_over_session() -> None:
    """user_state overlays session_state for the same key."""
    merged = merge_scoped_state(session_state={"user:y": "session_val"}, user_state={"user:y": "user_val"})
    assert merged["user:y"] == "user_val"


def test_merge_scoped_state_no_app_no_user() -> None:
    """Merging without app_state or user_state returns session_state copy."""
    session = {"key": "v", "other": 42}
    merged = merge_scoped_state(session_state=session)
    assert merged == session


def test_merge_scoped_state_empty_session_state() -> None:
    """Empty session_state with app/user state returns combined app+user keys."""
    merged = merge_scoped_state(session_state={}, app_state={"app:a": 1}, user_state={"user:b": 2})
    assert merged == {"app:a": 1, "user:b": 2}


def test_merge_scoped_state_does_not_mutate_session_state() -> None:
    """Input session_state dict is not mutated."""
    session = {"key": "v"}
    original = dict(session)
    merge_scoped_state(session_state=session, app_state={"app:x": 1})
    assert session == original


def test_merge_scoped_state_accepts_explicit_empty_app_state() -> None:
    app_state: dict[str, object] = {}
    merged = merge_scoped_state(session_state={"session": "value"}, app_state=app_state)
    assert merged == {"session": "value"}


def test_merge_scoped_state_accepts_explicit_empty_user_state() -> None:
    user_state: dict[str, object] = {}
    merged = merge_scoped_state(session_state={"session": "value"}, user_state=user_state)
    assert merged == {"session": "value"}


def test_compute_update_marker_normalizes_naive_datetime_to_utc() -> None:
    marker = compute_update_marker(datetime(2024, 1, 15, 12, 0, 0))
    assert marker == "2024-01-15T12:00:00.000000+00:00"


def test_compute_update_marker_normalizes_aware_datetime_to_utc() -> None:
    eastern = timezone(timedelta(hours=-5))
    marker = compute_update_marker(datetime(2024, 1, 15, 7, 0, 0, tzinfo=eastern))
    assert marker == "2024-01-15T12:00:00.000000+00:00"


# ---------------------------------------------------------------------------
# event_to_record — signature and structure
# ---------------------------------------------------------------------------


def test_event_to_record_clean_break_keys() -> None:
    """StoredEvent has exactly the clean-break indexed fields plus event_data."""
    event = _make_event()
    record = event_to_record(event, "app", "u1", "session-1")
    assert set(record.keys()) == {"id", "app_name", "user_id", "session_id", "invocation_id", "timestamp", "event_data"}


def test_event_to_record_rejects_old_two_arg_signature() -> None:
    """event_to_record rejects the old session-only identity signature."""
    event = _make_event()
    with pytest.raises(TypeError):
        event_to_record(event, "session-1")  # type: ignore[call-arg]


def test_event_to_record_session_id_stored_correctly() -> None:
    """session_id in the record matches the argument passed."""
    event = _make_event(invocation_id="inv-abc", author="model")
    record = event_to_record(event, "app", "u1", "my-session-id")
    assert record["session_id"] == "my-session-id"


def test_event_to_record_indexed_fields_match_event() -> None:
    """Indexed scalar columns match the source event and context identity."""
    event = _make_event(event_id="evt-xyz", invocation_id="inv-xyz", author="tool")
    record = event_to_record(event, "app", "u1", "s1")
    assert record["id"] == "evt-xyz"
    assert record["app_name"] == "app"
    assert record["user_id"] == "u1"
    assert record["session_id"] == "s1"
    assert record["invocation_id"] == "inv-xyz"
    assert isinstance(record["timestamp"], datetime)
    assert record["event_data"]["author"] == "tool"


def test_event_to_record_event_data_matches_model_dump() -> None:
    """event_data in the record equals event.model_dump(exclude_none=True, mode='json')."""
    event = _make_event(text="hello", state_delta={"key": "val"}, custom_metadata={"foo": "bar"})
    record = event_to_record(event, "app", "u1", "s1")
    expected_json = event.model_dump(exclude_none=True, mode="json")
    assert record["event_data"] == expected_json


def test_event_to_record_omits_assigned_none_actions() -> None:
    """A defensive assigned-None actions value is not persisted as actions:null."""
    event = _make_event()
    event.actions = None  # type: ignore[assignment]

    record = event_to_record(event, "app", "u1", "s1")

    assert "actions" not in record["event_data"]


def test_event_to_record_event_data_is_dict() -> None:
    """event_data field is a plain dict (not bytes, not string)."""
    event = _make_event()
    record = event_to_record(event, "app", "u1", "s1")
    assert isinstance(record["event_data"], dict)


def test_event_to_record_actions_in_event_data_is_structured() -> None:
    """Actions are stored as structured JSON dict in event_data, not as raw bytes."""
    event = _make_event(state_delta={"x": "y"})
    record = event_to_record(event, "app", "u1", "s1")
    event_data = record["event_data"]
    # actions should be a dict in the JSON blob
    if "actions" in event_data:
        assert isinstance(event_data["actions"], dict)


def test_event_to_record_timestamp_is_datetime() -> None:
    """timestamp column is a datetime object with timezone."""
    event = _make_event()
    record = event_to_record(event, "app", "u1", "s1")
    assert isinstance(record["timestamp"], datetime)
    assert record["timestamp"].tzinfo is not None


# ---------------------------------------------------------------------------
# record_to_event — full round-trip fidelity
# ---------------------------------------------------------------------------


def test_record_to_event_full_roundtrip_basic() -> None:
    """Event -> record -> Event produces an identical object for basic fields."""
    original = _make_event(event_id="evt-rt", invocation_id="inv-rt", author="model")
    record = event_to_record(original, "app", "u1", "s1")
    restored = record_to_event(record)

    assert restored.id == original.id
    assert restored.invocation_id == original.invocation_id
    assert restored.author == original.author


def test_record_to_event_roundtrip_preserves_content() -> None:
    """Content (parts) survives the round-trip."""
    original = _make_event(text="hello world", author="model")
    record = event_to_record(original, "app", "u1", "s1")
    restored = record_to_event(record)

    assert restored.content is not None
    assert restored.content.parts is not None
    assert restored.content.parts[0].text == "hello world"


def test_record_to_event_roundtrip_preserves_actions() -> None:
    """EventActions (state_delta) survives the round-trip."""
    original = _make_event(state_delta={"key": "v1", "other": 42})
    record = event_to_record(original, "app", "u1", "s1")
    restored = record_to_event(record)

    assert restored.actions is not None
    assert restored.actions.state_delta == {"key": "v1", "other": 42}


def test_record_to_event_roundtrip_preserves_custom_metadata() -> None:
    """custom_metadata survives the round-trip."""
    original = _make_event(custom_metadata={"tag": "v2", "score": 0.9})
    record = event_to_record(original, "app", "u1", "s1")
    restored = record_to_event(record)

    assert restored.custom_metadata == {"tag": "v2", "score": 0.9}


def test_record_to_event_roundtrip_preserves_branch() -> None:
    """branch field survives the round-trip."""
    original = _make_event(branch="feature-branch")
    record = event_to_record(original, "app", "u1", "s1")
    restored = record_to_event(record)

    assert restored.branch == "feature-branch"


def test_record_to_event_roundtrip_preserves_isolation_scope() -> None:
    """isolation_scope survives the round-trip."""
    original = _make_event(isolation_scope="scope-1")
    record = event_to_record(original, "app", "u1", "s1")
    restored = record_to_event(record)

    assert restored.isolation_scope == "scope-1"


def test_record_to_event_normalizes_actions_null_to_default() -> None:
    """Legacy or external actions:null payloads are normalized before ADK validation."""
    original = _make_event(state_delta={"key": "v1"})
    record = event_to_record(original, "app", "u1", "s1")
    record["event_data"]["actions"] = None

    restored = record_to_event(record)

    assert restored.actions is not None
    assert restored.actions.state_delta == {}


def test_record_to_event_roundtrip_preserves_partial_flag() -> None:
    """partial flag survives the round-trip."""
    original = _make_event(partial=True)
    record = event_to_record(original, "app", "u1", "s1")
    restored = record_to_event(record)

    assert restored.partial is True


def test_record_to_event_roundtrip_preserves_turn_complete() -> None:
    """turn_complete flag survives the round-trip."""
    original = _make_event(turn_complete=True)
    record = event_to_record(original, "app", "u1", "s1")
    restored = record_to_event(record)

    assert restored.turn_complete is True


def test_record_to_event_roundtrip_preserves_timestamp() -> None:
    """timestamp survives the round-trip within float precision."""
    fixed_ts = datetime(2024, 6, 1, 10, 30, 0, tzinfo=UTC).timestamp()
    event = Event(id="ts-evt", invocation_id="inv-1", author="user", actions=EventActions(), timestamp=fixed_ts)
    record = event_to_record(event, "app", "u1", "s1")
    restored = record_to_event(record)

    assert abs(restored.timestamp - fixed_ts) < 1.0  # within 1 second


def test_record_to_event_ignores_unknown_fields_in_event_data() -> None:
    """Unknown event_data fields are ignored by the current ADK Event model."""
    event = _make_event(event_id="extra-fields-evt", author="tool")
    record = event_to_record(event, "app", "u1", "s1")

    # Inject hypothetical future ADK field into event_data
    record["event_data"]["hypothetical_v3_field"] = "some_value"  # type: ignore[index]

    restored = record_to_event(record)
    assert restored.id == "extra-fields-evt"
    assert restored.author == "tool"
    assert "hypothetical_v3_field" not in restored.model_dump(exclude_none=True, mode="json")


# ---------------------------------------------------------------------------
# session_to_record — strips temp: keys
# ---------------------------------------------------------------------------


def test_session_to_record_strips_temp_keys_from_state() -> None:
    """session_to_record removes temp:-prefixed keys before persisting."""
    session = _make_session(state={"key": "v", "temp:x": "t", "app:y": "a"})
    record = session_to_record(session)
    assert "temp:x" not in record["state"]
    assert record["state"]["key"] == "v"
    assert record["state"]["app:y"] == "a"


def test_session_to_record_empty_state_stays_empty() -> None:
    """Empty state produces empty state in record."""
    session = _make_session(state={})
    record = session_to_record(session)
    assert record["state"] == {}


def test_session_to_record_all_temp_state_produces_empty() -> None:
    """Session state with only temp: keys produces empty state in record."""
    session = _make_session(state={"temp:a": 1, "temp:b": 2})
    record = session_to_record(session)
    assert record["state"] == {}


def test_session_to_record_no_temp_state_unchanged() -> None:
    """Session state with no temp: keys is stored without modification."""
    state = {"x": 1, "app:y": 2, "user:z": 3}
    session = _make_session(state=state)
    record = session_to_record(session)
    assert record["state"] == state


def test_session_to_record_includes_required_fields() -> None:
    """Session record includes id, app_name, user_id, state, create_time, update_time."""
    session = _make_session()
    record = session_to_record(session)
    assert "id" in record
    assert "app_name" in record
    assert "user_id" in record
    assert "state" in record
    assert "create_time" in record
    assert "update_time" in record


# ---------------------------------------------------------------------------
# record_to_session — integrates with record_to_event
# ---------------------------------------------------------------------------


def test_record_to_session_with_events_round_trip() -> None:
    """Sessions with events reconstruct correctly using record_to_session."""
    from sqlspec.extensions.adk._types import StoredSession

    session_record = StoredSession(
        id="s1",
        app_name="app",
        user_id="u1",
        state={"key": "val"},
        create_time=datetime.now(UTC),
        update_time=datetime.now(UTC),
    )
    event = _make_event(text="hello", author="user")
    event_record = event_to_record(event, "app", "u1", "s1")

    session = record_to_session(session_record, [event_record])

    assert session.id == "s1"
    assert session.app_name == "app"
    assert session.user_id == "u1"
    assert session.state == {"key": "val"}
    assert len(session.events) == 1
    assert session.events[0].id == event.id


def test_record_to_session_empty_events() -> None:
    """Sessions without events reconstruct with empty events list."""
    from sqlspec.extensions.adk._types import StoredSession

    session_record = StoredSession(
        id="s2", app_name="app", user_id="u2", state={}, create_time=datetime.now(UTC), update_time=datetime.now(UTC)
    )
    session = record_to_session(session_record, [])
    assert session.events == []


@pytest.mark.parametrize(
    ("text", "branch", "custom_metadata"),
    [("hello", None, None), ("with-branch", "main", {"source": "unit"}), (None, "sub", {"flag": True})],
    ids=["plain-text", "branch-and-metadata", "no-content"],
)
def test_event_to_record_uses_snake_case_keys_without_by_alias(
    text: str | None, branch: str | None, custom_metadata: dict | None
) -> None:
    """event_to_record matches model_dump(exclude_none=True, mode='json') without by_alias=True."""
    event = _make_event(text=text, branch=branch, custom_metadata=custom_metadata)
    record = event_to_record(event, "app", "u1", "s1")
    expected = event.model_dump(exclude_none=True, mode="json")

    assert record["event_data"] == expected
    assert "invocation_id" in record["event_data"]
    assert "invocationId" not in record["event_data"]
    assert "nodeInfo" not in record["event_data"]


@pytest.mark.parametrize(
    ("actions_state", "expect_same_object", "expect_actions_key"),
    [("none_value", False, False), ("present", True, True), ("absent", True, False)],
    ids=["actions-none-copies-and-strips", "actions-present-zero-copy", "actions-absent-zero-copy"],
)
def test_event_to_record_skips_redundant_copy_for_actions(
    monkeypatch: pytest.MonkeyPatch, actions_state: str, expect_same_object: bool, expect_actions_key: bool
) -> None:
    """event_to_record copies event_data only when 'actions' is present and None."""
    event = _make_event(text="copy-check")
    payload: dict[str, object] = {
        "id": event.id,
        "invocation_id": event.invocation_id,
        "author": event.author,
        "timestamp": event.timestamp,
    }
    if actions_state == "none_value":
        payload["actions"] = None
    elif actions_state == "present":
        payload["actions"] = {"state_delta": {"k": "v"}}

    monkeypatch.setattr(Event, "model_dump", lambda _self, **_kwargs: payload)

    record = event_to_record(event, "app", "u1", "s1")

    assert (record["event_data"] is payload) is expect_same_object
    assert ("actions" in record["event_data"]) is expect_actions_key


def test_record_to_session_batch_event_deserialization_and_fallback(monkeypatch: pytest.MonkeyPatch) -> None:
    """record_to_session batch deserializes via TypeAdapter and falls back cleanly on overrides."""
    from sqlspec.extensions.adk._types import StoredSession

    session_record = StoredSession(
        id="s-batch",
        app_name="app",
        user_id="u1",
        state={},
        create_time=datetime.now(UTC),
        update_time=datetime.now(UTC),
    )
    events = [
        _make_event(event_id="evt-1", text="one", state_delta={"a": 1}),
        _make_event(event_id="evt-2", text="two", branch="b1"),
        _make_event(event_id="evt-3", text="three", custom_metadata={"m": 3}),
    ]
    records = [event_to_record(evt, "app", "u1", "s-batch") for evt in events]
    records[1]["event_data"]["actions"] = None

    restored = record_to_session(session_record, records)
    assert [evt.id for evt in restored.events] == ["evt-1", "evt-2", "evt-3"]
    assert restored.events[0].actions.state_delta == {"a": 1}
    assert restored.events[1].actions.state_delta == {}
    assert restored.events[2].custom_metadata == {"m": 3}

    fallback_calls: list[str] = []
    original_validate = Event.model_validate.__func__  # type: ignore[attr-defined]

    @classmethod  # type: ignore[misc]
    def tracking_validate(cls: type[Event], data: dict, **kwargs: object) -> Event:
        fallback_calls.append(str(data.get("id", "")))
        return cast("Event", original_validate(cls, data, **kwargs))

    monkeypatch.setattr(Event, "model_validate", tracking_validate)
    restored_fallback = record_to_session(session_record, records)
    assert [evt.id for evt in restored_fallback.events] == ["evt-1", "evt-2", "evt-3"]
    assert fallback_calls == ["evt-1", "evt-2", "evt-3"]
