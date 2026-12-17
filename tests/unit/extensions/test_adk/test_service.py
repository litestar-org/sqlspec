"""Unit tests for SQLSpecSessionService — state persistence fix.

Tests the NEW contract specified in Chapter 1 of the ADK Clean-Break Overhaul:
- append_event calls append_event_and_update_state (not the old append_event)
- temp: keys are stripped before persisting session state
- partial events are not persisted
- create_session strips temp: keys from initial state

The store is mocked — no database required.
"""

import importlib.util
import inspect
import warnings
from datetime import UTC, datetime
from typing import Any, cast

import pytest

if importlib.util.find_spec("google.genai") is None or importlib.util.find_spec("google.adk") is None:
    pytest.skip("google-adk not installed", allow_module_level=True)

from google.adk.errors import StaleSessionError
from google.adk.errors.already_exists_error import AlreadyExistsError
from google.adk.errors.session_not_found_error import SessionNotFoundError
from google.adk.events.event import Event
from google.adk.events.event_actions import EventActions
from google.adk.sessions.base_session_service import GetSessionConfig
from google.adk.sessions.session import Session

import sqlspec.extensions.adk as adk_extension
from sqlspec.adapters.sqlite import SqliteConfig
from sqlspec.adapters.sqlite.adk.store import SqliteADKMemoryStore, SqliteADKStore
from sqlspec.exceptions import UniqueViolationError
from sqlspec.extensions.adk._types import StoredEvent, StoredSession
from sqlspec.extensions.adk.artifact.service import SQLSpecArtifactService
from sqlspec.extensions.adk.converters import merge_scoped_state
from sqlspec.extensions.adk.memory.service import SQLSpecMemoryService, SQLSpecSyncMemoryService
from sqlspec.extensions.adk.service import SQLSpecSessionService
from sqlspec.extensions.adk.store import BaseAsyncADKStore, BaseSyncADKStore

# ---------------------------------------------------------------------------
# Mock store
# ---------------------------------------------------------------------------


class MockStore:
    """Simple mock that records calls to store methods.

    Attributes are set to AsyncMock so that await works out of the box,
    and call arguments are captured for assertion.
    """

    def __init__(self) -> None:
        self.append_event_and_update_state_calls: list[dict[str, Any]] = []
        self.append_event_and_update_state_called = False
        self.get_session_calls = 0
        self.get_app_state_calls = 0
        self.get_user_state_calls = 0
        self.get_events_calls: list[dict[str, Any]] = []
        self.list_sessions_calls: list[dict[str, Any]] = []
        self.upsert_app_state_calls: list[dict[str, Any]] = []
        self.upsert_user_state_calls: list[dict[str, Any]] = []

        self.create_session_calls: list[dict[str, Any]] = []
        self.app_state: dict[str, Any] = {}
        self.user_state: dict[str, Any] = {}

        self._session_record: dict[str, Any] = {
            "id": "s1",
            "app_name": "app",
            "user_id": "u1",
            "state": {},
            "create_time": datetime.now(UTC),
            "update_time": datetime.now(UTC),
        }

    async def append_event_and_update_state(
        self,
        event_record: Any,
        app_name: str,
        user_id: str,
        session_id: str,
        state: "dict[str, Any]",
        *,
        app_state_delta: "dict[str, Any] | None" = None,
        user_state_delta: "dict[str, Any] | None" = None,
    ) -> "dict[str, Any]":
        self.append_event_and_update_state_called = True
        self.append_event_and_update_state_calls.append({
            "event_record": event_record,
            "app_name": app_name,
            "user_id": user_id,
            "session_id": session_id,
            "state": state,
            "app_state_delta": app_state_delta,
            "user_state_delta": user_state_delta,
        })
        merged_app = None
        if app_state_delta:
            self.app_state.update(app_state_delta)
            merged_app = dict(self.app_state)
        merged_user = None
        if user_state_delta:
            self.user_state.update(user_state_delta)
            merged_user = dict(self.user_state)
        self._session_record = {**self._session_record, "state": dict(state), "update_time": datetime.now(UTC)}
        return {**self._session_record, "state": merge_scoped_state(state, merged_app, merged_user)}

    async def get_session(self, app_name: str, user_id: str, session_id: str) -> "dict[str, Any] | None":
        self.get_session_calls += 1
        if self._session_record["app_name"] != app_name or self._session_record["user_id"] != user_id:
            return None
        if self._session_record["id"] != session_id:
            return None
        return self._session_record

    async def create_session(
        self,
        *,
        session_id: str,
        app_name: str,
        user_id: str,
        state: "dict[str, Any]",
        app_state_delta: "dict[str, Any] | None" = None,
        user_state_delta: "dict[str, Any] | None" = None,
    ) -> "dict[str, Any]":
        self.create_session_calls.append({
            "session_id": session_id,
            "app_name": app_name,
            "user_id": user_id,
            "state": state,
            "app_state_delta": app_state_delta,
            "user_state_delta": user_state_delta,
        })
        if app_state_delta:
            self.app_state.update(app_state_delta)
        if user_state_delta:
            self.user_state.update(user_state_delta)
        now = datetime.now(UTC)
        self._session_record = {
            "id": session_id,
            "app_name": app_name,
            "user_id": user_id,
            "state": dict(state),
            "create_time": now,
            "update_time": now,
        }
        return {
            **self._session_record,
            "state": merge_scoped_state(state, self.app_state or None, self.user_state or None),
        }

    async def get_app_state(self, app_name: str) -> "dict[str, Any]":
        self.get_app_state_calls += 1
        return dict(self.app_state)

    async def get_user_state(self, app_name: str, user_id: str) -> "dict[str, Any]":
        self.get_user_state_calls += 1
        return dict(self.user_state)

    async def upsert_app_state(self, app_name: str, state: "dict[str, Any]") -> None:
        self.upsert_app_state_calls.append({"app_name": app_name, "state": state})
        self.app_state = dict(state)

    async def upsert_user_state(self, app_name: str, user_id: str, state: "dict[str, Any]") -> None:
        self.upsert_user_state_calls.append({"app_name": app_name, "user_id": user_id, "state": state})
        self.user_state = dict(state)

    # Old method — should NOT be called by the new service
    async def append_event(self, event_record: Any) -> None:
        raise AssertionError("append_event (old method) must not be called — use append_event_and_update_state")

    async def get_events(
        self, app_name: str, user_id: str, session_id: str, after_timestamp: Any = None, limit: Any = None
    ) -> list:
        self.get_events_calls.append({
            "app_name": app_name,
            "user_id": user_id,
            "session_id": session_id,
            "after_timestamp": after_timestamp,
            "limit": limit,
        })
        return list(getattr(self, "stored_events", []))

    async def list_sessions(
        self,
        app_name: str,
        user_id: "str | None" = None,
        *,
        order_by: str = "update_time",
        descending: bool = True,
        limit: "int | None" = None,
        offset: "int | None" = None,
    ) -> list:
        self.list_sessions_calls.append({
            "app_name": app_name,
            "user_id": user_id,
            "order_by": order_by,
            "descending": descending,
            "limit": limit,
            "offset": offset,
        })
        return [self._session_record]

    async def delete_session(self, app_name: str, user_id: str, session_id: str) -> None:
        pass


class SyncStore:
    """Sync store proving SQLSpecSessionService owns sync-to-async bridging."""

    def __init__(self) -> None:
        self.app_state: dict[str, Any] = {}
        self.user_state: dict[str, Any] = {}
        self.create_session_calls: list[dict[str, Any]] = []
        self._session_record = StoredSession(
            id="s1",
            app_name="app",
            user_id="u1",
            state={},
            create_time=datetime.now(UTC),
            update_time=datetime.now(UTC),
        )

    def create_session(
        self,
        session_id: str,
        app_name: str,
        user_id: str,
        state: dict[str, Any],
        owner_id: Any | None = None,
        *,
        app_state_delta: dict[str, Any] | None = None,
        user_state_delta: dict[str, Any] | None = None,
    ) -> StoredSession:
        self.create_session_calls.append({
            "session_id": session_id,
            "app_name": app_name,
            "user_id": user_id,
            "state": state,
            "owner_id": owner_id,
            "app_state_delta": app_state_delta,
            "user_state_delta": user_state_delta,
        })
        if app_state_delta:
            self.app_state.update(app_state_delta)
        if user_state_delta:
            self.user_state.update(user_state_delta)
        now = datetime.now(UTC)
        self._session_record = StoredSession(
            id=session_id, app_name=app_name, user_id=user_id, state=dict(state), create_time=now, update_time=now
        )
        return StoredSession(
            id=session_id,
            app_name=app_name,
            user_id=user_id,
            state=merge_scoped_state(state, self.app_state or None, self.user_state or None),
            create_time=now,
            update_time=now,
        )

    def get_session(
        self, app_name: str, user_id: str, session_id: str, *, renew_for: Any | None = None
    ) -> StoredSession | None:
        if self._session_record["app_name"] != app_name or self._session_record["user_id"] != user_id:
            return None
        if self._session_record["id"] != session_id:
            return None
        return self._session_record

    def get_events(
        self, app_name: str, user_id: str, session_id: str, after_timestamp: Any = None, limit: Any = None
    ) -> list[StoredEvent]:
        return []

    def get_app_state(self, app_name: str) -> dict[str, Any]:
        return dict(self.app_state)

    def get_user_state(self, app_name: str, user_id: str) -> dict[str, Any]:
        return dict(self.user_state)

    def upsert_app_state(self, app_name: str, state: dict[str, Any]) -> None:
        self.app_state = dict(state)

    def upsert_user_state(self, app_name: str, user_id: str, state: dict[str, Any]) -> None:
        self.user_state = dict(state)

    def append_event_and_update_state(
        self,
        event_record: StoredEvent,
        app_name: str,
        user_id: str,
        session_id: str,
        state: dict[str, Any],
        *,
        app_state_delta: dict[str, Any] | None = None,
        user_state_delta: dict[str, Any] | None = None,
    ) -> StoredSession:
        merged_app = None
        if app_state_delta:
            self.app_state.update(app_state_delta)
            merged_app = dict(self.app_state)
        merged_user = None
        if user_state_delta:
            self.user_state.update(user_state_delta)
            merged_user = dict(self.user_state)
        now = datetime.now(UTC)
        self._session_record = StoredSession(
            id=self._session_record["id"],
            app_name=self._session_record["app_name"],
            user_id=self._session_record["user_id"],
            state=dict(state),
            create_time=self._session_record["create_time"],
            update_time=now,
        )
        return StoredSession(
            id=self._session_record["id"],
            app_name=self._session_record["app_name"],
            user_id=self._session_record["user_id"],
            state=merge_scoped_state(state, merged_app, merged_user),
            create_time=self._session_record["create_time"],
            update_time=now,
        )

    def list_sessions(self, app_name: str, user_id: str | None = None) -> list[StoredSession]:
        return [self._session_record]

    def delete_session(self, app_name: str, user_id: str, session_id: str) -> None:
        return None


class StaleDetectionStore(MockStore):
    """Mock store that can simulate a storage-side update between load and append."""

    def __init__(
        self,
        *,
        stale_marker: bool = False,
        stale_timestamp: bool = False,
        stored_events: "list[dict[str, Any]] | None" = None,
    ) -> None:
        super().__init__()
        self._stale_marker = stale_marker
        self._stale_timestamp = stale_timestamp
        if stored_events is not None:
            self.stored_events = stored_events
        elif stale_timestamp:
            self.stored_events = [{"id": "concurrent-storage-event"}]
        else:
            self.stored_events = []

    async def get_session(self, app_name: str, user_id: str, session_id: str) -> "dict[str, Any] | None":
        record = dict(self._session_record)
        if self._stale_marker or self._stale_timestamp:
            # Simulate a storage-side update by advancing update_time.
            from datetime import timedelta

            record["update_time"] = record["update_time"] + timedelta(seconds=10)  # type: ignore[operator]
        return record


class MissingSessionStore(MockStore):
    """Mock store where the session disappears between load and append."""

    async def get_session(self, app_name: str, user_id: str, session_id: str) -> "dict[str, Any] | None":
        return None


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_session(
    *, session_id: str = "s1", app_name: str = "app", user_id: str = "u1", state: "dict | None" = None
) -> Session:
    return Session(
        id=session_id,
        app_name=app_name,
        user_id=user_id,
        state=state or {},
        last_update_time=datetime.now(UTC).timestamp(),
    )


def _make_event(
    *, invocation_id: str = "inv-1", author: str = "model", state_delta: "dict | None" = None, partial: bool = False
) -> Event:
    actions = EventActions(state_delta=state_delta or {})
    return Event(
        invocation_id=invocation_id,
        author=author,
        actions=actions,
        timestamp=datetime.now(UTC).timestamp(),
        partial=partial,
    )


# ---------------------------------------------------------------------------
# append_event — calls append_event_and_update_state
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_append_event_calls_append_event_and_update_state() -> None:
    """append_event must call append_event_and_update_state, not the old append_event."""
    store = MockStore()
    service = SQLSpecSessionService(store)  # type: ignore[arg-type]
    session = _make_session(state={"key": "v0"})
    event = _make_event(state_delta={"key": "v1"})

    await service.append_event(session, event)

    assert store.append_event_and_update_state_called, (
        "append_event_and_update_state was never called — state will not be persisted"
    )


@pytest.mark.anyio
async def test_append_event_uses_returned_record_no_extra_get_session() -> None:
    """The post-append get_session round-trip must be eliminated.

    With the atomic-return contract, append_event_and_update_state returns the
    updated StoredSession; the service must use it directly instead of calling
    get_session again. We expect exactly 1 get_session call (the stale-check
    BEFORE the append) per append_event.
    """
    store = MockStore()
    service = SQLSpecSessionService(store)  # type: ignore[arg-type]
    session = _make_session(state={"key": "v0"})
    event = _make_event(state_delta={"key": "v1"})

    await service.append_event(session, event)

    assert store.get_session_calls == 1, (
        f"append_event must do exactly one get_session (the stale-check); "
        f"got {store.get_session_calls}. The returned record from "
        f"append_event_and_update_state should be used instead of a follow-up read."
    )


@pytest.mark.anyio
async def test_append_event_persists_updated_state() -> None:
    """append_event persists the state AFTER applying event.actions.state_delta."""
    store = MockStore()
    service = SQLSpecSessionService(store)  # type: ignore[arg-type]
    session = _make_session(state={"key": "v0"})
    event = _make_event(state_delta={"key": "v1"})

    await service.append_event(session, event)

    assert store.append_event_and_update_state_called
    last_call = store.append_event_and_update_state_calls[-1]
    # The persisted state must reflect the mutation from state_delta
    assert last_call["state"]["key"] == "v1"


@pytest.mark.anyio
async def test_append_event_strips_temp_from_persisted_state() -> None:
    """temp: keys are removed before state persistence."""
    store = MockStore()
    service = SQLSpecSessionService(store)  # type: ignore[arg-type]
    session = _make_session(state={"key": "v", "temp:transient": "should_not_persist"})
    event = _make_event()

    await service.append_event(session, event)

    assert store.append_event_and_update_state_called
    last_call = store.append_event_and_update_state_calls[-1]
    persisted_state = last_call["state"]
    assert "temp:transient" not in persisted_state
    assert persisted_state["key"] == "v"


@pytest.mark.anyio
async def test_append_event_strips_temp_state_delta_from_persisted_state() -> None:
    """temp: keys added via state_delta are also stripped before persisting."""
    store = MockStore()
    service = SQLSpecSessionService(store)  # type: ignore[arg-type]
    # Session state has temp: key added by an agent via state_delta
    session = _make_session(state={"regular": "v"})
    event = _make_event(state_delta={"temp:output": "transient", "regular": "updated"})

    await service.append_event(session, event)

    last_call = store.append_event_and_update_state_calls[-1]
    persisted_state = last_call["state"]
    assert "temp:output" not in persisted_state
    assert persisted_state["regular"] == "updated"


@pytest.mark.anyio
async def test_append_event_skips_partial_events() -> None:
    """Partial events are not persisted to the store."""
    store = MockStore()
    service = SQLSpecSessionService(store)  # type: ignore[arg-type]
    session = _make_session()
    partial_event = _make_event(partial=True)

    result = await service.append_event(session, partial_event)

    assert not store.append_event_and_update_state_called, (
        "append_event_and_update_state must NOT be called for partial events"
    )
    assert result.partial is True


@pytest.mark.anyio
async def test_append_event_passes_correct_session_id_to_store() -> None:
    """append_event_and_update_state receives the correct session_id."""
    store = MockStore()
    service = SQLSpecSessionService(store)  # type: ignore[arg-type]
    session = _make_session(session_id="my-unique-session-id")
    store._session_record["id"] = "my-unique-session-id"
    event = _make_event()

    await service.append_event(session, event)

    last_call = store.append_event_and_update_state_calls[-1]
    assert last_call["session_id"] == "my-unique-session-id"


@pytest.mark.anyio
async def test_append_event_event_record_has_5_keys() -> None:
    """The event_record passed to the store has exactly the clean-break schema keys."""
    store = MockStore()
    service = SQLSpecSessionService(store)  # type: ignore[arg-type]
    session = _make_session()
    event = _make_event()

    await service.append_event(session, event)

    last_call = store.append_event_and_update_state_calls[-1]
    event_record = last_call["event_record"]
    assert set(event_record.keys()) == {
        "id",
        "app_name",
        "user_id",
        "session_id",
        "invocation_id",
        "timestamp",
        "event_data",
    }


@pytest.mark.anyio
async def test_append_event_returns_the_event() -> None:
    """append_event returns the event after persisting."""
    store = MockStore()
    service = SQLSpecSessionService(store)  # type: ignore[arg-type]
    session = _make_session()
    event = _make_event(author="model")

    result = await service.append_event(session, event)

    assert result is not None
    assert result.author == "model"


# ---------------------------------------------------------------------------
# create_session — strips temp: keys from initial state
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_create_session_strips_temp_keys_from_initial_state() -> None:
    """create_session filters temp: keys and splits app state before storing."""
    store = MockStore()
    service = SQLSpecSessionService(store)  # type: ignore[arg-type]

    await service.create_session(app_name="app", user_id="u1", state={"x": 1, "temp:y": 2, "app:z": 3})

    assert len(store.create_session_calls) == 1
    persisted_state = store.create_session_calls[0]["state"]
    assert "temp:y" not in persisted_state
    assert persisted_state["x"] == 1
    assert "app:z" not in persisted_state
    assert store.create_session_calls[0]["app_state_delta"] == {"app:z": 3}
    assert store.app_state == {"app:z": 3}
    assert store.upsert_app_state_calls == []
    assert store.get_app_state_calls == 0


@pytest.mark.anyio
async def test_create_session_supports_sync_store() -> None:
    """The ADK async service bridges sync stores at the service boundary."""
    store = SyncStore()
    service = SQLSpecSessionService(store)  # type: ignore[arg-type]

    session = await service.create_session(
        app_name="app",
        user_id="u1",
        session_id="sync-session",
        state={"x": 1, "user:theme": "dark", "app:mode": "prod"},
    )

    assert session.id == "sync-session"
    assert store.create_session_calls[0]["state"] == {"x": 1}
    assert store.user_state == {"user:theme": "dark"}
    assert store.app_state == {"app:mode": "prod"}
    assert session.state == {"x": 1, "app:mode": "prod", "user:theme": "dark"}


@pytest.mark.anyio
async def test_create_session_with_only_temp_state_persists_empty() -> None:
    """create_session with only temp: state persists empty state dict."""
    store = MockStore()
    service = SQLSpecSessionService(store)  # type: ignore[arg-type]

    await service.create_session(app_name="app", user_id="u1", state={"temp:only": "gone"})

    assert store.create_session_calls[0]["state"] == {}


@pytest.mark.anyio
async def test_create_session_none_state_persists_empty() -> None:
    """create_session with state=None persists empty state dict."""
    store = MockStore()
    service = SQLSpecSessionService(store)  # type: ignore[arg-type]

    await service.create_session(app_name="app", user_id="u1")

    assert store.create_session_calls[0]["state"] == {}


@pytest.mark.anyio
async def test_create_session_generates_uuid_if_no_session_id() -> None:
    """create_session generates a UUID if no session_id is provided."""
    store = MockStore()
    service = SQLSpecSessionService(store)  # type: ignore[arg-type]

    session = await service.create_session(app_name="app", user_id="u1")

    assert session.id is not None
    assert len(session.id) > 0


@pytest.mark.anyio
async def test_create_session_uses_provided_session_id() -> None:
    """create_session uses the caller-provided session_id."""
    store = MockStore()
    service = SQLSpecSessionService(store)  # type: ignore[arg-type]

    session = await service.create_session(app_name="app", user_id="u1", session_id="my-id")

    assert session.id == "my-id"


@pytest.mark.anyio
async def test_create_session_splits_user_state_from_session_row() -> None:
    """create_session persists user: keys via atomic user_state_delta in the store."""
    store = MockStore()
    store.app_state = {"app:existing": "yes"}
    service = SQLSpecSessionService(store)  # type: ignore[arg-type]

    session = await service.create_session(app_name="app", user_id="u1", state={"x": 1, "user:theme": "dark"})

    assert store.create_session_calls[0]["state"] == {"x": 1}
    assert store.create_session_calls[0]["user_state_delta"] == {"user:theme": "dark"}
    assert store.upsert_user_state_calls == []
    assert store.get_app_state_calls == 0
    assert store.get_user_state_calls == 0
    assert session.state == {"x": 1, "app:existing": "yes", "user:theme": "dark"}


@pytest.mark.anyio
async def test_append_event_forwards_only_deltas_and_merges_concurrent_store_state() -> None:
    """append_event delegates delta merging to the store without Python pre-reads."""
    store = MockStore()
    store.app_state = {"app:concurrent": "from_other_worker"}
    store.user_state = {"user:concurrent": "from_other_session"}
    service = SQLSpecSessionService(store)  # type: ignore[arg-type]
    session = _make_session(state={"count": 1, "app:untouched": "keep"})
    event = _make_event(state_delta={"count": 2, "app:mine": "added", "user:pref": "compact"})

    await service.append_event(session, event)

    assert store.get_app_state_calls == 0
    assert store.get_user_state_calls == 0
    call = store.append_event_and_update_state_calls[-1]
    assert call["state"] == {"count": 2}
    assert call["app_state_delta"] == {"app:mine": "added"}
    assert call["user_state_delta"] == {"user:pref": "compact"}
    assert session.state == {
        "count": 2,
        "app:untouched": "keep",
        "app:concurrent": "from_other_worker",
        "app:mine": "added",
        "user:concurrent": "from_other_session",
        "user:pref": "compact",
    }


@pytest.mark.anyio
async def test_get_session_num_recent_events_zero_returns_no_events_without_store_query() -> None:
    """ADK documents num_recent_events=0 as returning no events."""
    store = MockStore()
    service = SQLSpecSessionService(store)  # type: ignore[arg-type]

    session = await service.get_session(
        app_name="app", user_id="u1", session_id="s1", config=GetSessionConfig(num_recent_events=0)
    )

    assert session is not None
    assert session.events == []
    assert store.get_events_calls == []


@pytest.mark.anyio
async def test_get_user_state_strips_user_prefixes() -> None:
    """BaseSessionService.get_user_state returns unprefixed keys."""
    store = MockStore()
    store.user_state = {"user:theme": "dark", "raw": "kept"}
    service = SQLSpecSessionService(store)  # type: ignore[arg-type]

    assert await service.get_user_state(app_name="app", user_id="u1") == {"theme": "dark", "raw": "kept"}


@pytest.mark.anyio
async def test_append_event_raises_on_stale_marker() -> None:
    """append_event raises StaleSessionError when _storage_update_marker doesn't match storage."""
    from sqlspec.extensions.adk.converters import compute_update_marker

    store = StaleDetectionStore(stale_marker=True)
    service = SQLSpecSessionService(store)  # type: ignore[arg-type]
    session = _make_session()
    session._storage_update_marker = compute_update_marker(store._session_record["update_time"])  # type: ignore[arg-type]

    event = _make_event()

    with pytest.raises(StaleSessionError, match="modified in storage"):
        await service.append_event(session, event)

    assert not store.append_event_and_update_state_called


@pytest.mark.anyio
async def test_append_event_raises_on_stale_timestamp() -> None:
    """append_event raises StaleSessionError when storage update_time > session.last_update_time."""
    store = StaleDetectionStore(stale_timestamp=True)
    service = SQLSpecSessionService(store)  # type: ignore[arg-type]
    session = _make_session()
    session._storage_update_marker = None

    event = _make_event()

    with pytest.raises(StaleSessionError, match="modified in storage"):
        await service.append_event(session, event)

    assert not store.append_event_and_update_state_called


@pytest.mark.anyio
async def test_append_event_raises_when_session_not_found() -> None:
    """append_event raises SessionNotFoundError when the session no longer exists in storage."""
    store = MissingSessionStore()
    service = SQLSpecSessionService(store)  # type: ignore[arg-type]
    session = _make_session()
    event = _make_event()

    with pytest.raises(SessionNotFoundError, match="not found"):
        await service.append_event(session, event)

    assert not store.append_event_and_update_state_called


@pytest.mark.anyio
async def test_append_event_sets_storage_update_marker() -> None:
    """After a successful append, session._storage_update_marker is set."""
    from sqlspec.extensions.adk.converters import compute_update_marker

    store = MockStore()
    service = SQLSpecSessionService(store)  # type: ignore[arg-type]
    session = _make_session()
    event = _make_event()

    await service.append_event(session, event)

    expected_marker = compute_update_marker(store._session_record["update_time"])  # type: ignore[arg-type]
    assert session._storage_update_marker == expected_marker


@pytest.mark.anyio
async def test_append_event_updates_inmemory_after_persist() -> None:
    """In-memory session.events is only updated after persistence succeeds."""

    class FailingStore(MockStore):
        async def append_event_and_update_state(
            self,
            event_record: Any,
            app_name: str,
            user_id: str,
            session_id: str,
            state: Any,
            *,
            app_state_delta: "dict[str, Any] | None" = None,
            user_state_delta: "dict[str, Any] | None" = None,
        ) -> "dict[str, Any]":
            raise RuntimeError("Simulated DB failure")

    store = FailingStore()
    service = SQLSpecSessionService(store)  # type: ignore[arg-type]
    session = _make_session(state={"key": "original"})
    event = _make_event(state_delta={"key": "updated"})

    with pytest.raises(RuntimeError, match="Simulated DB failure"):
        await service.append_event(session, event)

    # In-memory session should NOT have the event appended
    assert len(session.events) == 0
    # State should NOT have been updated by _update_session_state
    assert session.state["key"] == "original"


@pytest.mark.anyio
async def test_create_session_sets_storage_update_marker() -> None:
    """create_session returns a Session with _storage_update_marker set."""
    store = MockStore()
    service = SQLSpecSessionService(store)  # type: ignore[arg-type]

    session = await service.create_session(app_name="app", user_id="u1")

    assert session._storage_update_marker is not None


# ---------------------------------------------------------------------------
# list_sessions — ordering and bounded pagination
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_list_sessions_forwards_explicit_order_and_page() -> None:
    """Explicit ordering and page bounds reach the store unchanged."""
    store = MockStore()
    service = SQLSpecSessionService(store)  # type: ignore[arg-type]

    await service.list_sessions(
        app_name="app", user_id="u1", order_by="create_time", descending=False, limit=25, offset=50
    )

    assert store.list_sessions_calls == [
        {"app_name": "app", "user_id": "u1", "order_by": "create_time", "descending": False, "limit": 25, "offset": 50}
    ]


@pytest.mark.anyio
async def test_list_sessions_forwards_recent_first_defaults() -> None:
    """Omitting the options keeps the historical recent-first listing."""
    store = MockStore()
    service = SQLSpecSessionService(store)  # type: ignore[arg-type]

    await service.list_sessions(app_name="app")

    assert store.list_sessions_calls == [
        {"app_name": "app", "user_id": None, "order_by": "update_time", "descending": True, "limit": None, "offset": 0}
    ]


@pytest.mark.anyio
async def test_list_sessions_zero_limit_skips_the_store() -> None:
    """A zero limit answers with an empty response without any store call."""
    store = MockStore()
    service = SQLSpecSessionService(store)  # type: ignore[arg-type]

    response = await service.list_sessions(app_name="app", limit=0)

    assert response.sessions == []
    assert store.list_sessions_calls == []


@pytest.mark.parametrize(
    "options",
    [
        pytest.param({"order_by": "state"}, id="unknown-order-column"),
        pytest.param({"order_by": "update_time; DROP TABLE adk_session"}, id="injected-order-column"),
        pytest.param({"limit": -1}, id="negative-limit"),
        pytest.param({"offset": -1, "limit": 5}, id="negative-offset"),
        pytest.param({"limit": True}, id="boolean-limit"),
        pytest.param({"offset": False, "limit": 5}, id="boolean-offset"),
        pytest.param({"offset": 10}, id="unbounded-offset"),
    ],
)
@pytest.mark.anyio
async def test_list_sessions_rejects_invalid_options_before_store_io(options: "dict[str, Any]") -> None:
    """Invalid ordering or paging fails before the store is reached."""
    store = MockStore()
    service = SQLSpecSessionService(store)  # type: ignore[arg-type]

    with pytest.raises(ValueError):
        await service.list_sessions(app_name="app", **options)

    assert store.list_sessions_calls == []


def test_service_and_store_contracts_share_session_list_options() -> None:
    """The concrete service exposes the same list options as both store bases."""

    def options(func: Any) -> "dict[str, Any]":
        return {
            name: (parameter.kind, parameter.default)
            for name, parameter in inspect.signature(func).parameters.items()
            if name in {"order_by", "descending", "limit", "offset"}
        }

    service_options = options(SQLSpecSessionService.list_sessions)

    assert service_options == options(BaseAsyncADKStore.list_sessions)
    assert service_options == options(BaseSyncADKStore.list_sessions)


@pytest.mark.anyio
async def test_create_session_strips_whitespace_and_rejects_duplicate_session_id() -> None:
    """create_session strips session_id whitespace and raises AlreadyExistsError when session exists."""
    store = MockStore()
    service = SQLSpecSessionService(cast("Any", store))

    created = await service.create_session(app_name="app", user_id="u1", session_id="  custom-id  ")
    assert created.id == "custom-id"

    with pytest.raises(AlreadyExistsError, match="Session with id custom-id already exists"):
        await service.create_session(app_name="app", user_id="u1", session_id="custom-id")

    blank_session = await service.create_session(app_name="app", user_id="u1", session_id="   ")
    assert blank_session.id != ""
    assert blank_session.id != "custom-id"


@pytest.mark.anyio
async def test_create_session_converts_unique_violation_to_already_exists_error() -> None:
    """create_session maps UniqueViolationError on race condition to AlreadyExistsError."""

    class RaceStore(MockStore):
        async def get_session(self, app_name: str, user_id: str, session_id: str) -> "dict[str, Any] | None":
            return None

        async def create_session(
            self,
            *,
            session_id: str,
            app_name: str,
            user_id: str,
            state: "dict[str, Any]",
            app_state_delta: "dict[str, Any] | None" = None,
            user_state_delta: "dict[str, Any] | None" = None,
        ) -> "dict[str, Any]":
            raise UniqueViolationError("duplicate key value violates unique constraint")

    service = SQLSpecSessionService(cast("Any", RaceStore()))
    with pytest.raises(AlreadyExistsError, match="Session with id raced-id already exists"):
        await service.create_session(app_name="app", user_id="u1", session_id="raced-id")


@pytest.mark.anyio
async def test_append_event_deduplicates_redelivered_event() -> None:
    """append_event drops re-delivered equal events with matching id without hitting the store again."""
    store = MockStore()
    service = SQLSpecSessionService(cast("Any", store))
    session = _make_session(state={"count": 0})
    event = _make_event(state_delta={"count": 1})

    await service.append_event(session, event)
    assert len(store.append_event_and_update_state_calls) == 1
    assert len(session.events) == 1

    redelivered = event.model_copy(deep=True)
    await service.append_event(session, redelivered)
    assert len(store.append_event_and_update_state_calls) == 1
    assert len(session.events) == 1


@pytest.mark.anyio
async def test_append_event_markerless_session_matching_storage_revision_succeeds() -> None:
    """A marker-less session whose events still match stored events adopts the storage marker and succeeds."""
    existing_event = _make_event(invocation_id="inv-0")
    store = StaleDetectionStore(stale_timestamp=True, stored_events=[{"id": existing_event.id}])
    service = SQLSpecSessionService(cast("Any", store))
    session = _make_session()
    session.events.append(existing_event)
    setattr(session, "_storage_update_marker", None)

    new_event = _make_event(invocation_id="inv-1", state_delta={"ok": True})
    await service.append_event(session, new_event)

    assert store.append_event_and_update_state_called
    assert getattr(session, "_storage_update_marker", None) is not None
    assert len(session.events) == 2


@pytest.mark.anyio
async def test_create_and_append_coerce_state_via_make_json_safe_state() -> None:
    """create_session and append_event coerce non-JSON-primitive values via make_json_safe_state."""
    store = MockStore()
    service = SQLSpecSessionService(cast("Any", store))
    ts = datetime(2026, 10, 21, 12, 0, 0, tzinfo=UTC)

    session = await service.create_session(
        app_name="app",
        user_id="u1",
        session_id="json-safe-session",
        state={"created_at": ts, "unserializable": lambda x: x},
    )
    persisted_init = store.create_session_calls[-1]["state"]
    assert isinstance(persisted_init["created_at"], str)
    assert isinstance(persisted_init["unserializable"], str)

    event = _make_event(state_delta={"updated_at": ts})
    await service.append_event(session, event)
    persisted_append = store.append_event_and_update_state_calls[-1]["state"]
    assert isinstance(persisted_append["updated_at"], str)


@pytest.mark.anyio
async def test_session_service_context_manager_and_lock_cleanup() -> None:
    """SQLSpecSessionService supports async context manager and cleans up per-session locks."""

    class ClosableStore(MockStore):
        def __init__(self) -> None:
            super().__init__()
            self.closed = False

        async def close(self) -> None:
            self.closed = True

    store = ClosableStore()
    async with SQLSpecSessionService(cast("Any", store)) as service:
        session = _make_session()
        await service.append_event(session, _make_event())
        assert service._session_locks == {}
        assert service._session_lock_ref_count == {}

    assert store.closed is True


@pytest.mark.parametrize(
    ("factory", "expected_name"),
    [
        pytest.param(lambda: SQLSpecSessionService(cast("Any", MockStore())), "SQLSpecSessionService", id="session"),
        pytest.param(lambda: SQLSpecMemoryService(cast("Any", MockStore())), "SQLSpecMemoryService", id="memory"),
        pytest.param(
            lambda: SQLSpecSyncMemoryService(cast("Any", MockStore())), "SQLSpecSyncMemoryService", id="sync_memory"
        ),
        pytest.param(
            lambda: SQLSpecArtifactService(cast("Any", MockStore()), "file:///tmp/adk-artifacts"),
            "SQLSpecArtifactService",
            id="artifact",
        ),
    ],
)
def test_adk_services_emit_deprecation_warning(factory: Any, expected_name: str) -> None:
    """Instantiating ADK services emits a DeprecationWarning targeting removal in 0.78.0."""
    with pytest.warns(DeprecationWarning, match=expected_name) as record:
        factory()

    messages = [str(item.message) for item in record]
    assert any("Deprecated in SQLSpec 0.77.0" in msg and "removed in 0.78.0" in msg for msg in messages)


@pytest.mark.parametrize(
    ("store_cls", "expected_name"),
    [
        pytest.param(SqliteADKStore, "SqliteADKStore", id="session_store"),
        pytest.param(SqliteADKMemoryStore, "SqliteADKMemoryStore", id="memory_store"),
    ],
)
def test_adk_stores_emit_deprecation_warning(store_cls: Any, expected_name: str) -> None:
    """Instantiating any ADK adapter store emits a DeprecationWarning via _ADKBaseStoreCommon."""
    config = SqliteConfig(connection_config={"database": ":memory:"})
    with pytest.warns(DeprecationWarning, match=expected_name) as record:
        store_cls(config)

    messages = [str(item.message) for item in record]
    assert any("Deprecated in SQLSpec 0.77.0" in msg and "removed in 0.78.0" in msg for msg in messages)


@pytest.mark.parametrize(
    ("config_kwargs", "expected_fragment"),
    [
        pytest.param({"extension_config": {"adk": {}}}, 'extension_config["adk"]', id="extension_config"),
        pytest.param(
            {"migration_config": {"include_extensions": ["adk"]}},
            'migration_config["include_extensions"]["adk"]',
            id="include_extensions",
        ),
    ],
)
def test_adk_config_options_emit_deprecation_warning(config_kwargs: dict[str, Any], expected_fragment: str) -> None:
    """Configuring ADK on a database config emits a DeprecationWarning targeting 0.78.0."""
    with warnings.catch_warnings(record=True) as record:
        warnings.simplefilter("always", DeprecationWarning)
        SqliteConfig(connection_config={"database": ":memory:"}, **config_kwargs)

    messages = [str(item.message) for item in record if item.category is DeprecationWarning]
    assert any(
        expected_fragment in msg and "Deprecated in SQLSpec 0.77.0" in msg and "removed in 0.78.0" in msg
        for msg in messages
    )


def test_adk_lazy_package_export_emits_deprecation_warning(monkeypatch: pytest.MonkeyPatch) -> None:
    """Lazy attribute resolution on sqlspec.extensions.adk emits a DeprecationWarning."""
    monkeypatch.delattr(adk_extension, "StoredSession", raising=False)
    with pytest.warns(DeprecationWarning, match=r"sqlspec\.extensions\.adk\.StoredSession") as record:
        resolved = adk_extension.__getattr__("StoredSession")

    assert resolved is StoredSession
    assert any(
        "Deprecated in SQLSpec 0.77.0" in str(item.message) and "removed in 0.78.0" in str(item.message)
        for item in record
    )
