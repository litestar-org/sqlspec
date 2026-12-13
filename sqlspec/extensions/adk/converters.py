"""Conversion functions between ADK models and database records.

Implements full-event JSON storage: the entire Event is serialized via
``Event.model_dump(exclude_none=True, mode="json")`` into a single ``event_data``
column, with a small set of indexed scalar columns extracted alongside for
query performance. Reconstruction uses ``Event.model_validate()``.

Also provides scoped-state helpers that normalise ADK state prefixes
(``app:``, ``user:``, ``temp:``) so the shared service layer can split,
filter, and merge state before handing it to backend stores.
"""

import threading
from datetime import UTC, datetime
from types import GenericAlias
from typing import Any, Final, cast, final

from google.adk.events.event import Event
from google.adk.sessions import Session
from google.adk.sessions._session_util import make_json_safe_state
from pydantic import BaseModel, TypeAdapter

from sqlspec.extensions.adk._types import StoredEvent, StoredSession

__all__ = (
    "compute_update_marker",
    "event_to_record",
    "filter_temp_state",
    "make_json_safe_state",
    "merge_scoped_state",
    "merge_state",
    "record_to_event",
    "record_to_session",
    "session_to_record",
    "split_scoped_state",
    "split_state_by_prefix",
)


def session_to_record(session: "Session") -> StoredSession:
    """Convert ADK Session to database record.

    Args:
        session: ADK Session object.

    Returns:
        StoredSession for database storage.
    """
    return StoredSession(
        id=session.id,
        app_name=session.app_name,
        user_id=session.user_id,
        state=filter_temp_state(session.state),
        create_time=datetime.now(UTC),
        update_time=datetime.fromtimestamp(session.last_update_time, tz=UTC),
    )


def compute_update_marker(update_time: "datetime") -> str:
    """Compute a stable revision marker from an update timestamp.

    Uses the same format as ADK's ``StorageSession.get_update_marker()``:
    ISO 8601 with microsecond precision, normalized to UTC.

    Args:
        update_time: The session's update timestamp.

    Returns:
        ISO 8601 string with microsecond precision.
    """
    update_time = update_time.astimezone(UTC) if update_time.tzinfo is not None else update_time.replace(tzinfo=UTC)
    return update_time.isoformat(timespec="microseconds")


def record_to_session(record: StoredSession, events: "list[StoredEvent]") -> "Session":
    """Convert database record to ADK Session.

    Sets ``_storage_update_marker`` so the service layer can detect
    concurrent modifications on subsequent ``append_event`` calls.

    Args:
        record: Session database record.
        events: List of event records for this session.

    Returns:
        ADK Session object with storage marker set.
    """
    event_objects = _records_to_events(events) if events else []

    session = Session(
        id=record["id"],
        app_name=record["app_name"],
        user_id=record["user_id"],
        state=record["state"],
        events=event_objects,
        last_update_time=record["update_time"].timestamp(),
    )
    session._storage_update_marker = compute_update_marker(record["update_time"])
    return session


def event_to_record(event: "Event", app_name: str, user_id: str, session_id: str) -> StoredEvent:
    """Convert ADK Event to database record using full-event JSON storage.

    The entire Event is serialized into ``event_data`` via Pydantic's
    ``SchemaSerializer.to_python(mode="json", exclude_none=True)`` fast path
    (falling back to ``model_dump(exclude_none=True, mode="json")`` when
    incomplete or customized). Indexed scalar columns are extracted alongside
    for scoped filtering.

    Args:
        event: ADK Event object.
        app_name: Name of the parent app.
        user_id: ID of the parent user.
        session_id: ID of the parent session.

    Returns:
        StoredEvent for database storage.
    """
    event_data = _normalize_event_data(_serialize_event(event))
    return StoredEvent(
        id=event.id,
        app_name=app_name,
        user_id=user_id,
        session_id=session_id,
        invocation_id=event.invocation_id,
        timestamp=datetime.fromtimestamp(event.timestamp, tz=UTC),
        event_data=event_data,
    )


def record_to_event(record: "StoredEvent") -> "Event":
    """Convert database record to ADK Event.

    Reconstruction is lossless for valid ADK payloads: the full Event is
    restored from ``event_data`` via Pydantic's guarded validator fast path
    or ``Event.model_validate()``.

    Args:
        record: Event database record.

    Returns:
        ADK Event object.
    """
    return _deserialize_event(_prepare_event_payload(record))


def filter_temp_state(state: "dict[str, Any]") -> "dict[str, Any]":
    """Return a JSON-safe copy of *state* with all ``temp:`` keys removed.

    ``temp:`` keys are process-local/session-runtime state and must never be
    written to persistent storage. Remaining values are coerced via ADK's
    ``make_json_safe_state`` so rich or non-JSON-serializable values are
    handled consistently with upstream ADK session services.

    Args:
        state: ADK state dictionary (may contain ``temp:`` prefixed keys).

    Returns:
        A new JSON-safe dict without any ``temp:``-prefixed keys.
    """
    filtered = {k: v for k, v in state.items() if not k.startswith("temp:")}
    return make_json_safe_state(filtered)


def split_scoped_state(state: "dict[str, Any]") -> "tuple[dict[str, Any], dict[str, Any], dict[str, Any]]":
    """Split state into app-scoped, user-scoped, and session-scoped buckets.

    Args:
        state: Full session state dict (temp: already stripped).

    Returns:
        Tuple of (app_state, user_state, session_state).
        app_state: keys starting with "app:"
        user_state: keys starting with "user:"
        session_state: all other keys
    """
    app_state: dict[str, Any] = {}
    user_state: dict[str, Any] = {}
    session_state: dict[str, Any] = {}
    for k, v in state.items():
        if k.startswith("app:"):
            app_state[k] = v
        elif k.startswith("user:"):
            user_state[k] = v
        else:
            session_state[k] = v
    return app_state, user_state, session_state


def merge_scoped_state(
    session_state: "dict[str, Any]",
    app_state: "dict[str, Any] | None" = None,
    user_state: "dict[str, Any] | None" = None,
) -> "dict[str, Any]":
    """Merge scoped state buckets into a single state dict.

    Priority: session_state is base, app_state and user_state overlay.
    This matches ADK's documented merge semantics on session load.

    Args:
        session_state: Per-session state.
        app_state: App-scoped state (shared across sessions for same app).
        user_state: User-scoped state (shared across sessions for same app+user).

    Returns:
        Merged state dict.
    """
    merged = dict(session_state)
    if app_state is not None:
        merged.update(app_state)
    if user_state is not None:
        merged.update(user_state)
    return merged


split_state_by_prefix = split_scoped_state
merge_state = merge_scoped_state


@final
class _PydanticModelCodec:
    """Guarded Pydantic v2 codec for deferred-build and standard BaseModel types.

    Rebuilds ``defer_build=True`` models (such as ``google.genai.types.Part`` and
    ``types.Content``) when ``__pydantic_complete__`` is ``False``, verifies
    that resolved codecs are real ``SchemaSerializer`` / ``SchemaValidator``
    instances before caching, and never caches ``MockValSer``.
    """

    __slots__ = ("_list_validator", "_lock", "_model_cls", "_serializer", "_validator")

    def __init__(self, model_cls: "type[BaseModel]") -> None:
        self._model_cls = model_cls
        self._lock = threading.Lock()
        self._serializer: Any = None
        self._validator: Any = None
        self._list_validator: Any = None

    def resolve_serializer(self) -> Any:
        """Return verified ``SchemaSerializer`` when safe, or ``None`` to fall back."""
        model_cls = self._model_cls
        if getattr(model_cls, "__pydantic_complete__", False) is True and model_cls.model_dump is BaseModel.model_dump:
            cached = self._serializer
            current = getattr(model_cls, "__pydantic_serializer__", None)
            if cached is not None and current is cached:
                return cached
        if not self._ensure_complete():
            return None
        if model_cls.model_dump is not BaseModel.model_dump:
            return None
        candidate = getattr(model_cls, "__pydantic_serializer__", None)
        if type(candidate).__name__ != "SchemaSerializer":
            return None
        with self._lock:
            self._serializer = candidate
        return candidate

    def resolve_validator(self, *, require_json_method: bool = False) -> Any:
        """Return verified ``SchemaValidator`` when safe, or ``None`` to fall back."""
        model_cls = self._model_cls
        if (
            getattr(model_cls, "__pydantic_complete__", False) is True
            and self.uses_default_classmethod("model_validate")
            and (not require_json_method or self.uses_default_classmethod("model_validate_json"))
        ):
            cached = self._validator
            current = getattr(model_cls, "__pydantic_validator__", None)
            if cached is not None and current is cached:
                return cached
        if not self._ensure_complete():
            return None
        if not self.uses_default_classmethod("model_validate"):
            return None
        if require_json_method and not self.uses_default_classmethod("model_validate_json"):
            return None
        candidate = getattr(model_cls, "__pydantic_validator__", None)
        if type(candidate).__name__ != "SchemaValidator":
            return None
        with self._lock:
            self._validator = candidate
        return candidate

    def resolve_list_validator(self) -> Any:
        """Return verified batch ``SchemaValidator`` for ``list[model_cls]``."""
        model_cls = self._model_cls
        if getattr(model_cls, "__pydantic_complete__", False) is True and self.uses_default_classmethod(
            "model_validate"
        ):
            cached = self._list_validator
            item_validator = getattr(model_cls, "__pydantic_validator__", None)
            if cached is not None and type(item_validator).__name__ == "SchemaValidator":
                return cached
        if not self._ensure_complete():
            return None
        if not self.uses_default_classmethod("model_validate"):
            return None
        item_validator = getattr(model_cls, "__pydantic_validator__", None)
        if type(item_validator).__name__ != "SchemaValidator":
            return None
        list_type: Any = GenericAlias(list, (model_cls,))
        try:
            adapter: Any = TypeAdapter(list_type)
        except Exception:
            return None
        candidate = getattr(adapter, "validator", None)
        if type(candidate).__name__ != "SchemaValidator":
            return None
        with self._lock:
            self._list_validator = candidate
        return candidate

    def uses_default_classmethod(self, method_name: str) -> bool:
        """Return whether ``model_cls`` inherits ``BaseModel``'s classmethod unchanged."""
        cls_method: Any = getattr(self._model_cls, method_name, None)
        base_method: Any = getattr(BaseModel, method_name, None)
        return getattr(cls_method, "__func__", None) is getattr(base_method, "__func__", None)

    def _ensure_complete(self) -> bool:
        model_cls = self._model_cls
        if getattr(model_cls, "__pydantic_complete__", False) is True:
            return True
        rebuild = getattr(model_cls, "model_rebuild", None)
        if callable(rebuild):
            try:
                rebuild()
            except Exception:
                return False
        return getattr(model_cls, "__pydantic_complete__", False) is True


_EVENT_CODEC: Final[_PydanticModelCodec] = _PydanticModelCodec(Event)


def _serialize_event(event: "Event") -> "dict[str, Any]":
    if type(event) is Event:
        serializer = _EVENT_CODEC.resolve_serializer()
        if serializer is not None:
            return cast("dict[str, Any]", serializer.to_python(event, mode="json", exclude_none=True))
    return event.model_dump(exclude_none=True, mode="json")


def _deserialize_event(event_data: "dict[str, Any]") -> "Event":
    validator = _EVENT_CODEC.resolve_validator()
    if validator is not None:
        return cast("Event", validator.validate_python(event_data))
    return Event.model_validate(event_data)


def _records_to_events(events: "list[StoredEvent]") -> "list[Event]":
    payloads = [_prepare_event_payload(event_record) for event_record in events]
    list_validator = _EVENT_CODEC.resolve_list_validator()
    if list_validator is not None:
        try:
            validated = cast("list[Event]", list_validator.validate_python(payloads))
        except Exception:
            validated = []
        else:
            if all(type(item) is Event for item in validated):
                return validated
    return [_deserialize_event(payload) for payload in payloads]


def _prepare_event_payload(record: "StoredEvent") -> "dict[str, Any]":
    event_data = _normalize_event_data(record["event_data"])
    if "id" not in event_data or "invocation_id" not in event_data or "timestamp" not in event_data:
        if event_data is record["event_data"]:
            event_data = dict(event_data)
        event_data.setdefault("id", record["id"])
        event_data.setdefault("invocation_id", record["invocation_id"])
        event_data.setdefault("timestamp", record["timestamp"].timestamp())
    return event_data


def _normalize_event_data(event_data: "dict[str, Any]") -> "dict[str, Any]":
    """Return event data without explicit ``actions: null`` entries.

    Google ADK guards an assigned ``event.actions = None`` during service
    writes, but explicit ``actions: null`` fails Pydantic model validation when
    restoring stored payloads. Copies only when ``actions`` is present and ``None``.
    """
    if "actions" in event_data and event_data["actions"] is None:
        normalized = dict(event_data)
        normalized.pop("actions", None)
        return normalized
    return event_data
