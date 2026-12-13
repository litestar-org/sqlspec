"""Conversion functions for ADK memory records.

Provides utilities for extracting searchable text from ADK Content objects
and converting between ADK models and database records.
"""

from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Final, cast

from google.adk.memory.memory_entry import MemoryEntry
from google.genai import types

from sqlspec.extensions.adk.converters import _PydanticModelCodec
from sqlspec.extensions.adk.memory._types import StoredMemory
from sqlspec.utils.logging import get_logger
from sqlspec.utils.uuids import uuid4

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from google.adk.events.event import Event
    from google.adk.sessions import Session

__all__ = (
    "event_to_memory_record",
    "extract_content_text",
    "memory_entry_to_record",
    "record_to_memory_entry",
    "records_to_memory_entries",
    "session_to_memory_records",
)

logger = get_logger("sqlspec.extensions.adk.memory.converters")
_UNKNOWN_SESSION_ID = "__unknown_session_id__"
_CONTENT_CODEC: Final[_PydanticModelCodec] = _PydanticModelCodec(types.Content)


def extract_content_text(content: "types.Content") -> str:
    """Extract plain text from ADK Content for search indexing.

    Handles multi-modal Content.parts including text, function calls,
    function responses, and other part types. Non-text parts are indexed
    by their type for discoverability.

    Args:
        content: ADK Content object with parts list.

    Returns:
        Space-separated plain text extracted from all parts.
    """
    parts_text: list[str] = []

    if not content.parts:
        return ""

    for part in content.parts:
        if part.text:
            parts_text.append(part.text)
        elif part.function_call is not None:
            parts_text.append(f"function:{part.function_call.name}")
        elif part.function_response is not None:
            parts_text.append(f"response:{part.function_response.name}")

    return " ".join(parts_text)


def event_to_memory_record(
    event: "Event",
    session_id: str,
    app_name: str,
    user_id: str,
    scope: str = "user",
    embedding: "Sequence[float] | None" = None,
) -> "StoredMemory | None":
    """Convert an ADK Event to a stored memory record.

    Args:
        event: ADK Event object.
        session_id: ID of the parent session.
        app_name: Name of the application.
        user_id: ID of the user.
        scope: Visibility scope ('user' or 'app').
        embedding: Optional vector embedding stored alongside the entry.

    Returns:
        StoredMemory for database storage, or None if event has no content.
    """
    if event.content is None:
        return None

    content_text = extract_content_text(event.content)
    if not content_text.strip():
        return None

    content_dict = _serialize_content(event.content)

    custom_metadata = dict(event.custom_metadata) if event.custom_metadata else None

    now = datetime.now(UTC)

    return StoredMemory(
        id=str(uuid4()),
        session_id=session_id,
        app_name=app_name,
        user_id=user_id,
        scope=scope,
        event_id=event.id,
        author=event.author,
        timestamp=datetime.fromtimestamp(event.timestamp, tz=UTC),
        content_json=content_dict,
        content_text=content_text,
        metadata_json=custom_metadata,
        inserted_at=now,
        embedding=embedding,
    )


def memory_entry_to_record(
    entry: "MemoryEntry",
    app_name: str,
    user_id: str,
    extra_metadata: "dict[str, Any] | None" = None,
    scope: str = "user",
    embedding: "Sequence[float] | None" = None,
) -> "StoredMemory | None":
    """Convert an ADK MemoryEntry to a database record.

    Serializes the entry's ``content`` to ``content_json``, extracts text
    from ``content.parts`` for ``content_text``, and merges entry-level
    ``custom_metadata`` with the optional ``extra_metadata`` parameter.

    Args:
        entry: ADK MemoryEntry object.
        app_name: Name of the application.
        user_id: ID of the user.
        extra_metadata: Optional call-level metadata to merge with the
            entry's own ``custom_metadata``.
        scope: Visibility scope ('user' or 'app').
        embedding: Optional vector embedding stored alongside the entry.

    Returns:
        StoredMemory for database storage, or None if entry has no
        indexable content.
    """
    content_text = extract_content_text(entry.content)
    if not content_text.strip():
        return None

    content_dict = _serialize_content(entry.content)

    merged_metadata: dict[str, Any] | None = None
    if entry.custom_metadata or extra_metadata:
        merged_metadata = {}
        if extra_metadata:
            merged_metadata.update(extra_metadata)
        if entry.custom_metadata:
            merged_metadata.update(entry.custom_metadata)

    now = datetime.now(UTC)

    timestamp = now
    if entry.timestamp:
        try:
            timestamp = datetime.fromisoformat(entry.timestamp)
            if timestamp.tzinfo is None:
                timestamp = timestamp.replace(tzinfo=UTC)
        except (ValueError, TypeError):
            timestamp = now

    record_id = str(uuid4())
    return StoredMemory(
        id=record_id,
        session_id=_UNKNOWN_SESSION_ID,
        app_name=app_name,
        user_id=user_id,
        scope=scope,
        event_id=entry.id or record_id,
        author=entry.author or "",
        timestamp=timestamp,
        content_json=content_dict,
        content_text=content_text,
        metadata_json=merged_metadata,
        inserted_at=now,
        embedding=embedding,
    )


def session_to_memory_records(
    session: "Session",
    scope: str = "user",
    embeddings: "Mapping[str, Sequence[float]] | None" = None,
    custom_metadata: "Mapping[str, object] | None" = None,
) -> list["StoredMemory"]:
    """Convert a completed ADK Session to a list of stored memory records.

    Extracts all events with content from the session and converts
    them to memory records for storage.

    Args:
        session: ADK Session object with events.
        scope: Visibility scope ('user' or 'app').
        embeddings: Optional map of event id to vector embedding.
        custom_metadata: Optional portable metadata merged into each record's
            ``metadata_json``.

    Returns:
        List of StoredMemory objects for database storage.
    """
    records: list[StoredMemory] = []

    if not session.events:
        return records

    metadata_dict = dict(custom_metadata) if custom_metadata else None

    for event in session.events:
        record = event_to_memory_record(
            event=event,
            session_id=session.id,
            app_name=session.app_name,
            user_id=session.user_id,
            scope=scope,
            embedding=embeddings.get(event.id) if embeddings else None,
        )
        if record is not None:
            if metadata_dict:
                merged = dict(metadata_dict)
                if record.get("metadata_json"):
                    merged.update(record["metadata_json"] or {})
                record["metadata_json"] = merged
            records.append(record)

    return records


def record_to_memory_entry(record: "StoredMemory") -> "MemoryEntry":
    """Convert a database record to an ADK MemoryEntry.

    Direct entries (stored under the unknown-session sentinel) return the
    caller-supplied ``event_id`` as the entry id; event-derived records return
    their generated ``id``. ``custom_metadata`` is preserved and ``scope`` is
    propagated into the entry's custom metadata.

    Args:
        record: Memory database record.

    Returns:
        ADK MemoryEntry object with all available fields populated.
    """
    content = _deserialize_content(record["content_json"])
    return _build_memory_entry(record, content)


def records_to_memory_entries(records: list["StoredMemory"]) -> list["Any"]:
    """Convert a list of database records to ADK MemoryEntry objects.

    Uses a cached ``TypeAdapter(list[types.Content]).validate_python(...)``
    fast path once ``types.Content`` passes the deferred-build completeness
    check, falling back to single-record conversion when incomplete or on error.

    Args:
        records: List of memory database records.

    Returns:
        List of ADK MemoryEntry objects.
    """
    if not records:
        return []
    contents = _deserialize_contents([record["content_json"] for record in records])
    if contents is not None:
        return [_build_memory_entry(record, content) for record, content in zip(records, contents, strict=True)]
    return [record_to_memory_entry(record) for record in records]


def _serialize_content(content: "types.Content") -> "dict[str, Any]":
    if type(content) is types.Content:
        serializer = _CONTENT_CODEC.resolve_serializer()
        if serializer is not None:
            return cast("dict[str, Any]", serializer.to_python(content, mode="json", exclude_none=True))
    return content.model_dump(exclude_none=True, mode="json")


def _deserialize_content(payload: "dict[str, Any]") -> "types.Content":
    validator = _CONTENT_CODEC.resolve_validator()
    if validator is not None:
        return cast("types.Content", validator.validate_python(payload))
    return types.Content.model_validate(payload)


def _deserialize_contents(payloads: "list[dict[str, Any]]") -> "list[types.Content] | None":
    list_validator = _CONTENT_CODEC.resolve_list_validator()
    if list_validator is None:
        return None
    try:
        validated = cast("list[types.Content]", list_validator.validate_python(payloads))
    except Exception:
        return None
    if all(type(item) is types.Content for item in validated):
        return validated
    return None


def _build_memory_entry(record: "StoredMemory", content: "types.Content") -> "MemoryEntry":
    timestamp_str = record["timestamp"].isoformat() if record["timestamp"] else None
    custom_metadata = dict(record["metadata_json"] or {})
    if "scope" not in custom_metadata and record.get("scope"):
        custom_metadata["scope"] = record["scope"]
    entry_id = record["event_id"] if record["session_id"] == _UNKNOWN_SESSION_ID else record["id"]
    return MemoryEntry(
        id=entry_id, content=content, author=record["author"], timestamp=timestamp_str, custom_metadata=custom_metadata
    )
