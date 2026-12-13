"""Unit tests for ADK memory converters."""

import importlib.util
from datetime import UTC, datetime
from typing import Any

import pytest

if importlib.util.find_spec("google.genai") is None or importlib.util.find_spec("google.adk") is None:
    pytest.skip("google-adk not installed", allow_module_level=True)

from google.adk.events.event import Event
from google.adk.events.event_actions import EventActions
from google.adk.memory.memory_entry import MemoryEntry
from google.adk.sessions.session import Session
from google.genai import types

from sqlspec.extensions.adk.memory._types import StoredMemory
from sqlspec.extensions.adk.memory.converters import (
    event_to_memory_record,
    extract_content_text,
    memory_entry_to_record,
    record_to_memory_entry,
    records_to_memory_entries,
    session_to_memory_records,
)
from sqlspec.extensions.adk.memory.service import SQLSpecSyncMemoryService


class _MockSyncMemoryStore:
    def __init__(self) -> None:
        self.enabled = True
        self.inserted_batches: list[list[StoredMemory]] = []

    def insert_memory_entries(self, entries: list[StoredMemory], owner_id: object | None = None) -> int:
        self.inserted_batches.append(entries)
        return len(entries)

    def search_entries(
        self, *, query: str, app_name: str, user_id: str, limit: int | None = None
    ) -> list[StoredMemory]:
        return []


def _event(event_id: str, text: str | None) -> Event:
    content = types.Content(parts=[types.Part(text=text)]) if text is not None else None
    return Event(
        id=event_id,
        invocation_id="inv-1",
        author="user",
        content=content,
        actions=EventActions(),
        timestamp=datetime.now(UTC).timestamp(),
        partial=False,
        turn_complete=True,
    )


def test_extract_content_text_combines_parts() -> None:
    content = types.Content(
        parts=[
            types.Part(text="hello"),
            types.Part(function_call=types.FunctionCall(name="lookup")),
            types.Part(function_response=types.FunctionResponse(name="lookup", response={"output": "ok"})),
        ]
    )
    text = extract_content_text(content)
    assert "hello" in text
    assert "function:lookup" in text
    assert "response:lookup" in text


def test_event_to_memory_record_skips_empty_content() -> None:
    event = _event("evt-empty", " ")
    record = event_to_memory_record(event, session_id="session-1", app_name="app", user_id="user")
    assert record is None


def test_session_to_memory_records_roundtrip() -> None:
    session = Session(
        id="session-1", app_name="app", user_id="user", state={}, events=[_event("evt-1", "Hello memory")]
    )
    records = session_to_memory_records(session)
    assert len(records) == 1

    entry = record_to_memory_entry(records[0])
    assert entry.author == "user"
    assert entry.content is not None
    assert entry.content.parts is not None
    assert entry.content.parts[0].text == "Hello memory"


def test_memory_entry_to_record_generates_unique_event_id_when_missing() -> None:
    entry_a = MemoryEntry(content=types.Content(parts=[types.Part(text="First memory")]))
    entry_b = MemoryEntry(content=types.Content(parts=[types.Part(text="Second memory")]))

    record_a = memory_entry_to_record(entry_a, app_name="app", user_id="user")
    record_b = memory_entry_to_record(entry_b, app_name="app", user_id="user")

    assert record_a is not None
    assert record_b is not None
    assert record_a["event_id"] == record_a["id"]
    assert record_b["event_id"] == record_b["id"]
    assert record_a["event_id"] != ""
    assert record_a["event_id"] != record_b["event_id"]
    assert record_a["session_id"] == "__unknown_session_id__"


def test_memory_entry_to_record_keeps_caller_id_in_event_id() -> None:
    entry = MemoryEntry(id="profile", content=types.Content(parts=[types.Part(text="Profile data")]))

    record = memory_entry_to_record(entry, app_name="app", user_id="user")

    assert record is not None
    assert record["event_id"] == "profile"
    assert record["id"] != "profile"
    assert record_to_memory_entry(record).id == "profile"


def test_sync_memory_service_add_events_and_add_memory() -> None:
    store = _MockSyncMemoryStore()
    service = SQLSpecSyncMemoryService(store)  # type: ignore[arg-type]

    service.add_events_to_memory(
        app_name="app", user_id="user", events=[_event("evt-1", "Incremental memory")], session_id=None
    )
    service.add_memory(
        app_name="app",
        user_id="user",
        memories=[
            MemoryEntry(content=types.Content(parts=[types.Part(text="Direct memory 1")])),
            MemoryEntry(content=types.Content(parts=[types.Part(text="Direct memory 2")])),
        ],
    )

    assert len(store.inserted_batches) == 2
    assert store.inserted_batches[0][0]["session_id"] == "__unknown_session_id__"
    assert store.inserted_batches[0][0]["event_id"] == "evt-1"
    assert len(store.inserted_batches[1]) == 2
    assert store.inserted_batches[1][0]["event_id"] != store.inserted_batches[1][1]["event_id"]
    assert store.inserted_batches[1][0]["session_id"] == "__unknown_session_id__"


@pytest.mark.parametrize(
    ("role", "text"),
    [("user", "alpha memory"), ("model", "beta memory"), (None, "gamma memory")],
    ids=["user-role", "model-role", "no-role"],
)
def test_memory_content_single_and_batch_parity(role: str | None, text: str) -> None:
    """Content serialization omits None fields and batch record conversion matches single conversion."""
    content = types.Content(parts=[types.Part(text=text)], role=role)
    entry = MemoryEntry(id=f"id-{text}", content=content, author=role or "system")
    record = memory_entry_to_record(entry, app_name="app", user_id="user")
    assert record is not None
    assert record["content_json"] == content.model_dump(exclude_none=True, mode="json")
    if role is None:
        assert "role" not in record["content_json"]

    single = record_to_memory_entry(record)
    batch = records_to_memory_entries([record])
    assert len(batch) == 1
    assert batch[0].content == single.content == content
    assert batch[0].id == single.id == f"id-{text}"


def test_records_to_memory_entries_empty_and_multi_batch() -> None:
    """records_to_memory_entries handles empty lists and multi-item batches accurately."""
    assert records_to_memory_entries([]) == []

    session = Session(
        id="sess-batch",
        app_name="app",
        user_id="user",
        state={},
        events=[_event("evt-1", "First entry"), _event("evt-2", "Second entry")],
    )
    records = session_to_memory_records(session)
    entries = records_to_memory_entries(records)

    assert len(entries) == 2
    assert [entry.content.parts[0].text for entry in entries] == ["First entry", "Second entry"]


def test_memory_converters_cold_deferred_build_in_fresh_process() -> None:
    """Fresh deferred-build types.Content is rebuilt before caching SchemaSerializer and TypeAdapter."""
    import subprocess
    import sys

    script = """
from datetime import UTC, datetime
from google.genai import types
from sqlspec.extensions.adk.memory._types import StoredMemory
from sqlspec.extensions.adk.memory.converters import _CONTENT_CODEC, records_to_memory_entries

assert getattr(types.Content, "__pydantic_complete__", False) is False
assert type(getattr(types.Content, "__pydantic_serializer__", None)).__name__ == "MockValSer"

record = StoredMemory(
    id="mem-1",
    session_id="__unknown_session_id__",
    app_name="app",
    user_id="user",
    scope="user",
    event_id="evt-1",
    author="user",
    timestamp=datetime.now(UTC),
    content_json={"parts": [{"text": "cold content"}]},
    content_text="cold content",
    metadata_json=None,
    inserted_at=datetime.now(UTC),
    embedding=None,
)
entries = records_to_memory_entries([record])
assert len(entries) == 1
assert entries[0].content.parts[0].text == "cold content"
assert getattr(types.Content, "__pydantic_complete__", False) is True
assert type(_CONTENT_CODEC.resolve_list_validator()).__name__ == "SchemaValidator"
print("ok")
"""
    result = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, check=True)
    assert result.stdout.strip() == "ok"


def test_memory_converters_mock_val_ser_fallback_never_cached(monkeypatch: pytest.MonkeyPatch) -> None:
    """Incomplete or MockValSer Content never caches MockValSer and falls back to model_dump/validate."""
    from pydantic._internal._mock_val_ser import MockValSer

    from sqlspec.extensions.adk.converters import _PydanticModelCodec
    from sqlspec.extensions.adk.memory.converters import _CONTENT_CODEC

    fresh_codec = _PydanticModelCodec(types.Content)
    mock_ser: MockValSer[Any] = MockValSer("incomplete", code="class-not-fully-defined", val_or_ser="serializer")
    mock_val: MockValSer[Any] = MockValSer("incomplete", code="class-not-fully-defined", val_or_ser="validator")
    content = types.Content(parts=[types.Part(text="fallback")])
    entry = MemoryEntry(id="fallback-id", content=content, author="user")
    dump_calls: list[str] = []
    validate_calls: list[dict[str, object]] = []

    def fake_model_dump(self: types.Content, **_kwargs: object) -> dict[str, object]:
        text = self.parts[0].text if self.parts else ""
        dump_calls.append(text or "")
        return {"parts": [{"text": text}]}

    @classmethod  # type: ignore[misc]
    def fake_model_validate(_cls: type[types.Content], data: dict[str, object], **_kwargs: object) -> types.Content:
        validate_calls.append(data)
        return types.Content.model_construct(parts=[types.Part.model_construct(text="fallback")])

    monkeypatch.setattr(types.Content, "__pydantic_complete__", False)
    monkeypatch.setattr(types.Content, "__pydantic_serializer__", mock_ser)
    monkeypatch.setattr(types.Content, "__pydantic_validator__", mock_val)
    monkeypatch.setattr(types.Content, "model_rebuild", classmethod(lambda _cls: None))
    monkeypatch.setattr(types.Content, "model_dump", fake_model_dump)
    monkeypatch.setattr(types.Content, "model_validate", fake_model_validate)

    assert fresh_codec.resolve_serializer() is None
    assert fresh_codec.resolve_validator() is None
    assert fresh_codec.resolve_list_validator() is None
    assert fresh_codec._serializer is None
    assert fresh_codec._validator is None
    assert fresh_codec._list_validator is None

    assert _CONTENT_CODEC.resolve_serializer() is None
    assert _CONTENT_CODEC.resolve_validator() is None
    assert _CONTENT_CODEC.resolve_list_validator() is None
    assert type(_CONTENT_CODEC._serializer).__name__ != "MockValSer"
    assert type(_CONTENT_CODEC._validator).__name__ != "MockValSer"
    assert type(_CONTENT_CODEC._list_validator).__name__ != "MockValSer"

    record = memory_entry_to_record(entry, app_name="app", user_id="user")
    assert record is not None
    assert dump_calls == ["fallback"]

    entries = records_to_memory_entries([record])
    assert len(entries) == 1
    assert entries[0].content.parts[0].text == "fallback"
    assert validate_calls == [{"parts": [{"text": "fallback"}]}]
