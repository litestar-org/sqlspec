# pyright: reportPrivateUsage=false
"""Unit tests for adapter-specific event backend factories."""

import json
import logging
from datetime import UTC
from inspect import isawaitable
from types import SimpleNamespace
from typing import Any

import pytest

from sqlspec.exceptions import EventChannelError
from sqlspec.extensions.events import decode_notify_payload


def test_asyncpg_factory_notify_backend() -> None:
    """Asyncpg factory creates the transient notification backend."""
    pytest.importorskip("asyncpg")
    from sqlspec.adapters.asyncpg.config import AsyncpgConfig
    from sqlspec.adapters.asyncpg.events.backend import AsyncpgEventsBackend, create_event_backend

    config = AsyncpgConfig(connection_config={"dsn": "postgresql://localhost/test"})
    backend = create_event_backend(config, "notify", {})

    assert isinstance(backend, AsyncpgEventsBackend)
    assert backend.backend_name == "notify"
    assert backend.supports_sync is False
    assert backend.supports_async is True


def test_asyncpg_factory_notify_queue_backend() -> None:
    """Asyncpg factory creates hybrid durable backend."""
    pytest.importorskip("asyncpg")
    from sqlspec.adapters.asyncpg.config import AsyncpgConfig
    from sqlspec.adapters.asyncpg.events.backend import AsyncpgHybridEventsBackend, create_event_backend

    config = AsyncpgConfig(connection_config={"dsn": "postgresql://localhost/test"})
    backend = create_event_backend(config, "notify_queue", {})

    assert isinstance(backend, AsyncpgHybridEventsBackend)
    assert backend.backend_name == "notify_queue"
    assert backend._ensure_hub()._backend_name == "notify_queue"


def test_asyncpg_factory_unknown_backend_returns_none() -> None:
    """Asyncpg factory returns None for unknown backend names."""
    pytest.importorskip("asyncpg")
    from sqlspec.adapters.asyncpg.config import AsyncpgConfig
    from sqlspec.adapters.asyncpg.events.backend import create_event_backend

    config = AsyncpgConfig(connection_config={"dsn": "postgresql://localhost/test"})
    backend = create_event_backend(config, "unknown_backend", {})

    assert backend is None


def test_asyncpg_factory_rejects_single_connection_listener_pool() -> None:
    """Asyncpg native listeners reserve capacity for a publisher session."""
    pytest.importorskip("asyncpg")
    from sqlspec.adapters.asyncpg.config import AsyncpgConfig
    from sqlspec.adapters.asyncpg.events.backend import create_event_backend
    from sqlspec.exceptions import ImproperConfigurationError

    config = AsyncpgConfig(connection_config={"dsn": "postgresql://localhost/test", "max_size": 1})

    with pytest.raises(ImproperConfigurationError, match="max_size >= 2"):
        create_event_backend(config, "notify", {})


def test_asyncpg_factory_passes_extension_settings() -> None:
    """Asyncpg factory passes extension settings to hybrid backend."""
    pytest.importorskip("asyncpg")
    from sqlspec.adapters.asyncpg.config import AsyncpgConfig
    from sqlspec.adapters.asyncpg.events.backend import AsyncpgHybridEventsBackend, create_event_backend

    config = AsyncpgConfig(connection_config={"dsn": "postgresql://localhost/test"})
    backend = create_event_backend(config, "notify_queue", {"queue_table": "custom_queue", "lease_seconds": 60})
    assert isinstance(backend, AsyncpgHybridEventsBackend)
    assert backend._queue._table_name == "custom_queue"
    assert backend._queue._lease_seconds == 60


def test_psycopg_factory_notify_async() -> None:
    """Psycopg factory creates the notification backend for async config."""
    pytest.importorskip("psycopg")
    from sqlspec.adapters.psycopg.config import PsycopgAsyncConfig
    from sqlspec.adapters.psycopg.events.backend import PsycopgAsyncEventsBackend, create_event_backend

    config = PsycopgAsyncConfig(connection_config={"dbname": "test"})
    backend = create_event_backend(config, "notify", {})

    assert isinstance(backend, PsycopgAsyncEventsBackend)
    assert backend.supports_sync is False
    assert backend.supports_async is True


def test_psycopg_factory_notify_sync() -> None:
    """Psycopg factory creates the notification backend for sync config."""
    pytest.importorskip("psycopg")
    from sqlspec.adapters.psycopg.config import PsycopgSyncConfig
    from sqlspec.adapters.psycopg.events.backend import PsycopgSyncEventsBackend, create_event_backend

    config = PsycopgSyncConfig(connection_config={"dbname": "test"})
    backend = create_event_backend(config, "notify", {})

    assert isinstance(backend, PsycopgSyncEventsBackend)


def test_psycopg_factory_hybrid_backend() -> None:
    """Psycopg factory creates hybrid durable backend."""
    pytest.importorskip("psycopg")
    from sqlspec.adapters.psycopg.config import PsycopgAsyncConfig
    from sqlspec.adapters.psycopg.events.backend import PsycopgAsyncHybridEventsBackend, create_event_backend

    config = PsycopgAsyncConfig(connection_config={"dbname": "test"})
    backend = create_event_backend(config, "notify_queue", {})

    assert isinstance(backend, PsycopgAsyncHybridEventsBackend)
    assert backend.backend_name == "notify_queue"
    assert backend._ensure_hub()._backend_name == "notify_queue"


def test_psycopg_factory_unknown_returns_none() -> None:
    """Psycopg factory returns None for unknown backend names."""
    pytest.importorskip("psycopg")
    from sqlspec.adapters.psycopg.config import PsycopgAsyncConfig
    from sqlspec.adapters.psycopg.events.backend import create_event_backend

    config = PsycopgAsyncConfig(connection_config={"dbname": "test"})
    backend = create_event_backend(config, "unknown_backend", {})

    assert backend is None


def test_psycopg_factory_rejects_single_connection_listener_pool() -> None:
    """Psycopg native listeners reserve capacity for a publisher session."""
    pytest.importorskip("psycopg")
    from sqlspec.adapters.psycopg.config import PsycopgAsyncConfig
    from sqlspec.adapters.psycopg.events.backend import create_event_backend
    from sqlspec.exceptions import ImproperConfigurationError

    config = PsycopgAsyncConfig(connection_config={"dbname": "test", "max_size": 1})

    with pytest.raises(ImproperConfigurationError, match="max_size >= 2"):
        create_event_backend(config, "notify", {})


def test_psqlpy_factory_notify_backend() -> None:
    """Psqlpy factory creates the transient notification backend."""
    pytest.importorskip("psqlpy")
    from sqlspec.adapters.psqlpy.config import PsqlpyConfig
    from sqlspec.adapters.psqlpy.events.backend import PsqlpyEventsBackend, create_event_backend

    config = PsqlpyConfig(connection_config={"dsn": "postgresql://localhost/test"})
    backend = create_event_backend(config, "notify", {})

    assert isinstance(backend, PsqlpyEventsBackend)
    assert backend.backend_name == "notify"
    assert backend.supports_sync is False
    assert backend.supports_async is True


def test_psqlpy_factory_hybrid_backend() -> None:
    """Psqlpy factory creates hybrid durable backend."""
    pytest.importorskip("psqlpy")
    from sqlspec.adapters.psqlpy.config import PsqlpyConfig
    from sqlspec.adapters.psqlpy.events.backend import PsqlpyHybridEventsBackend, create_event_backend

    config = PsqlpyConfig(connection_config={"dsn": "postgresql://localhost/test"})
    backend = create_event_backend(config, "notify_queue", {})

    assert isinstance(backend, PsqlpyHybridEventsBackend)
    assert backend.backend_name == "notify_queue"
    assert backend._ensure_hub()._backend_name == "notify_queue"


def test_psqlpy_factory_hybrid_passes_settings() -> None:
    """Psqlpy hybrid backend passes extension settings to queue."""
    pytest.importorskip("psqlpy")
    from sqlspec.adapters.psqlpy.config import PsqlpyConfig
    from sqlspec.adapters.psqlpy.events.backend import PsqlpyHybridEventsBackend, create_event_backend

    config = PsqlpyConfig(connection_config={"dsn": "postgresql://localhost/test"})
    backend = create_event_backend(config, "notify_queue", {"queue_table": "custom_events", "lease_seconds": 45})
    assert isinstance(backend, PsqlpyHybridEventsBackend)
    assert backend._queue._table_name == "custom_events"
    assert backend._queue._lease_seconds == 45


def test_psqlpy_factory_unknown_returns_none() -> None:
    """Psqlpy factory returns None for unknown backend names."""
    pytest.importorskip("psqlpy")
    from sqlspec.adapters.psqlpy.config import PsqlpyConfig
    from sqlspec.adapters.psqlpy.events.backend import create_event_backend

    config = PsqlpyConfig(connection_config={"dsn": "postgresql://localhost/test"})
    backend = create_event_backend(config, "unknown_backend", {})

    assert backend is None


def test_psqlpy_factory_rejects_single_connection_listener_pool() -> None:
    """Psqlpy native listeners reserve capacity for a publisher session."""
    pytest.importorskip("psqlpy")
    from sqlspec.adapters.psqlpy.config import PsqlpyConfig
    from sqlspec.adapters.psqlpy.events.backend import create_event_backend
    from sqlspec.exceptions import ImproperConfigurationError

    config = PsqlpyConfig(connection_config={"dsn": "postgresql://localhost/test", "max_db_pool_size": 1})

    with pytest.raises(ImproperConfigurationError, match="max_db_pool_size >= 2"):
        create_event_backend(config, "notify", {})


def test_oracle_factory_aq_backend() -> None:
    """Oracle factory creates aq backend."""
    pytest.importorskip("oracledb")
    from sqlspec.adapters.oracledb.config import OracleSyncConfig
    from sqlspec.adapters.oracledb.events.backend import OracleSyncAQEventBackend, create_event_backend

    config = OracleSyncConfig(connection_config={"dsn": "localhost/xe"})
    backend = create_event_backend(config, "aq", {})

    assert isinstance(backend, OracleSyncAQEventBackend)
    assert backend.backend_name == "aq"
    assert backend.supports_sync is True
    assert backend.supports_async is False


def test_oracle_factory_custom_queue_name() -> None:
    """Oracle factory accepts custom queue name."""
    pytest.importorskip("oracledb")
    from sqlspec.adapters.oracledb.config import OracleSyncConfig
    from sqlspec.adapters.oracledb.events.backend import create_event_backend

    config = OracleSyncConfig(connection_config={"dsn": "localhost/xe"})
    backend = create_event_backend(config, "aq", {"aq_queue": "MY_CUSTOM_QUEUE"})
    assert backend is not None
    assert backend._queue_name == "MY_CUSTOM_QUEUE"


def test_oracle_factory_async_config() -> None:
    """Oracle AQ backend supports async configurations."""
    pytest.importorskip("oracledb")
    from sqlspec.adapters.oracledb.config import OracleAsyncConfig
    from sqlspec.adapters.oracledb.events.backend import OracleAsyncAQEventBackend, create_event_backend

    config = OracleAsyncConfig(connection_config={"dsn": "localhost/xe"})
    backend = create_event_backend(config, "aq", {})

    assert isinstance(backend, OracleAsyncAQEventBackend)
    assert backend.backend_name == "aq"
    assert backend.supports_sync is False
    assert backend.supports_async is True


def test_oracle_factory_unknown_returns_none() -> None:
    """Oracle factory returns None for unknown backend names."""
    pytest.importorskip("oracledb")
    from sqlspec.adapters.oracledb.config import OracleSyncConfig
    from sqlspec.adapters.oracledb.events.backend import create_event_backend

    config = OracleSyncConfig(connection_config={"dsn": "localhost/xe"})
    backend = create_event_backend(config, "notify", {})

    assert backend is None


@pytest.mark.parametrize("backend_name", ["aq", "txeventq"])
@pytest.mark.parametrize("is_async", [False, True])
async def test_oracle_backend_subclass_can_supply_a_custom_listener(backend_name: str, is_async: bool) -> None:
    pytest.importorskip("oracledb")
    from sqlspec.adapters.oracledb import OracleAsyncConfig, OracleSyncConfig
    from sqlspec.adapters.oracledb.events import create_event_backend

    config = OracleAsyncConfig() if is_async else OracleSyncConfig()
    backend = create_event_backend(config, backend_name, {})
    assert backend is not None
    requests: list[tuple[str, float]] = []

    def dequeue(channel: str, interval: float) -> None:
        requests.append((channel, interval))

    async def async_dequeue(channel: str, interval: float) -> None:
        dequeue(channel, interval)

    def ensure_hub(_backend: object) -> SimpleNamespace:
        return SimpleNamespace(dequeue=async_dequeue if is_async else dequeue)

    custom_type = type("CustomOracleBackend", (type(backend),), {"__slots__": (), "_ensure_hub": ensure_hub})
    result = custom_type(config).dequeue("orders", 0.25)
    assert (await result if isawaitable(result) else result) is None
    assert requests == [("orders", 0.25)]


@pytest.mark.parametrize("is_async", [False, True])
@pytest.mark.parametrize(("setting", "expected"), [(None, 2), ("DEQ_IMMEDIATE", 1), ("DEQ_ON_COMMIT", 2), (1, 1)])
def test_oracle_aq_visibility_reaches_dequeue_options(is_async: bool, setting: str | int | None, expected: int) -> None:
    from sqlspec.adapters.oracledb.config import OracleAsyncConfig, OracleSyncConfig
    from sqlspec.adapters.oracledb.events._hub import _apply_deq_options
    from sqlspec.adapters.oracledb.events.backend import (
        OracleAsyncAQEventBackend,
        OracleSyncAQEventBackend,
        create_event_backend,
    )

    config = OracleAsyncConfig() if is_async else OracleSyncConfig()
    backend = create_event_backend(config, "aq", {"aq_visibility": setting})
    assert isinstance(backend, (OracleAsyncAQEventBackend, OracleSyncAQEventBackend))
    queue = SimpleNamespace(deqoptions=SimpleNamespace(visibility=2, wait=0, correlation=None))

    _apply_deq_options(queue, backend._visibility, None, 1, "orders")

    assert queue.deqoptions.visibility == expected
    assert queue.deqoptions.correlation == "orders"


def test_oracle_factory_txeventq_backend() -> None:
    """Oracle factory creates a txeventq backend (sync)."""
    pytest.importorskip("oracledb")
    from sqlspec.adapters.oracledb.config import OracleSyncConfig
    from sqlspec.adapters.oracledb.events.backend import OracleSyncTxEventQEventBackend, create_event_backend

    config = OracleSyncConfig(connection_config={"dsn": "localhost/xe"})
    backend = create_event_backend(config, "txeventq", {})

    assert isinstance(backend, OracleSyncTxEventQEventBackend)
    assert backend.backend_name == "txeventq"
    assert backend.supports_sync is True
    assert backend.supports_async is False


def test_oracle_factory_txeventq_async() -> None:
    """Oracle factory creates a txeventq backend (async)."""
    pytest.importorskip("oracledb")
    from sqlspec.adapters.oracledb.config import OracleAsyncConfig
    from sqlspec.adapters.oracledb.events.backend import OracleAsyncTxEventQEventBackend, create_event_backend

    config = OracleAsyncConfig(connection_config={"dsn": "localhost/xe"})
    backend = create_event_backend(config, "txeventq", {})

    assert isinstance(backend, OracleAsyncTxEventQEventBackend)
    assert backend.backend_name == "txeventq"
    assert backend.supports_sync is False
    assert backend.supports_async is True


def test_oracle_factory_txeventq_custom_queue_name() -> None:
    """TxEventQ factory honors a custom queue name."""
    pytest.importorskip("oracledb")
    from sqlspec.adapters.oracledb.config import OracleSyncConfig
    from sqlspec.adapters.oracledb.events.backend import create_event_backend

    config = OracleSyncConfig(connection_config={"dsn": "localhost/xe"})
    backend = create_event_backend(config, "txeventq", {"aq_queue": "MY_TXEVENTQ"})

    assert backend is not None
    assert backend._queue_name == "MY_TXEVENTQ"


def test_oracle_txeventq_backend_labels_hub_with_backend_name() -> None:
    """TxEventQ backend propagates its backend_name to the shared AQ hub for logging."""
    pytest.importorskip("oracledb")
    from sqlspec.adapters.oracledb.config import OracleSyncConfig
    from sqlspec.adapters.oracledb.events.backend import OracleSyncTxEventQEventBackend, create_event_backend

    config = OracleSyncConfig(connection_config={"dsn": "localhost/xe"})
    backend = create_event_backend(config, "txeventq", {})

    assert isinstance(backend, OracleSyncTxEventQEventBackend)
    hub = backend._ensure_hub()
    assert hub._backend_name == "txeventq"


def test_oracle_txeventq_sync_backend_rejects_async_config() -> None:
    """The sync TxEventQ backend rejects an async config with a class-aware message."""
    pytest.importorskip("oracledb")
    from sqlspec.adapters.oracledb.config import OracleAsyncConfig
    from sqlspec.adapters.oracledb.events.backend import OracleSyncTxEventQEventBackend
    from sqlspec.exceptions import ImproperConfigurationError

    config = OracleAsyncConfig(connection_config={"dsn": "localhost/xe"})
    with pytest.raises(ImproperConfigurationError, match="OracleSyncTxEventQEventBackend requires a sync adapter"):
        OracleSyncTxEventQEventBackend(config, {})  # type: ignore[arg-type]  # pyright: ignore[reportArgumentType]


def test_oracle_txeventq_async_backend_rejects_sync_config() -> None:
    """The async TxEventQ backend rejects a sync config with a class-aware message."""
    pytest.importorskip("oracledb")
    from sqlspec.adapters.oracledb.config import OracleSyncConfig
    from sqlspec.adapters.oracledb.events.backend import OracleAsyncTxEventQEventBackend
    from sqlspec.exceptions import ImproperConfigurationError

    config = OracleSyncConfig(connection_config={"dsn": "localhost/xe"})
    with pytest.raises(ImproperConfigurationError, match="OracleAsyncTxEventQEventBackend requires an async adapter"):
        OracleAsyncTxEventQEventBackend(config, {})  # type: ignore[arg-type]  # pyright: ignore[reportArgumentType]


def test_oracle_backend_envelope_round_trip() -> None:
    """An Oracle event envelope parses back into an equivalent EventMessage."""
    pytest.importorskip("oracledb")
    from sqlspec.adapters.oracledb.events.backend import _build_envelope, _parse_message

    envelope = _build_envelope("alerts", "evt_round_trip", {"level": "high"}, {"source": "api"})
    message = _parse_message("alerts", envelope)

    assert message.event_id == "evt_round_trip"
    assert message.channel == "alerts"
    assert message.payload == {"level": "high"}
    assert message.metadata == {"source": "api"}


def test_public_notify_payload_budget_exports() -> None:
    """The notification payload budget and preflight helpers are public."""
    from sqlspec.extensions.events import MAX_NOTIFY_BYTES, fits_notify_payload, measure_notify_payload

    assert MAX_NOTIFY_BYTES == 7999
    assert callable(measure_notify_payload)
    assert callable(fits_notify_payload)


def _payload_measuring_exactly(size: int, event_id: str) -> "dict[str, Any]":
    """Build an ASCII payload whose encoded envelope measures ``size`` bytes."""
    from sqlspec.extensions.events import measure_notify_payload

    overhead = measure_notify_payload({"chunk": ""}, None, event_id=event_id)
    return {"chunk": "a" * (size - overhead)}


def test_measure_notify_payload_matches_encoded_ascii_bytes() -> None:
    """ASCII measurement equals the UTF-8 length of the encoded envelope."""
    from sqlspec.extensions.events import encode_notify_payload, measure_notify_payload

    payload = {"action": "test"}
    metadata = {"user": "admin"}

    encoded = encode_notify_payload("evt123", payload, metadata)

    assert measure_notify_payload(payload, metadata, event_id="evt123") == len(encoded.encode("utf-8"))


def test_measure_notify_payload_counts_multibyte_bytes() -> None:
    """Multibyte measurement counts UTF-8 bytes rather than characters."""
    from sqlspec.extensions.events import encode_notify_payload, measure_notify_payload

    payload = {"message": "héllo → 世界"}
    metadata = {"locale": "日本語"}

    encoded = encode_notify_payload("evt_unicode", payload, metadata)

    assert measure_notify_payload(payload, metadata, event_id="evt_unicode") == len(encoded.encode("utf-8"))
    assert len(encoded.encode("utf-8")) > len(encoded)


def test_measure_notify_payload_defaults_to_canonical_event_id_width() -> None:
    """Omitting the event ID measures the canonical backend UUID-hex shape."""
    from sqlspec.extensions.events import encode_notify_payload, measure_notify_payload
    from sqlspec.utils.uuids import uuid4

    payload = {"action": "refresh"}

    measured = measure_notify_payload(payload)
    encoded = encode_notify_payload(uuid4().hex, payload, None)

    assert measured == len(encoded.encode("utf-8"))


@pytest.mark.parametrize("event_id", ["e", "0123456789abcdef0123456789abcdef", "producer-shard-42-" + "x" * 64])
def test_measure_notify_payload_matches_encoding_for_explicit_event_ids(event_id: str) -> None:
    """Explicit event IDs of any width preflight exactly."""
    from sqlspec.extensions.events import encode_notify_payload, measure_notify_payload

    payload = {"action": "reindex", "shard": 42}
    metadata = {"origin": "batch"}

    encoded = encode_notify_payload(event_id, payload, metadata)

    assert measure_notify_payload(payload, metadata, event_id=event_id) == len(encoded.encode("utf-8"))


def test_notify_payload_at_maximum_bytes_publishes() -> None:
    """An envelope of exactly the maximum size fits and encodes."""
    from sqlspec.extensions.events import (
        MAX_NOTIFY_BYTES,
        encode_notify_payload,
        fits_notify_payload,
        measure_notify_payload,
    )

    event_id = "evt_boundary"
    payload = _payload_measuring_exactly(MAX_NOTIFY_BYTES, event_id)

    assert measure_notify_payload(payload, None, event_id=event_id) == 7999
    assert fits_notify_payload(payload, None, event_id=event_id) is True
    assert len(encode_notify_payload(event_id, payload, None).encode("utf-8")) == 7999


def test_notify_payload_one_byte_over_maximum_is_rejected() -> None:
    """An envelope one byte past the maximum fails preflight and encoding."""
    from sqlspec.exceptions import EventChannelError
    from sqlspec.extensions.events import (
        MAX_NOTIFY_BYTES,
        encode_notify_payload,
        fits_notify_payload,
        measure_notify_payload,
    )

    event_id = "evt_boundary"
    payload = _payload_measuring_exactly(MAX_NOTIFY_BYTES + 1, event_id)

    assert measure_notify_payload(payload, None, event_id=event_id) == 8000
    assert fits_notify_payload(payload, None, event_id=event_id) is False

    with pytest.raises(EventChannelError, match="8000"):
        encode_notify_payload(event_id, payload, None)


@pytest.mark.parametrize("microsecond", [0, 5, 123456])
def test_serialized_envelope_timestamp_width_is_constant(microsecond: int) -> None:
    """Envelope timestamps keep a constant width regardless of microsecond value."""
    import json
    from datetime import datetime

    from sqlspec.extensions.events import _payload

    published_at = datetime(2024, 1, 15, 10, 0, 0, microsecond, tzinfo=UTC)
    encoded = _payload._serialize_notify_envelope("evt_ts", {"action": "test"}, None, published_at)

    assert json.loads(encoded)["published_at"] == f"2024-01-15T10:00:00.{microsecond:06d}+00:00"


def test_encode_notify_payload_uses_fixed_width_microsecond_timestamp() -> None:
    """New envelopes carry a fixed-width UTC microsecond timestamp."""
    import json
    import re

    from sqlspec.extensions.events import encode_notify_payload

    published_at = json.loads(encode_notify_payload("evt_ts", {"action": "test"}, None))["published_at"]

    assert re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}\+00:00", published_at)
    assert len(published_at) == 32


@pytest.mark.parametrize(
    "legacy_timestamp", ["2024-01-15T10:00:00+00:00", "2024-01-15T10:00:00.123+00:00", "2024-01-15T10:00:00.123456"]
)
def test_decode_notify_payload_accepts_legacy_timestamp_widths(legacy_timestamp: str) -> None:
    """Envelopes emitted with variable-width ISO timestamps still decode."""
    import json

    from sqlspec.extensions.events import decode_notify_payload

    payload = json.dumps({"event_id": "evt_legacy", "payload": {"a": 1}, "published_at": legacy_timestamp})

    message = decode_notify_payload("alerts", payload)

    assert message.created_at.year == 2024
    assert message.created_at.month == 1
    assert message.created_at.day == 15
    assert message.created_at.hour == 10


def test_shared_encode_notify_payload() -> None:
    """Shared encode_notify_payload encodes payloads correctly."""
    import json

    from sqlspec.extensions.events import encode_notify_payload

    encoded = encode_notify_payload("evt123", {"action": "test"}, {"user": "admin"})
    decoded = json.loads(encoded)

    assert decoded["event_id"] == "evt123"
    assert decoded["payload"] == {"action": "test"}
    assert decoded["metadata"] == {"user": "admin"}
    assert "published_at" in decoded


def test_shared_decode_notify_payload() -> None:
    """Shared decode_notify_payload decodes payloads correctly."""
    import json

    from sqlspec.extensions.events import decode_notify_payload

    payload = json.dumps({
        "event_id": "evt456",
        "payload": {"data": "value"},
        "metadata": {"source": "test"},
        "published_at": "2024-01-15T10:00:00+00:00",
    })

    message = decode_notify_payload("test_channel", payload)

    assert message.event_id == "evt456"
    assert message.channel == "test_channel"
    assert message.payload == {"data": "value"}
    assert message.metadata == {"source": "test"}


def test_shared_decode_notify_payload_non_dict() -> None:
    """Shared decode_notify_payload wraps non-dict payloads."""
    import json

    from sqlspec.extensions.events import decode_notify_payload

    payload = json.dumps("simple_string")
    message = decode_notify_payload("channel", payload)

    assert message.payload == {"value": "simple_string"}


def test_shared_parse_event_timestamp() -> None:
    """Shared parse_event_timestamp decodes timestamps correctly."""
    import json

    from sqlspec.extensions.events import decode_notify_payload

    payload = json.dumps({"event_id": "evt_decode", "payload": {"action": "refresh"}, "metadata": None})

    message = decode_notify_payload("alerts", payload)

    assert message.event_id == "evt_decode"
    assert message.channel == "alerts"
    assert message.payload == {"action": "refresh"}


def test_decode_notify_payload_rejects_invalid_json() -> None:
    """Malformed JSON notification payloads raise EventChannelError."""
    with pytest.raises(EventChannelError, match="Malformed event notification payload"):
        decode_notify_payload("alerts", "{not-valid-json")


@pytest.mark.parametrize("bad_event_id", [123, None, "", ["evt"], {"id": "1"}])
def test_decode_notify_payload_rejects_non_string_event_id(bad_event_id: Any) -> None:
    """Notification payloads with non-string or empty event_id raise EventChannelError."""
    payload = json.dumps({"event_id": bad_event_id, "payload": {"a": 1}})
    with pytest.raises(EventChannelError, match="event_id must be a non-empty string"):
        decode_notify_payload("alerts", payload)


def test_oracle_backend_build_envelope() -> None:
    """Oracle AQ backend builds correct message envelope."""
    pytest.importorskip("oracledb")
    from sqlspec.adapters.oracledb.events.backend import _build_envelope

    envelope = _build_envelope("alerts", "evt_oracle", {"level": "high"}, {"source": "api"})

    assert envelope["channel"] == "alerts"
    assert envelope["event_id"] == "evt_oracle"
    assert envelope["payload"] == {"level": "high"}
    assert envelope["metadata"] == {"source": "api"}
    assert "published_at" in envelope


def test_shared_parse_timestamp_iso_string() -> None:
    """Shared parse_event_timestamp parses ISO timestamp strings."""
    from datetime import datetime

    from sqlspec.extensions.events import parse_event_timestamp

    result = parse_event_timestamp("2024-01-15T10:30:00+00:00")

    assert isinstance(result, datetime)
    assert result.tzinfo is not None


def test_shared_parse_timestamp_datetime() -> None:
    """Shared parse_event_timestamp passes through datetime objects."""
    from datetime import datetime

    from sqlspec.extensions.events import parse_event_timestamp

    now = datetime.now(UTC)
    result = parse_event_timestamp(now)

    assert result is now


def test_shared_parse_timestamp_invalid() -> None:
    """Shared parse_event_timestamp returns current time for invalid timestamps."""
    from datetime import datetime

    from sqlspec.extensions.events import parse_event_timestamp

    result = parse_event_timestamp("not a timestamp")

    assert isinstance(result, datetime)


def test_shared_parse_timestamp_naive_datetime() -> None:
    """Shared parse_event_timestamp adds UTC timezone to naive datetimes."""
    from datetime import datetime

    from sqlspec.extensions.events import parse_event_timestamp

    result = parse_event_timestamp("2024-06-15T12:00:00")

    assert isinstance(result, datetime)
    assert result.tzinfo == UTC


# Backend shutdown tests


def test_asyncpg_backend_has_shutdown() -> None:
    """Asyncpg listen_notify backend has shutdown method."""
    pytest.importorskip("asyncpg")
    from sqlspec.adapters.asyncpg.config import AsyncpgConfig
    from sqlspec.adapters.asyncpg.events.backend import AsyncpgEventsBackend

    config = AsyncpgConfig(connection_config={"dsn": "postgresql://localhost/test"})
    backend = AsyncpgEventsBackend(config)

    assert hasattr(backend, "shutdown")
    assert callable(backend.shutdown)


def test_asyncpg_hybrid_backend_has_shutdown() -> None:
    """Asyncpg hybrid backend has shutdown method."""
    pytest.importorskip("asyncpg")
    from sqlspec.adapters.asyncpg.config import AsyncpgConfig
    from sqlspec.adapters.asyncpg.events.backend import create_event_backend

    config = AsyncpgConfig(connection_config={"dsn": "postgresql://localhost/test"})
    backend = create_event_backend(config, "notify_queue", {})
    assert backend is not None
    assert hasattr(backend, "shutdown")
    assert callable(backend.shutdown)


async def test_asyncpg_backend_shutdown_idempotent() -> None:
    """Asyncpg backend shutdown is idempotent when no listener exists."""
    pytest.importorskip("asyncpg")
    from sqlspec.adapters.asyncpg.config import AsyncpgConfig
    from sqlspec.adapters.asyncpg.events.backend import AsyncpgEventsBackend

    config = AsyncpgConfig(connection_config={"dsn": "postgresql://localhost/test"})
    backend = AsyncpgEventsBackend(config)

    await backend.shutdown()
    await backend.shutdown()


async def test_asyncpg_hybrid_backend_shutdown_idempotent() -> None:
    """Asyncpg hybrid backend shutdown is idempotent when no listener exists."""
    pytest.importorskip("asyncpg")
    from sqlspec.adapters.asyncpg.config import AsyncpgConfig
    from sqlspec.adapters.asyncpg.events.backend import create_event_backend

    config = AsyncpgConfig(connection_config={"dsn": "postgresql://localhost/test"})
    backend = create_event_backend(config, "notify_queue", {})
    assert backend is not None
    await backend.shutdown()
    await backend.shutdown()


def test_psycopg_backend_has_shutdown() -> None:
    """Psycopg listen_notify backend has shutdown method."""
    pytest.importorskip("psycopg")
    from sqlspec.adapters.psycopg.config import PsycopgAsyncConfig
    from sqlspec.adapters.psycopg.events.backend import PsycopgAsyncEventsBackend

    config = PsycopgAsyncConfig(connection_config={"dbname": "test"})
    backend = PsycopgAsyncEventsBackend(config)

    assert hasattr(backend, "shutdown")
    assert callable(backend.shutdown)


def test_psycopg_hybrid_backend_has_shutdown() -> None:
    """Psycopg hybrid backend has shutdown method."""
    pytest.importorskip("psycopg")
    from sqlspec.adapters.psycopg.config import PsycopgAsyncConfig
    from sqlspec.adapters.psycopg.events.backend import create_event_backend

    config = PsycopgAsyncConfig(connection_config={"dbname": "test"})
    backend = create_event_backend(config, "notify_queue", {})
    assert backend is not None
    assert hasattr(backend, "shutdown")
    assert callable(backend.shutdown)


async def test_psycopg_backend_shutdown_idempotent() -> None:
    """Psycopg backend shutdown is idempotent when no listener exists."""
    pytest.importorskip("psycopg")
    from sqlspec.adapters.psycopg.config import PsycopgAsyncConfig
    from sqlspec.adapters.psycopg.events.backend import PsycopgAsyncEventsBackend

    config = PsycopgAsyncConfig(connection_config={"dbname": "test"})
    backend = PsycopgAsyncEventsBackend(config)

    await backend.shutdown()
    await backend.shutdown()


async def test_psycopg_hybrid_backend_shutdown_idempotent() -> None:
    """Psycopg hybrid backend shutdown is idempotent when no listener exists."""
    pytest.importorskip("psycopg")
    from sqlspec.adapters.psycopg.config import PsycopgAsyncConfig
    from sqlspec.adapters.psycopg.events.backend import PsycopgAsyncHybridEventsBackend, create_event_backend

    config = PsycopgAsyncConfig(connection_config={"dbname": "test"})
    backend = create_event_backend(config, "notify_queue", {})
    assert isinstance(backend, PsycopgAsyncHybridEventsBackend)
    await backend.shutdown()
    await backend.shutdown()


def test_psqlpy_backend_has_shutdown() -> None:
    """Psqlpy listen_notify backend has shutdown method."""
    pytest.importorskip("psqlpy")
    from sqlspec.adapters.psqlpy.config import PsqlpyConfig
    from sqlspec.adapters.psqlpy.events.backend import PsqlpyEventsBackend

    config = PsqlpyConfig(connection_config={"dsn": "postgresql://localhost/test"})
    backend = PsqlpyEventsBackend(config)

    assert hasattr(backend, "shutdown")
    assert callable(backend.shutdown)


def test_psqlpy_hybrid_backend_has_shutdown() -> None:
    """Psqlpy hybrid backend has shutdown method."""
    pytest.importorskip("psqlpy")
    from sqlspec.adapters.psqlpy.config import PsqlpyConfig
    from sqlspec.adapters.psqlpy.events.backend import create_event_backend

    config = PsqlpyConfig(connection_config={"dsn": "postgresql://localhost/test"})
    backend = create_event_backend(config, "notify_queue", {})
    assert backend is not None
    assert hasattr(backend, "shutdown")
    assert callable(backend.shutdown)


async def test_psqlpy_backend_shutdown_idempotent() -> None:
    """Psqlpy backend shutdown is idempotent when no listener exists."""
    pytest.importorskip("psqlpy")
    from sqlspec.adapters.psqlpy.config import PsqlpyConfig
    from sqlspec.adapters.psqlpy.events.backend import PsqlpyEventsBackend

    config = PsqlpyConfig(connection_config={"dsn": "postgresql://localhost/test"})
    backend = PsqlpyEventsBackend(config)

    await backend.shutdown()
    await backend.shutdown()


async def test_psqlpy_hybrid_backend_shutdown_idempotent() -> None:
    """Psqlpy hybrid backend shutdown is idempotent when no listener exists."""
    pytest.importorskip("psqlpy")
    from sqlspec.adapters.psqlpy.config import PsqlpyConfig
    from sqlspec.adapters.psqlpy.events.backend import create_event_backend

    config = PsqlpyConfig(connection_config={"dsn": "postgresql://localhost/test"})
    backend = create_event_backend(config, "notify_queue", {})
    assert backend is not None
    await backend.shutdown()
    await backend.shutdown()


def test_all_postgres_backends_have_shutdown() -> None:
    """All PostgreSQL backends have consistent shutdown method."""
    asyncpg = pytest.importorskip("asyncpg")
    psycopg = pytest.importorskip("psycopg")
    psqlpy = pytest.importorskip("psqlpy")

    from sqlspec.adapters.asyncpg.events.backend import AsyncpgEventsBackend, AsyncpgHybridEventsBackend
    from sqlspec.adapters.psqlpy.events.backend import PsqlpyEventsBackend, PsqlpyHybridEventsBackend
    from sqlspec.adapters.psycopg.events.backend import PsycopgAsyncEventsBackend, PsycopgAsyncHybridEventsBackend

    _ = asyncpg, psycopg, psqlpy

    backend_classes = [
        AsyncpgEventsBackend,
        AsyncpgHybridEventsBackend,
        PsycopgAsyncEventsBackend,
        PsycopgAsyncHybridEventsBackend,
        PsqlpyEventsBackend,
        PsqlpyHybridEventsBackend,
    ]

    for backend_class in backend_classes:
        assert hasattr(backend_class, "shutdown"), f"{backend_class.__name__} missing shutdown"


class _RecordingRuntime:
    def __init__(self) -> None:
        self.metrics: list[str] = []

    def increment_metric(self, name: str, value: float = 1.0) -> None:
        del value
        self.metrics.append(name)


class _ScriptedQueue:
    def __init__(self, results: "list[bool]", runtime: _RecordingRuntime) -> None:
        self._results = results
        self._runtime = runtime

    def ack(self, event_id: str) -> Any:
        del event_id
        return self._record("ack")

    def nack(self, event_id: str) -> Any:
        del event_id
        return self._record("nack")

    def _record(self, operation: str) -> bool:
        owned = self._results.pop(0)
        self._runtime.increment_metric(f"events.{operation}" if owned else f"events.{operation}.unowned")
        return owned


class _AsyncScriptedQueue(_ScriptedQueue):
    async def ack(self, event_id: str) -> bool:
        return bool(super().ack(event_id))

    async def nack(self, event_id: str) -> bool:
        return bool(super().nack(event_id))


@pytest.mark.parametrize("operation", ["ack", "nack"])
@pytest.mark.parametrize(
    "backend_path",
    [
        "sqlspec.adapters.asyncpg.events.backend:AsyncpgHybridEventsBackend",
        "sqlspec.adapters.psqlpy.events.backend:PsqlpyHybridEventsBackend",
        "sqlspec.adapters.psycopg.events.backend:PsycopgAsyncHybridEventsBackend",
        "sqlspec.adapters.psycopg.events.backend:PsycopgSyncHybridEventsBackend",
    ],
)
async def test_backend_counts_only_owned_settlements(backend_path: str, operation: str) -> None:
    """Table-queue backends delegate settlement metrics to the queue without double-counting."""
    pytest.importorskip("asyncpg")
    pytest.importorskip("psycopg")
    pytest.importorskip("psqlpy")
    import importlib

    module_name, class_name = backend_path.split(":")
    backend_class = getattr(importlib.import_module(module_name), class_name)
    backend = object.__new__(backend_class)
    runtime = _RecordingRuntime()
    backend._runtime = runtime
    backend._queue = (_AsyncScriptedQueue if backend_class.supports_async else _ScriptedQueue)([False, True], runtime)

    for _ in range(2):
        result = getattr(backend, operation)("event-1")
        if isawaitable(result):
            await result

    assert runtime.metrics == [f"events.{operation}.unowned", f"events.{operation}"]


@pytest.mark.parametrize(("config_name", "mode"), [("OracleSyncConfig", "sync"), ("OracleAsyncConfig", "async")])
def test_oracle_aq_backend_logs_backend_ready(config_name: str, mode: str, caplog: pytest.LogCaptureFixture) -> None:
    """Oracle AQ sync and async backends both emit the backend_ready DEBUG record."""
    pytest.importorskip("oracledb")
    from sqlspec.adapters.oracledb import config as oracle_config
    from sqlspec.adapters.oracledb.events.backend import create_event_backend

    config = getattr(oracle_config, config_name)(connection_config={"dsn": "localhost/xe"})
    with caplog.at_level(logging.DEBUG, logger="sqlspec.events.oracle"):
        create_event_backend(config, "aq", {})

    ready = [
        record.__dict__["extra_fields"]
        for record in caplog.records
        if record.getMessage() == "event.listen"
        and record.__dict__.get("extra_fields", {}).get("status") == "backend_ready"
    ]
    assert [fields["mode"] for fields in ready] == [mode]


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("backend_name", ["notify", "notify_queue"])
def test_psycopg_factory_allows_single_connection_pool_with_direct_dsn(mode: str, backend_name: str) -> None:
    """Psycopg native listeners allow max_size < 2 when direct_dsn supplies a dedicated listener connection."""
    pytest.importorskip("psycopg")
    from sqlspec.adapters.psycopg.config import PsycopgAsyncConfig, PsycopgSyncConfig
    from sqlspec.adapters.psycopg.events.backend import create_event_backend

    config_cls = PsycopgAsyncConfig if mode == "async" else PsycopgSyncConfig
    config = config_cls(
        connection_config={"dbname": "test", "max_size": 1},
        driver_features={"direct_dsn": "postgresql://direct:5432/db"},
    )
    backend = create_event_backend(config, backend_name, {})

    assert backend is not None
    assert backend.backend_name == backend_name
