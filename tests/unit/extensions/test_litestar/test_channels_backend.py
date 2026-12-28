"""Unit tests for the Litestar channels backend payload budget and metrics."""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any, cast
from uuid import uuid4

import pytest

from sqlspec.exceptions import EventChannelError
from sqlspec.extensions.events import MAX_NOTIFY_BYTES, AsyncEventChannel, encode_notify_payload
from sqlspec.extensions.litestar.channels import SQLSpecChannelsBackend

if TYPE_CHECKING:
    from collections.abc import Sequence


class _StubEventChannel:
    """Minimal event channel exposing only what the backend uses."""

    def __init__(self, backend_name: str, metrics: "dict[str, float] | None" = None) -> None:
        self.backend_name = backend_name
        self._metrics = metrics or {}
        self.published: list[tuple[str, dict[str, Any], dict[str, Any] | None]] = []

    def metrics_snapshot(self) -> "dict[str, float]":
        return dict(self._metrics)

    async def publish_many(self, events: "Sequence[tuple[str, dict[str, Any], dict[str, Any] | None]]") -> list[str]:
        self.published.extend(events)
        return [uuid4().hex for _ in events]

    async def shutdown(self) -> None:
        return None


def _backend(backend_name: str, metrics: "dict[str, float] | None" = None) -> SQLSpecChannelsBackend:
    return SQLSpecChannelsBackend(cast("AsyncEventChannel", _StubEventChannel(backend_name, metrics)))


async def test_measure_matches_published_event_envelope() -> None:
    """measure() matches the notify envelope encoded from the event publish() hands to the channel."""
    stub = _StubEventChannel("notify")
    backend = SQLSpecChannelsBackend(cast("AsyncEventChannel", stub))
    data = b"payload bytes" * 40

    await backend.publish(data, ["c"])

    _, payload, metadata = stub.published[0]
    assert len(encode_notify_payload(uuid4().hex, payload, metadata).encode("utf-8")) == backend.measure(data)


async def test_fits_agrees_with_notify_encoding_at_boundary() -> None:
    """Encoding the published event raises exactly when fits() is False."""
    stub = _StubEventChannel("notify")
    backend = SQLSpecChannelsBackend(cast("AsyncEventChannel", stub))
    size = next(n for n in range(MAX_NOTIFY_BYTES) if backend.measure(b"x" * n) > MAX_NOTIFY_BYTES)

    await backend.publish(b"x" * (size - 1), ["c"])
    await backend.publish(b"x" * size, ["c"])

    _, fitting_payload, fitting_metadata = stub.published[0]
    _, oversized_payload, oversized_metadata = stub.published[1]
    assert backend.notify_budget == MAX_NOTIFY_BYTES
    assert backend.fits(b"x" * (size - 1)) is True
    encode_notify_payload(uuid4().hex, fitting_payload, fitting_metadata)
    assert backend.fits(b"x" * size) is False
    with pytest.raises(EventChannelError):
        encode_notify_payload(uuid4().hex, oversized_payload, oversized_metadata)


@pytest.mark.parametrize("backend_name", ["poll_queue", "notify_queue", "aq", "txeventq"])
def test_fits_non_notify_backends_always_true(backend_name: str) -> None:
    """Backends that do not carry payloads in NOTIFY have no payload budget."""
    backend = _backend(backend_name)

    assert backend.notify_budget is None
    assert backend.fits(b"x" * (MAX_NOTIFY_BYTES * 2)) is True


def test_backend_metrics_snapshot_merges_channel() -> None:
    """metrics_snapshot() keeps the channel's metrics and adds the backend queue counters."""
    channel_metrics = {"AsyncpgConfig.events.publish.native": 3.0, "AsyncpgConfig.events.ack": 2.0}
    backend = _backend("notify", channel_metrics)

    snapshot = backend.metrics_snapshot()

    assert {key: snapshot[key] for key in channel_metrics} == channel_metrics
    assert set(snapshot) == {*channel_metrics, "channels.output_queue_depth", "channels.dropped_message_count"}


@pytest.mark.parametrize("channel_prefix", ["litestar\n", "lite star", "1litestar", ""])
def test_invalid_channel_prefix_rejected(channel_prefix: str) -> None:
    """Channel prefixes must be plain identifiers, including no trailing newline."""
    with pytest.raises(ValueError, match="channel_prefix"):
        SQLSpecChannelsBackend(cast("AsyncEventChannel", _StubEventChannel("notify")), channel_prefix=channel_prefix)


class _GatedEventChannel:
    """Event channel stub with controllable async subscribe readiness gate."""

    def __init__(self, *, subscribe_error: "Exception | None" = None) -> None:
        self.backend_name = "notify"
        self.subscribe_started = asyncio.Event()
        self.release_subscribe = asyncio.Event()
        self.subscribe_calls: list[str] = []
        self.subscribe_error = subscribe_error

    async def subscribe(self, channel: str) -> None:
        self.subscribe_calls.append(channel)
        self.subscribe_started.set()
        await self.release_subscribe.wait()
        if self.subscribe_error is not None:
            raise self.subscribe_error

    async def iter_events(self, _channel: str, *, poll_interval: float) -> "Any":
        _ = poll_interval
        await asyncio.sleep(3600)
        if False:
            yield None

    async def ack(self, _event_id: str) -> None:
        return None

    async def shutdown(self) -> None:
        return None

    def metrics_snapshot(self) -> "dict[str, float]":
        return {}


class _MemoryAsyncpgNotifyConnection:
    """In-memory connection matching asyncpg LISTEN/NOTIFY drop-before-listen behavior."""

    def __init__(self) -> None:
        self.callbacks: dict[str, Any] = {}
        self.listened: set[str] = set()
        self.closed = False

    def is_closed(self) -> bool:
        return self.closed

    async def add_listener(self, channel: str, callback: Any) -> None:
        self.callbacks[channel] = callback

    async def remove_listener(self, channel: str, _callback: Any) -> None:
        self.callbacks.pop(channel, None)

    async def begin(self) -> None:
        return None

    async def commit(self) -> None:
        return None

    async def rollback(self) -> None:
        return None

    async def execute_many(self, raw_sql: str, parameter_sets: "list[tuple[str, str]]") -> None:
        if raw_sql.startswith("SELECT pg_notify("):
            for channel, payload in parameter_sets:
                callback = self.callbacks.get(channel)
                if callback is not None and channel in self.listened:
                    callback(self, 1, channel, payload)

    async def execute(self, statement: Any) -> None:
        raw_sql = statement.sql if hasattr(statement, "sql") else str(statement)
        if raw_sql.startswith("LISTEN "):
            self.listened.add(raw_sql.removeprefix("LISTEN ").strip().strip('"'))
            return
        if raw_sql.startswith("UNLISTEN "):
            self.listened.discard(raw_sql.removeprefix("UNLISTEN ").strip().strip('"'))
            return
        if raw_sql.startswith("SELECT pg_notify(") and hasattr(statement, "positional_parameters"):
            channel, payload = statement.positional_parameters
            callback = self.callbacks.get(channel)
            if callback is not None and channel in self.listened:
                callback(self, 1, channel, payload)


class _NoSubscribeEventChannel:
    """Stub lacking subscribe() to verify polling or custom backend compatibility."""

    def __init__(self) -> None:
        self.backend_name = "poll_queue"
        self.yielded = False

    async def iter_events(self, _channel: str, *, poll_interval: float) -> "Any":
        _ = poll_interval
        if not self.yielded:
            self.yielded = True
            yield type("_Msg", (), {"event_id": "1", "payload": {"data_b64": "Zmlyc3Q="}})()
        await asyncio.sleep(0)

    async def ack(self, _event_id: str) -> None:
        return None

    async def shutdown(self) -> None:
        return None

    def metrics_snapshot(self) -> "dict[str, float]":
        return {}


async def test_subscribe_awaits_event_channel_subscribe_before_returning() -> None:
    """subscribe() waits until the background worker completes listener setup."""
    stub = _GatedEventChannel()
    backend = SQLSpecChannelsBackend(cast("AsyncEventChannel", stub))
    await backend.on_startup()

    sub_task = asyncio.create_task(backend.subscribe(["chat"]))
    await stub.subscribe_started.wait()
    await asyncio.sleep(0)

    assert not sub_task.done()
    stub.release_subscribe.set()
    await sub_task
    assert len(stub.subscribe_calls) == 1

    await backend.on_shutdown()


async def test_subscribe_concurrent_callers_wait_until_listener_ready() -> None:
    """Concurrent subscribe() calls for the same channel both block until listener setup finishes."""
    stub = _GatedEventChannel()
    backend = SQLSpecChannelsBackend(cast("AsyncEventChannel", stub))
    await backend.on_startup()

    first_task = asyncio.create_task(backend.subscribe(["chat"]))
    await stub.subscribe_started.wait()
    second_task = asyncio.create_task(backend.subscribe(["chat"]))
    await asyncio.sleep(0)

    assert not first_task.done()
    assert not second_task.done()
    stub.release_subscribe.set()
    await asyncio.gather(first_task, second_task)
    assert len(stub.subscribe_calls) == 1

    await backend.on_shutdown()


async def test_subscribe_delivers_immediate_publish_without_sleep(monkeypatch: pytest.MonkeyPatch) -> None:
    """Messages published immediately after subscribe() arrive via native AsyncpgListenerHub without sleep."""
    pytest.importorskip("asyncpg")
    from sqlspec.adapters.asyncpg import AsyncpgConfig

    conn = _MemoryAsyncpgNotifyConnection()
    config = AsyncpgConfig(
        connection_config={"dsn": "postgresql://localhost/test"}, extension_config={"events": {"backend": "notify"}}
    )

    @asynccontextmanager
    async def _provide_connection(*_args: Any, **_kwargs: Any) -> AsyncIterator[_MemoryAsyncpgNotifyConnection]:
        yield conn

    @asynccontextmanager
    async def _provide_session(*_args: Any, **_kwargs: Any) -> AsyncIterator[_MemoryAsyncpgNotifyConnection]:
        yield conn

    monkeypatch.setattr(config, "provide_connection", _provide_connection)
    monkeypatch.setattr(config, "provide_session", _provide_session)

    backend = SQLSpecChannelsBackend(AsyncEventChannel(config), poll_interval=0.2)
    await backend.on_startup()
    stream = backend.stream_events()

    await backend.subscribe(["chat"])
    await backend.publish(b"hello", ["chat"])
    channel, payload = await asyncio.wait_for(anext(stream), timeout=1.0)

    assert (channel, payload) == ("chat", b"hello")
    await backend.on_shutdown()


async def test_subscribe_propagates_startup_error_and_cleans_up() -> None:
    """Listener startup errors surface directly from subscribe() and leave no active task mappings."""
    stub = _GatedEventChannel(subscribe_error=RuntimeError("listen failed"))
    stub.release_subscribe.set()
    backend = SQLSpecChannelsBackend(cast("AsyncEventChannel", stub))
    await backend.on_startup()

    with pytest.raises(RuntimeError, match="listen failed"):
        await backend.subscribe(["chat"])

    assert backend._tasks == {}
    assert backend._ready_states == {}
    assert backend._to_db_channel == {}
    assert not hasattr(backend, "_to_litestar_channel")
    await backend.on_shutdown()


async def test_subscribe_works_with_stub_lacking_subscribe_method() -> None:
    """Backends or stubs without subscribe() remain compatible with SQLSpecChannelsBackend.subscribe()."""
    stub = _NoSubscribeEventChannel()
    backend = SQLSpecChannelsBackend(cast("AsyncEventChannel", stub), poll_interval=0.05)
    await backend.on_startup()
    stream = backend.stream_events()

    await backend.subscribe(["chat"])
    channel, payload = await asyncio.wait_for(anext(stream), timeout=1.0)

    assert (channel, payload) == ("chat", b"first")
    await backend.on_shutdown()


@pytest.mark.parametrize("raw_bytes", [b"", b"hello"])
def test_payload_round_trip_preserves_empty_bytes(raw_bytes: bytes) -> None:
    """_decode_payload preserves valid empty byte payloads encoded as empty base64 text."""
    wrapped = SQLSpecChannelsBackend._wrap_payload(raw_bytes)
    assert SQLSpecChannelsBackend._decode_payload(wrapped) == raw_bytes


def test_db_channel_cache_is_bounded_for_publish_only_workers() -> None:
    """Publishing to many unique channels bounds _to_db_channel size."""
    from sqlspec.extensions.litestar.channels import _MAX_CHANNEL_CACHE_SIZE

    backend = _backend("notify")
    names = [backend._db_channel_name(f"topic-{idx}") for idx in range(_MAX_CHANNEL_CACHE_SIZE + 128)]
    assert len(names) == _MAX_CHANNEL_CACHE_SIZE + 128
    assert len(backend._to_db_channel) <= _MAX_CHANNEL_CACHE_SIZE
