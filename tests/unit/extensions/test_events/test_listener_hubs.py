"""Regression tests for persistent native event listener hubs."""

# pyright: reportPrivateUsage=false

import asyncio
import queue as stdlib_queue
import threading
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, contextmanager
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any
from weakref import WeakKeyDictionary

import pytest

from sqlspec.adapters.asyncpg._typing import AsyncpgInterfaceError, AsyncpgNativePoolConnectionProxy
from sqlspec.adapters.asyncpg.events._hub import AsyncpgListenerHub
from sqlspec.adapters.asyncpg.events.backend import AsyncpgEventsBackend, AsyncpgHybridEventsBackend
from sqlspec.adapters.oracledb.events import _hub as oracle_hub
from sqlspec.adapters.oracledb.events.backend import OracleAsyncAQEventBackend
from sqlspec.adapters.psqlpy.events._hub import PsqlpyListenerHub
from sqlspec.adapters.psqlpy.events.backend import PsqlpyEventsBackend, PsqlpyHybridEventsBackend
from sqlspec.adapters.psycopg.events._hub import PsycopgAsyncListenerHub, PsycopgSyncListenerHub
from sqlspec.adapters.psycopg.events.backend import (
    PsycopgAsyncEventsBackend,
    PsycopgAsyncHybridEventsBackend,
    PsycopgSyncEventsBackend,
    PsycopgSyncHybridEventsBackend,
)
from sqlspec.exceptions import ImproperConfigurationError
from sqlspec.extensions.events import EventMessage


class _AsyncConnectionContext:
    def __init__(self, connection: Any, tracker: Any | None = None) -> None:
        self.connection = connection
        self.tracker = tracker

    async def __aenter__(self) -> Any:
        if self.tracker is not None:
            self.tracker.connection_enters += 1
        return self.connection

    async def __aexit__(self, *_exc_info: object) -> None:
        if self.tracker is not None:
            self.tracker.connection_exits += 1


class _SyncConnectionContext:
    def __init__(self, connection: Any, tracker: Any) -> None:
        self.connection = connection
        self.tracker = tracker

    def __enter__(self) -> Any:
        self.tracker.connection_enters += 1
        return self.connection

    def __exit__(self, *_exc_info: object) -> None:
        self.tracker.connection_exits += 1


class _AsyncpgConnection:
    def __init__(self) -> None:
        self.callbacks: dict[str, Any] = {}
        self.executed: list[str] = []
        self.closed = False

    def is_closed(self) -> bool:
        return self.closed

    async def execute(self, statement: str) -> None:
        self.executed.append(statement)

    async def add_listener(self, channel: str, callback: Any) -> None:
        self.callbacks[channel] = callback

    async def remove_listener(self, channel: str, _callback: Any) -> None:
        self.callbacks.pop(channel, None)


class _StubRuntime:
    def __init__(self) -> None:
        self.metrics: list[str | tuple[str, float]] = []
        self.registered: list[tuple[str, Any]] = []

    def increment_metric(self, metric: str) -> None:
        self.metrics.append(metric)

    def record_metric(self, metric: str, value: float) -> None:
        self.metrics.append((metric, value))

    def register_lifecycle_hook(self, event: str, callback: Any) -> None:
        self.registered.append((event, callback))


class _AsyncpgConfig:
    def __init__(
        self, connection: _AsyncpgConnection, *replacement_connections: _AsyncpgConnection, capacity: int | None = None
    ) -> None:
        self.connections = [connection, *replacement_connections]
        self.connection_enters = 0
        self.connection_exits = 0
        self._runtime = _StubRuntime()
        self.extension_config = {"events": {"listener_queue_capacity": capacity}} if capacity is not None else {}

    def provide_connection(self) -> _AsyncConnectionContext:
        connection = self.connections[min(self.connection_enters, len(self.connections) - 1)]
        return _AsyncConnectionContext(connection, self)

    def get_observability_runtime(self) -> _StubRuntime:
        return self._runtime


class _PsqlpyListener:
    def __init__(self, emit_on_add: str | None = None, *, drop_ready_payloads: bool = False) -> None:
        self.emit_on_add = emit_on_add
        self.drop_ready_payloads = drop_ready_payloads
        self.callbacks: dict[str, Any] = {}
        self.listen_called = False
        self.listen_count = 0
        self.abort_count = 0
        self.emitted: list[tuple[str, str]] = []
        self.shutdown_count = 0
        self.started = False

    @property
    def is_started(self) -> bool:
        return self.started

    async def startup(self) -> None:
        self.started = True

    async def add_callback(self, *, channel: str, callback: Any) -> None:
        self.callbacks[channel] = callback
        if self.emit_on_add is not None:
            await callback(0, channel, self.emit_on_add)

    def listen(self) -> None:
        self.listen_called = True
        self.listen_count += 1

    async def emit(self, channel: str, payload: str) -> None:
        self.emitted.append((channel, payload))
        callback = self.callbacks.get(channel)
        if callback is not None:
            await callback(None, payload, channel, 0)

    async def clear_channel_callbacks(self, *, channel: str) -> None:
        self.callbacks.pop(channel, None)

    def abort_listen(self) -> None:
        self.listen_called = False
        self.abort_count += 1

    async def shutdown(self) -> None:
        self.shutdown_count += 1
        self.started = False


class _PsqlpyPool:
    def __init__(self, listener_handle: _PsqlpyListener, *replacement_listeners: _PsqlpyListener) -> None:
        self.listener_handles = [listener_handle, *replacement_listeners]
        self.listener_calls = 0

    def listener(self) -> _PsqlpyListener:
        listener = self.listener_handles[min(self.listener_calls, len(self.listener_handles) - 1)]
        self.listener_calls += 1
        return listener


class _PsqlpyConfig:
    def __init__(
        self,
        listener_handle: _PsqlpyListener | None = None,
        *replacement_listeners: _PsqlpyListener,
        capacity: int | None = None,
    ) -> None:
        self.listener_handle = listener_handle or _PsqlpyListener()
        self.pool = _PsqlpyPool(self.listener_handle, *replacement_listeners)
        self._runtime = _StubRuntime()
        self.extension_config = {"events": {"listener_queue_capacity": capacity}} if capacity is not None else {}

    async def provide_pool(self) -> _PsqlpyPool:
        return self.pool

    def provide_session(self) -> Any:
        return _PsqlpySession(self.listener_handle)

    def get_observability_runtime(self) -> _StubRuntime:
        return self._runtime


class _PsqlpyDriver:
    def __init__(self, listener: _PsqlpyListener) -> None:
        self.listener = listener

    async def execute(self, statement: Any) -> None:
        channel, payload = statement.parameters
        if self.listener.listen_called and not self.listener.drop_ready_payloads:
            await self.listener.emit(channel, payload)

    async def execute_script(self, statement: Any) -> None:
        await self.execute(statement)

    async def commit(self) -> None:
        return None


class _PsqlpySession:
    def __init__(self, listener: _PsqlpyListener) -> None:
        self.driver = _PsqlpyDriver(listener)

    async def __aenter__(self) -> _PsqlpyDriver:
        return self.driver

    async def __aexit__(self, *_exc_info: object) -> None:
        return None


class _PsycopgAsyncConnection:
    def __init__(self) -> None:
        self.executed: list[str] = []
        self.closed = False

    async def execute(self, statement: Any) -> None:
        self.executed.append(statement.as_string())

    async def set_autocommit(self, value: bool) -> None:
        _ = value

    def notifies(self, *, timeout: float, stop_after: int) -> AsyncIterator[Any]:
        _ = stop_after

        async def _empty() -> AsyncIterator[Any]:
            await asyncio.sleep(timeout)
            if False:
                yield object()

        return _empty()


class _PsycopgAsyncConfig:
    def __init__(
        self,
        connection: _PsycopgAsyncConnection,
        *replacement_connections: _PsycopgAsyncConnection,
        capacity: int | None = None,
    ) -> None:
        self.connections = [connection, *replacement_connections]
        self.connection_enters = 0
        self.connection_exits = 0
        self._runtime = _StubRuntime()
        self.extension_config = {"events": {"listener_queue_capacity": capacity}} if capacity is not None else {}

    def provide_connection(self) -> _AsyncConnectionContext:
        connection = self.connections[min(self.connection_enters, len(self.connections) - 1)]
        return _AsyncConnectionContext(connection, self)

    def get_observability_runtime(self) -> _StubRuntime:
        return self._runtime


class _PsycopgSyncConnection:
    def __init__(self) -> None:
        self.autocommit = False
        self.closed = False
        self.executed: list[str] = []

    def execute(self, statement: Any) -> None:
        self.executed.append(statement.as_string())

    def notifies(self, *, timeout: float, stop_after: int) -> list[Any]:
        _ = stop_after
        threading.Event().wait(timeout)
        return []


class _PsycopgSyncConfig:
    def __init__(
        self,
        connection: _PsycopgSyncConnection,
        *replacement_connections: _PsycopgSyncConnection,
        capacity: int | None = None,
    ) -> None:
        self.connections = [connection, *replacement_connections]
        self.connection_enters = 0
        self.connection_exits = 0
        self._runtime = _StubRuntime()
        self.extension_config = {"events": {"listener_queue_capacity": capacity}} if capacity is not None else {}

    def provide_connection(self) -> _SyncConnectionContext:
        connection = self.connections[min(self.connection_enters, len(self.connections) - 1)]
        return _SyncConnectionContext(connection, self)

    def get_observability_runtime(self) -> _StubRuntime:
        return self._runtime


class _Runtime:
    def __init__(self) -> None:
        self.metrics: list[tuple[str, float]] = []

    def increment_metric(self, metric: str, amount: float = 1.0) -> None:
        self.metrics.append((metric, amount))

    def record_metric(self, metric: str, value: float) -> None:
        self.metrics.append((metric, value))


class _HybridConfig:
    is_async = True

    def __init__(self) -> None:
        self.runtime = _Runtime()

    def get_observability_runtime(self) -> _Runtime:
        return self.runtime


class _PsycopgHybridConfig(_HybridConfig):
    pass


class _PsqlpyHybridConfig(_HybridConfig):
    pass


class _AsyncpgNativeConfig(_HybridConfig):
    pass


class _PsycopgNativeConfig(_HybridConfig):
    pass


class _PsqlpyNativeConfig(_HybridConfig):
    pass


class _PsycopgSyncNativeConfig(_HybridConfig):
    is_async = False


_PsycopgHybridConfig.__module__ = "sqlspec.adapters.psycopg.config"
_PsqlpyHybridConfig.__module__ = "sqlspec.adapters.psqlpy.config"
_AsyncpgNativeConfig.__module__ = "sqlspec.adapters.asyncpg.config"
_PsycopgNativeConfig.__module__ = "sqlspec.adapters.psycopg.config"
_PsqlpyNativeConfig.__module__ = "sqlspec.adapters.psqlpy.config"
_PsycopgSyncNativeConfig.__module__ = "sqlspec.adapters.psycopg.config"


class _TimeoutHub:
    def __init__(self) -> None:
        self.dequeue_calls = 0

    async def dequeue(self, _channel: str, _poll_interval: float) -> None:
        self.dequeue_calls += 1


class _SyncTimeoutHub:
    def dequeue(self, _channel: str, _poll_interval: float) -> None:
        return None


class _MarkerHub:
    def __init__(self, batch_size: int = 1) -> None:
        self.batch_size = batch_size
        self.dequeue_calls = 0

    async def dequeue(self, _channel: str, _poll_interval: float) -> str:
        self.dequeue_calls += 1
        return f'{{"batch_size":{self.batch_size},"marker_id":"marker-1"}}'


class _SyncMarkerHub:
    def __init__(self, batch_size: int = 1) -> None:
        self.batch_size = batch_size
        self.dequeue_calls = 0

    def dequeue(self, _channel: str, _poll_interval: float) -> str:
        self.dequeue_calls += 1
        return f'{{"batch_size":{self.batch_size},"marker_id":"marker-1"}}'


class _SequenceMarkerHub:
    def __init__(self, payloads: list[str]) -> None:
        self.payloads = iter(payloads)
        self.dequeue_calls = 0

    async def dequeue(self, _channel: str, _poll_interval: float) -> str:
        self.dequeue_calls += 1
        await asyncio.sleep(0)
        return next(self.payloads)


class _QueueFallback:
    def __init__(self) -> None:
        now = datetime.now(UTC)
        self.event = EventMessage(
            event_id="event-1",
            channel="alerts",
            payload={"ok": True},
            metadata=None,
            attempts=0,
            available_at=now,
            lease_expires_at=None,
            created_at=now,
        )
        self.dequeue_calls: list[tuple[str, float | None]] = []

    async def dequeue(self, channel: str, poll_interval: float | None = None) -> EventMessage | None:
        self.dequeue_calls.append((channel, poll_interval))
        return self.event

    async def dequeue_by_event_id(self, _event_id: str, _channel: str) -> None:
        return None


class _EmptyQueueFallback(_QueueFallback):
    async def dequeue(self, channel: str, poll_interval: float | None = None) -> None:
        self.dequeue_calls.append((channel, poll_interval))
        return


class _RecoveringQueueFallback(_QueueFallback):
    def __init__(self) -> None:
        super().__init__()
        self._remaining: list[EventMessage | None] = [self.event, self.event, None]

    async def dequeue(self, channel: str, poll_interval: float | None = None) -> EventMessage | None:
        self.dequeue_calls.append((channel, poll_interval))
        return self._remaining.pop(0)


class _SyncQueueFallback:
    def __init__(self) -> None:
        now = datetime.now(UTC)
        self.event = EventMessage(
            event_id="event-1",
            channel="alerts",
            payload={"ok": True},
            metadata=None,
            attempts=0,
            available_at=now,
            lease_expires_at=None,
            created_at=now,
        )
        self.dequeue_calls: list[tuple[str, float | None]] = []

    def dequeue(self, channel: str, poll_interval: float | None = None) -> EventMessage:
        self.dequeue_calls.append((channel, poll_interval))
        return self.event

    def dequeue_by_event_id(self, _event_id: str, _channel: str) -> None:
        return None


class _Options:
    def __init__(self) -> None:
        self.wait = -1
        self.visibility: int | None = None
        self.correlation: str | None = None


class _Queue:
    def __init__(self) -> None:
        self.deqoptions = _Options()


class _Thread(threading.Thread):
    def __init__(self) -> None:
        super().__init__()
        self.join_timeout: float | None = None

    def is_alive(self) -> bool:
        return True

    def join(self, timeout: float | None = None) -> None:
        self.join_timeout = timeout


async def _wait_for_async_consumers(hub: Any, channel: str, expected: int) -> None:
    for _ in range(50):
        queues = hub._queues.get(channel)
        if queues is not None and not isinstance(queues, asyncio.Queue) and len(queues) >= expected:
            return
        await asyncio.sleep(0.01)


def _wait_for_sync_consumers(hub: PsycopgSyncListenerHub, channel: str, expected: int) -> None:
    for _ in range(50):
        queues = hub._queues.get(channel)
        if queues is not None and len(queues) >= expected:
            return
        threading.Event().wait(0.01)


async def test_asyncpg_listener_hub_broadcasts_to_same_channel_consumers() -> None:
    payload = "payload-1"
    connection = _AsyncpgConnection()
    hub = AsyncpgListenerHub(_AsyncpgConfig(connection))  # type: ignore[arg-type]

    async def receive_once() -> str | None:
        return await hub.dequeue("alerts", 0.25)

    task_a = asyncio.create_task(receive_once())
    task_b = asyncio.create_task(receive_once())
    await _wait_for_async_consumers(hub, "alerts", 2)

    hub._dispatch("alerts", payload)

    result_a, result_b = await asyncio.gather(task_a, task_b)
    assert result_a == payload
    assert result_b == payload
    await hub.shutdown()


async def test_async_listener_hubs_acquire_one_listener_resource_for_many_channels() -> None:
    asyncpg_config = _AsyncpgConfig(_AsyncpgConnection())
    asyncpg_hub = AsyncpgListenerHub(asyncpg_config)  # type: ignore[arg-type]
    psycopg_config = _PsycopgAsyncConfig(_PsycopgAsyncConnection())
    psycopg_hub = PsycopgAsyncListenerHub(psycopg_config)  # type: ignore[arg-type]
    psqlpy_config = _PsqlpyConfig()
    psqlpy_hub = PsqlpyListenerHub(psqlpy_config)  # type: ignore[arg-type]

    await asyncpg_hub.subscribe("alerts")
    await asyncpg_hub.subscribe("metrics")
    await psycopg_hub.subscribe("alerts")
    await psycopg_hub.subscribe("metrics")
    await psqlpy_hub.subscribe("alerts")
    await psqlpy_hub.subscribe("metrics")

    assert asyncpg_config.connection_enters == 1
    assert psycopg_config.connection_enters == 1
    assert psqlpy_config.pool.listener_calls == 1
    assert psycopg_config.connections[0].executed[:2] == ['LISTEN "alerts"', 'LISTEN "metrics"']

    await asyncpg_hub.shutdown()
    await psycopg_hub.shutdown()
    await psqlpy_hub.shutdown()


def test_psycopg_sync_listener_hub_acquires_one_listener_resource_for_many_channels() -> None:
    config = _PsycopgSyncConfig(_PsycopgSyncConnection())
    hub = PsycopgSyncListenerHub(config)  # type: ignore[arg-type]

    hub.subscribe("alerts")
    hub.subscribe("metrics")

    assert config.connection_enters == 1

    hub.shutdown()
    assert config.connection_exits == 1


async def test_psqlpy_listener_hub_broadcasts_to_same_channel_consumers() -> None:
    payload = "payload-1"
    hub = PsqlpyListenerHub(_PsqlpyConfig())  # type: ignore[arg-type]

    async def receive_once() -> str | None:
        return await hub.dequeue("alerts", 0.25)

    task_a = asyncio.create_task(receive_once())
    task_b = asyncio.create_task(receive_once())
    await _wait_for_async_consumers(hub, "alerts", 2)

    hub._dispatch("alerts", payload)

    result_a, result_b = await asyncio.gather(task_a, task_b)
    assert result_a == payload
    assert result_b == payload
    await hub.shutdown()


async def test_psqlpy_listener_hub_attaches_consumer_before_callback_registration() -> None:
    payload = "payload-1"
    hub = PsqlpyListenerHub(_PsqlpyConfig(_PsqlpyListener(emit_on_add=payload)))  # type: ignore[arg-type]

    result = await hub.dequeue("alerts", 0.25)

    assert result == payload
    await hub.shutdown()


async def test_psqlpy_listener_hub_filters_ready_probe_payloads() -> None:
    listener = _PsqlpyListener()
    hub = PsqlpyListenerHub(_PsqlpyConfig(listener))  # type: ignore[arg-type]

    result = await hub.dequeue("alerts", 0.01)

    assert result is None
    assert listener.listen_called is True
    assert len(listener.emitted) == 1
    assert listener.emitted[0][0] == "alerts"
    await hub.shutdown()


async def test_psqlpy_listener_hub_treats_ready_probe_timeout_as_empty_poll() -> None:
    listener = _PsqlpyListener(drop_ready_payloads=True)
    hub = PsqlpyListenerHub(_PsqlpyConfig(listener))  # type: ignore[arg-type]

    result = await hub.dequeue("alerts", 0.01)

    assert result is None
    assert listener.listen_called is True
    assert listener.emitted == []
    await hub.shutdown()


async def test_psqlpy_listener_hub_rearms_for_new_channels() -> None:
    listener = _PsqlpyListener()
    hub = PsqlpyListenerHub(_PsqlpyConfig(listener))  # type: ignore[arg-type]

    assert await hub.dequeue("channel_a", 0.01) is None
    assert await hub.dequeue("channel_b", 0.01) is None

    assert listener.listen_count == 2
    assert listener.abort_count == 1
    assert [channel for channel, _ in listener.emitted] == ["channel_a", "channel_b"]
    assert all(payload.startswith("__sqlspec_psqlpy_ready__:") for _, payload in listener.emitted)
    await hub.shutdown()


async def test_psqlpy_listener_hub_reconnects_and_releases_listener_handles() -> None:
    first = _PsqlpyListener()
    replacement = _PsqlpyListener()
    config = _PsqlpyConfig(first, replacement)
    hub = PsqlpyListenerHub(config)  # type: ignore[arg-type]

    await hub.subscribe("alerts")
    first.started = False

    assert await hub.dequeue("alerts", 0.01) is None
    assert config.pool.listener_calls == 2
    assert first.shutdown_count == 1
    assert "alerts" in replacement.callbacks
    assert "events.listener.reconnect" in config.get_observability_runtime().metrics

    await hub.shutdown()
    assert replacement.shutdown_count == 1
    assert config.get_observability_runtime().metrics.count("events.listener.release") == 2


async def test_psycopg_async_listener_hub_broadcasts_to_same_channel_consumers() -> None:
    payload = "payload-1"
    connection = _PsycopgAsyncConnection()
    hub = PsycopgAsyncListenerHub(_PsycopgAsyncConfig(connection))  # type: ignore[arg-type]

    async def receive_once() -> str | None:
        return await hub.dequeue("alerts", 0.25)

    task_a = asyncio.create_task(receive_once())
    task_b = asyncio.create_task(receive_once())
    await _wait_for_async_consumers(hub, "alerts", 2)

    hub._dispatch("alerts", payload)

    result_a, result_b = await asyncio.gather(task_a, task_b)
    assert result_a == payload
    assert result_b == payload
    await hub.shutdown()


@pytest.mark.parametrize("hub_kind", ["asyncpg", "psqlpy", "psycopg"])
async def test_async_postgres_listener_hubs_drop_oldest_per_consumer(hub_kind: str) -> None:
    if hub_kind == "asyncpg":
        config = _AsyncpgConfig(_AsyncpgConnection(), capacity=2)
        hub = AsyncpgListenerHub(config)  # type: ignore[arg-type]
    elif hub_kind == "psqlpy":
        config = _PsqlpyConfig(capacity=2)
        hub = PsqlpyListenerHub(config)  # type: ignore[arg-type]
    else:
        config = _PsycopgAsyncConfig(_PsycopgAsyncConnection(), capacity=2)
        hub = PsycopgAsyncListenerHub(config)  # type: ignore[arg-type]

    await hub.subscribe("alerts")
    assert hub._get_consumer_queue("alerts") is not None
    hub._dispatch("alerts", "first")
    hub._dispatch("alerts", "second")
    hub._dispatch("alerts", "third")

    assert await hub.dequeue("alerts", 0.01) == "second"
    assert await hub.dequeue("alerts", 0.01) == "third"
    assert "events.listener.queue.dropped" in config.get_observability_runtime().metrics
    await hub.shutdown()
    assert ("events.listener.queue.depth", 0) in config.get_observability_runtime().metrics


async def test_asyncpg_listener_hub_reconnects_and_releases_listener_contexts() -> None:
    first = _AsyncpgConnection()
    replacement = _AsyncpgConnection()
    config = _AsyncpgConfig(first, replacement)
    hub = AsyncpgListenerHub(config)  # type: ignore[arg-type]

    await hub.subscribe("alerts")
    first.closed = True

    assert await hub.dequeue("alerts", 0.01) is None
    assert config.connection_enters == 2
    assert config.connection_exits == 1
    assert "alerts" in replacement.callbacks
    assert "events.listener.reconnect" in config.get_observability_runtime().metrics

    await hub.shutdown()
    assert config.connection_exits == 2
    assert config.get_observability_runtime().metrics.count("events.listener.release") == 2


async def test_psycopg_async_listener_hub_reconnects_and_releases_listener_contexts() -> None:
    first = _PsycopgAsyncConnection()
    replacement = _PsycopgAsyncConnection()
    config = _PsycopgAsyncConfig(first, replacement)
    hub = PsycopgAsyncListenerHub(config)  # type: ignore[arg-type]

    await hub.subscribe("alerts")
    first.closed = True

    assert await hub.dequeue("alerts", 0.01) is None
    assert config.connection_enters == 2
    assert config.connection_exits == 1
    assert 'LISTEN "alerts"' in replacement.executed
    assert "events.listener.reconnect" in config.get_observability_runtime().metrics

    await hub.shutdown()
    assert config.connection_exits == 2
    assert config.get_observability_runtime().metrics.count("events.listener.release") == 2


def test_psycopg_sync_listener_hub_broadcasts_to_same_channel_consumers() -> None:
    payload = "payload-1"
    hub = PsycopgSyncListenerHub(_PsycopgSyncConfig(_PsycopgSyncConnection()))  # type: ignore[arg-type]
    hub.subscribe("alerts")
    results: list[str | None] = []

    def receive_once() -> None:
        results.append(hub.dequeue("alerts", 0.25))

    thread_a = threading.Thread(target=receive_once)
    thread_b = threading.Thread(target=receive_once)
    thread_a.start()
    thread_b.start()
    _wait_for_sync_consumers(hub, "alerts", 2)

    hub._dispatch("alerts", payload)
    thread_a.join(timeout=1.0)
    thread_b.join(timeout=1.0)

    assert results == [payload, payload]
    hub.shutdown()


def test_psycopg_sync_listener_hub_drops_oldest_per_consumer() -> None:
    config = _PsycopgSyncConfig(_PsycopgSyncConnection(), capacity=2)
    hub = PsycopgSyncListenerHub(config)  # type: ignore[arg-type]
    hub.subscribe("alerts")
    assert hub._get_consumer_queue("alerts") is not None

    hub._dispatch("alerts", "first")
    hub._dispatch("alerts", "second")
    hub._dispatch("alerts", "third")

    assert hub.dequeue("alerts", 0.01) == "second"
    assert hub.dequeue("alerts", 0.01) == "third"
    assert "events.listener.queue.dropped" in config.get_observability_runtime().metrics
    hub.shutdown()
    assert ("events.listener.queue.depth", 0) in config.get_observability_runtime().metrics


def test_psycopg_sync_listener_hub_reconnects_and_releases_listener_contexts() -> None:
    first = _PsycopgSyncConnection()
    replacement = _PsycopgSyncConnection()
    config = _PsycopgSyncConfig(first, replacement)
    hub = PsycopgSyncListenerHub(config)  # type: ignore[arg-type]

    hub.subscribe("alerts")
    first.closed = True

    assert hub.dequeue("alerts", 0.01) is None
    assert config.connection_enters == 2
    assert config.connection_exits == 1
    assert 'LISTEN "alerts"' in replacement.executed
    assert "events.listener.reconnect" in config.get_observability_runtime().metrics

    hub.shutdown()
    assert config.connection_exits == 2
    assert config.get_observability_runtime().metrics.count("events.listener.release") == 2


async def test_asyncpg_hybrid_dequeue_polls_durable_queue_after_notify_timeout() -> None:
    config = _HybridConfig()
    await _assert_dropped_marker_recovers(
        AsyncpgHybridEventsBackend(config, _RecoveringQueueFallback()),  # type: ignore[arg-type]
        config,
    )


async def test_psycopg_hybrid_dequeue_polls_durable_queue_after_notify_timeout() -> None:
    pytest.importorskip("psycopg")
    from sqlspec.adapters.psycopg.events.backend import PsycopgAsyncHybridEventsBackend

    config = _PsycopgHybridConfig()
    await _assert_dropped_marker_recovers(
        PsycopgAsyncHybridEventsBackend(config, _RecoveringQueueFallback()),  # type: ignore[arg-type]
        config,
    )


async def test_psqlpy_hybrid_dequeue_polls_durable_queue_after_notify_timeout() -> None:
    pytest.importorskip("psqlpy")
    from sqlspec.adapters.psqlpy.events.backend import PsqlpyHybridEventsBackend

    config = _PsqlpyHybridConfig()
    await _assert_dropped_marker_recovers(
        PsqlpyHybridEventsBackend(config, _RecoveringQueueFallback()),  # type: ignore[arg-type]
        config,
    )


async def test_async_hybrid_batch_marker_drains_all_hinted_rows_without_waiting_again() -> None:
    configs_and_backends = [
        (_HybridConfig(), AsyncpgHybridEventsBackend),
        (_PsycopgHybridConfig(), PsycopgAsyncHybridEventsBackend),
        (_PsqlpyHybridConfig(), PsqlpyHybridEventsBackend),
    ]
    for config, backend_type in configs_and_backends:
        queue = _QueueFallback()
        hub = _MarkerHub(batch_size=3)
        backend = backend_type(config, queue)  # type: ignore[arg-type,call-arg]
        backend._hub = hub  # type: ignore[assignment]

        events = [await backend.dequeue("alerts", 0.5) for _ in range(3)]

        assert events == [queue.event, queue.event, queue.event]
        assert hub.dequeue_calls == 1
        assert queue.dequeue_calls == [("alerts", None)] * 3
        assert not any(metric == "events.marker.miss" for metric, _amount in config.runtime.metrics)


def test_sync_hybrid_batch_marker_drains_all_hinted_rows_without_waiting_again() -> None:
    config = _PsycopgSyncNativeConfig()
    queue = _SyncQueueFallback()
    hub = _SyncMarkerHub(batch_size=3)
    backend = PsycopgSyncHybridEventsBackend(config, queue)  # type: ignore[arg-type]
    backend._hub = hub  # type: ignore[assignment]

    events = [backend.dequeue("alerts", 0.5) for _ in range(3)]

    assert events == [queue.event, queue.event, queue.event]
    assert hub.dequeue_calls == 1
    assert queue.dequeue_calls == [("alerts", None)] * 3
    assert not any(metric == "events.marker.miss" for metric, _amount in config.runtime.metrics)


async def test_hybrid_marker_dedupe_adds_overlapping_flush_counts_once() -> None:
    config = _HybridConfig()
    queue = _QueueFallback()
    marker_a = '{"batch_size":2,"marker_id":"marker-a"}'
    marker_b = '{"batch_size":2,"marker_id":"marker-b"}'
    hub = _SequenceMarkerHub([marker_a, marker_a, marker_b, marker_b])
    backend = AsyncpgHybridEventsBackend(config, queue)  # type: ignore[arg-type]
    backend._hub = hub  # type: ignore[assignment]

    events = await asyncio.gather(*(backend.dequeue("alerts", 0.5) for _ in range(4)))

    assert events == [queue.event] * 4
    assert hub.dequeue_calls == 4
    assert queue.dequeue_calls == [("alerts", None)] * 4
    assert backend._marker_state._pending == {}
    assert list(backend._marker_state._seen) == [("alerts", "marker-a"), ("alerts", "marker-b")]


def test_hybrid_marker_dedupe_state_is_bounded() -> None:
    configs_and_backends = [
        (_HybridConfig(), AsyncpgHybridEventsBackend),
        (_PsycopgHybridConfig(), PsycopgAsyncHybridEventsBackend),
        (_PsqlpyHybridConfig(), PsqlpyHybridEventsBackend),
    ]
    for config, backend_type in configs_and_backends:
        backend = backend_type(config, _QueueFallback())  # type: ignore[arg-type,call-arg]
        for index in range(1_025):
            assert backend._marker_state.register("alerts", f"marker-{index}", 1) == (True, True)

        assert len(backend._marker_state._seen) == 1_024
        assert ("alerts", "marker-0") not in backend._marker_state._seen


async def test_hybrid_backend_does_not_double_count_table_queue_empty_poll() -> None:
    config = _HybridConfig()
    backend = AsyncpgHybridEventsBackend(config, _EmptyQueueFallback())  # type: ignore[arg-type]
    backend._hub = _TimeoutHub()  # type: ignore[assignment]

    assert await backend.dequeue("alerts", 0.01) is None
    assert not any(metric == "events.poll.empty" for metric, _amount in config.runtime.metrics)
    assert not any(metric == "events.marker.miss" for metric, _amount in config.runtime.metrics)
    assert ("events.listener.timeout", 1.0) in config.runtime.metrics


async def test_async_native_notify_timeout_records_empty_wait() -> None:
    configs_and_backends = [
        (_AsyncpgNativeConfig(), AsyncpgEventsBackend),
        (_PsycopgNativeConfig(), PsycopgAsyncEventsBackend),
        (_PsqlpyNativeConfig(), PsqlpyEventsBackend),
    ]
    for config, backend_type in configs_and_backends:
        backend = backend_type(config)  # type: ignore[arg-type,call-arg]
        backend._hub = _TimeoutHub()  # type: ignore[assignment]

        assert await backend.dequeue("alerts", 0.01) is None
        assert ("events.listener.timeout", 1.0) in config.runtime.metrics


def test_sync_native_notify_timeout_records_empty_wait() -> None:
    config = _PsycopgSyncNativeConfig()
    backend = PsycopgSyncEventsBackend(config)  # type: ignore[arg-type]
    backend._hub = _SyncTimeoutHub()  # type: ignore[assignment]

    assert backend.dequeue("alerts", 0.01) is None
    assert ("events.listener.timeout", 1.0) in config.runtime.metrics


def test_oracle_aq_options_round_subsecond_wait_up_to_one_second() -> None:
    queue = _Queue()

    oracle_hub._apply_deq_options(queue, None, None, 0.5, "alerts")

    assert queue.deqoptions.wait == 1
    assert queue.deqoptions.correlation == "alerts"


def test_psycopg_sync_shutdown_submits_stop_before_setting_stop_flag() -> None:
    hub = PsycopgSyncListenerHub(_PsycopgSyncConfig(_PsycopgSyncConnection()))  # type: ignore[arg-type]
    thread = _Thread()
    stop_states: list[bool] = []
    submitted_ops: list[str] = []

    class _RecordingCommandQueue(stdlib_queue.Queue[Any]):
        def put(self, item: Any, block: bool = True, timeout: float | None = None) -> None:
            op, _channel, done, _error_box = item
            submitted_ops.append(op)
            if op == "stop":
                stop_states.append(hub._stopping.is_set())
            done.set()

    hub._command_queue = _RecordingCommandQueue()
    hub._worker_thread = thread
    hub._queues["alerts"] = WeakKeyDictionary()

    hub.shutdown()

    assert submitted_ops == ["unlisten", "stop"]
    assert stop_states == [False]
    assert thread.join_timeout == 3.0


async def test_asyncpg_hub_registers_pool_destroying_hook_after_subscribe() -> None:
    """Hub registers shutdown for on_pool_destroying once it acquires its connection."""
    connection = _AsyncpgConnection()
    config = _AsyncpgConfig(connection)
    hub = AsyncpgListenerHub(config)  # type: ignore[arg-type]

    assert config.get_observability_runtime().registered == []

    await hub.subscribe("alerts")
    registered = config.get_observability_runtime().registered
    assert len(registered) == 1
    assert registered[0][0] == "on_pool_destroying"

    # Second subscribe must not re-register the same hook.
    await hub.subscribe("metrics")
    assert len(config.get_observability_runtime().registered) == 1
    await hub.shutdown()


async def test_psqlpy_hub_registers_pool_destroying_hook_after_subscribe() -> None:
    config = _PsqlpyConfig()
    hub = PsqlpyListenerHub(config)  # type: ignore[arg-type]

    assert config.get_observability_runtime().registered == []

    await hub.subscribe("alerts")
    registered = config.get_observability_runtime().registered
    assert len(registered) == 1
    assert registered[0][0] == "on_pool_destroying"
    await hub.shutdown()


async def test_psycopg_async_hub_registers_pool_destroying_hook_after_subscribe() -> None:
    connection = _PsycopgAsyncConnection()
    config = _PsycopgAsyncConfig(connection)
    hub = PsycopgAsyncListenerHub(config)  # type: ignore[arg-type]

    assert config.get_observability_runtime().registered == []

    await hub.subscribe("alerts")
    registered = config.get_observability_runtime().registered
    assert len(registered) == 1
    assert registered[0][0] == "on_pool_destroying"
    await hub.shutdown()


async def _assert_dropped_marker_recovers(backend: Any, config: _HybridConfig) -> None:
    queue = backend._queue
    hub = _TimeoutHub()
    backend._hub = hub

    first = await backend.dequeue("alerts", 0.25)
    second = await backend.dequeue("alerts", 0.25)
    exhausted = await backend.dequeue("alerts", 0.25)

    assert first is queue.event
    assert second is queue.event
    assert exhausted is None
    assert hub.dequeue_calls == 1
    assert queue.dequeue_calls == [("alerts", None), ("alerts", None), ("alerts", None)]
    metric_names = [name for name, _ in config.runtime.metrics]
    assert "events.marker.miss" in metric_names
    assert "events.poll.fallback" in metric_names
    assert "events.dequeue.latency_ms" in metric_names


async def test_listener_hub_refuses_transaction_pooler_without_direct_dsn() -> None:
    """All four PostgreSQL ListenerHub classes raise ImproperConfigurationError in transaction mode without direct_dsn."""
    asyncpg_cfg = _AsyncpgConfig(_AsyncpgConnection())
    asyncpg_cfg.driver_features = {"pooler_mode": "transaction", "direct_dsn": None}  # type: ignore[attr-defined]
    asyncpg_hub = AsyncpgListenerHub(asyncpg_cfg)  # type: ignore[arg-type]
    with pytest.raises(ImproperConfigurationError, match="direct_dsn"):
        await asyncpg_hub.subscribe("alerts")

    psycopg_async_cfg = _PsycopgAsyncConfig(_PsycopgAsyncConnection())
    psycopg_async_cfg.driver_features = {"pooler_mode": "statement", "direct_dsn": None}  # type: ignore[attr-defined]
    psycopg_async_hub = PsycopgAsyncListenerHub(psycopg_async_cfg)  # type: ignore[arg-type]
    with pytest.raises(ImproperConfigurationError, match="direct_dsn"):
        await psycopg_async_hub.subscribe("alerts")

    psycopg_sync_cfg = _PsycopgSyncConfig(_PsycopgSyncConnection())
    psycopg_sync_cfg.driver_features = {"pooler_mode": "transaction", "direct_dsn": None}  # type: ignore[attr-defined]
    psycopg_sync_hub = PsycopgSyncListenerHub(psycopg_sync_cfg)  # type: ignore[arg-type]
    with pytest.raises(ImproperConfigurationError, match="direct_dsn"):
        psycopg_sync_hub.subscribe("alerts")

    psqlpy_cfg = _PsqlpyConfig()
    psqlpy_cfg.driver_features = {"pooler_mode": "transaction", "direct_dsn": None}  # type: ignore[attr-defined]
    psqlpy_hub = PsqlpyListenerHub(psqlpy_cfg)  # type: ignore[arg-type]
    with pytest.raises(ImproperConfigurationError, match="direct_dsn"):
        await psqlpy_hub.subscribe("alerts")


async def test_listener_hub_routes_over_direct_dsn() -> None:
    """All four PostgreSQL ListenerHub classes route listener connections through derive_direct_config()."""
    pooled_asyncpg_conn = _AsyncpgConnection()
    direct_asyncpg_conn = _AsyncpgConnection()
    pooled_asyncpg_cfg = _AsyncpgConfig(pooled_asyncpg_conn)
    direct_asyncpg_cfg = _AsyncpgConfig(direct_asyncpg_conn)
    pooled_asyncpg_cfg.driver_features = {  # type: ignore[attr-defined]
        "pooler_mode": "transaction",
        "direct_dsn": "postgresql://direct:5432/db",
    }
    pooled_asyncpg_cfg.derive_direct_config = lambda: direct_asyncpg_cfg  # type: ignore[attr-defined]

    asyncpg_hub = AsyncpgListenerHub(pooled_asyncpg_cfg)  # type: ignore[arg-type]
    await asyncpg_hub.subscribe("alerts")
    assert pooled_asyncpg_cfg.connection_enters == 0
    assert direct_asyncpg_cfg.connection_enters == 1
    assert direct_asyncpg_conn.executed == ['LISTEN "alerts"']
    await asyncpg_hub.shutdown()

    pooled_psycopg_async_conn = _PsycopgAsyncConnection()
    direct_psycopg_async_conn = _PsycopgAsyncConnection()
    pooled_psycopg_async_cfg = _PsycopgAsyncConfig(pooled_psycopg_async_conn)
    direct_psycopg_async_cfg = _PsycopgAsyncConfig(direct_psycopg_async_conn)
    pooled_psycopg_async_cfg.driver_features = {  # type: ignore[attr-defined]
        "pooler_mode": "transaction",
        "direct_dsn": "postgresql://direct:5432/db",
    }
    pooled_psycopg_async_cfg.derive_direct_config = lambda: direct_psycopg_async_cfg  # type: ignore[attr-defined]

    psycopg_async_hub = PsycopgAsyncListenerHub(pooled_psycopg_async_cfg)  # type: ignore[arg-type]
    await psycopg_async_hub.subscribe("alerts")
    assert pooled_psycopg_async_cfg.connection_enters == 0
    assert direct_psycopg_async_cfg.connection_enters == 1
    await psycopg_async_hub.shutdown()

    pooled_psycopg_sync_conn = _PsycopgSyncConnection()
    direct_psycopg_sync_conn = _PsycopgSyncConnection()
    pooled_psycopg_sync_cfg = _PsycopgSyncConfig(pooled_psycopg_sync_conn)
    direct_psycopg_sync_cfg = _PsycopgSyncConfig(direct_psycopg_sync_conn)
    pooled_psycopg_sync_cfg.driver_features = {  # type: ignore[attr-defined]
        "pooler_mode": "transaction",
        "direct_dsn": "postgresql://direct:5432/db",
    }
    pooled_psycopg_sync_cfg.derive_direct_config = lambda: direct_psycopg_sync_cfg  # type: ignore[attr-defined]

    psycopg_sync_hub = PsycopgSyncListenerHub(pooled_psycopg_sync_cfg)  # type: ignore[arg-type]
    psycopg_sync_hub.subscribe("alerts")
    assert pooled_psycopg_sync_cfg.connection_enters == 0
    assert direct_psycopg_sync_cfg.connection_enters == 1
    psycopg_sync_hub.shutdown()

    pooled_psqlpy_cfg = _PsqlpyConfig()
    direct_psqlpy_cfg = _PsqlpyConfig()
    pooled_psqlpy_cfg.driver_features = {  # type: ignore[attr-defined]
        "pooler_mode": "transaction",
        "direct_dsn": "postgresql://direct:5432/db",
    }
    pooled_psqlpy_cfg.derive_direct_config = lambda: direct_psqlpy_cfg  # type: ignore[attr-defined]

    psqlpy_hub = PsqlpyListenerHub(pooled_psqlpy_cfg)  # type: ignore[arg-type]
    await psqlpy_hub.subscribe("alerts")
    assert pooled_psqlpy_cfg.pool.listener_calls == 0
    assert direct_psqlpy_cfg.pool.listener_calls == 1
    await psqlpy_hub.shutdown()


@pytest.mark.parametrize("channel", ["orders", "OrderEvents"])
@pytest.mark.parametrize(
    ("operation", "expected_statement"),
    [
        ("subscribe", 'LISTEN "{channel}"'),
        ("reconnect", 'LISTEN "{channel}"'),
        ("unsubscribe", 'UNLISTEN "{channel}"'),
        ("shutdown", 'UNLISTEN "{channel}"'),
    ],
)
async def test_asyncpg_listener_hub_quotes_channel_identifiers(
    channel: str, operation: str, expected_statement: str
) -> None:
    """AsyncpgListenerHub quotes channel identifiers across subscribe, reconnect, unsubscribe, and shutdown."""
    first = _AsyncpgConnection()
    replacement = _AsyncpgConnection()
    config = _AsyncpgConfig(first, replacement)
    hub = AsyncpgListenerHub(config)  # type: ignore[arg-type]

    await hub.subscribe(channel)
    if operation == "subscribe":
        assert first.executed == [expected_statement.format(channel=channel)]
        await hub.shutdown()
        return
    if operation == "reconnect":
        first.closed = True
        assert await hub.dequeue(channel, 0.01) is None
        assert replacement.executed == [expected_statement.format(channel=channel)]
        await hub.shutdown()
        return
    if operation == "unsubscribe":
        first.executed.clear()
        await hub.unsubscribe(channel)
        assert first.executed == [expected_statement.format(channel=channel)]
        await hub.shutdown()
        return
    first.executed.clear()
    await hub.shutdown()
    assert first.executed == [expected_statement.format(channel=channel)]


@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
async def test_oracle_aq_hubs_set_deqoptions_correlation_to_normalized_channel(is_async: bool) -> None:
    """OracleSyncAQHub and OracleAsyncAQHub set queue.deqoptions.correlation to the normalized channel."""
    queue_handle = _Queue()
    if is_async:

        async def _async_deqone() -> Any:
            return SimpleNamespace(payload={"channel": "OrderEvents", "payload": {"id": 1}})

        queue_handle.deqone = _async_deqone  # type: ignore[attr-defined]

        @asynccontextmanager
        async def _provide_async_session():
            async def _commit() -> None:
                return None

            async def _rollback() -> None:
                return None

            conn = SimpleNamespace(queue=lambda _name, payload_type="JSON": queue_handle)
            yield SimpleNamespace(connection=conn, commit=_commit, rollback=_rollback)

        async_cfg = SimpleNamespace(
            provide_session=_provide_async_session, get_observability_runtime=lambda: _StubRuntime()
        )
        async_hub = oracle_hub.OracleAsyncAQHub(
            async_cfg,  # type: ignore[arg-type]
            queue_name_template="SHARED_AQ_QUEUE",
            visibility=None,
            default_visibility=None,
            wait_ceiling=5,
        )
        payload = await async_hub.dequeue("OrderEvents", 0.5)
        await async_hub.shutdown()
    else:
        queue_handle.deqone = lambda: SimpleNamespace(payload={"channel": "OrderEvents", "payload": {"id": 1}})  # type: ignore[attr-defined]

        @contextmanager
        def _provide_sync_session():
            conn = SimpleNamespace(queue=lambda _name, payload_type="JSON": queue_handle)
            yield SimpleNamespace(connection=conn, commit=lambda: None, rollback=lambda: None)

        sync_cfg = SimpleNamespace(
            provide_session=_provide_sync_session, get_observability_runtime=lambda: _StubRuntime()
        )
        sync_hub = oracle_hub.OracleSyncAQHub(
            sync_cfg,  # type: ignore[arg-type]
            queue_name_template="SHARED_AQ_QUEUE",
            visibility=None,
            default_visibility=None,
            wait_ceiling=5,
        )
        payload = sync_hub.dequeue("OrderEvents", 0.5)
        sync_hub.shutdown()

    assert payload == {"channel": "OrderEvents", "payload": {"id": 1}}
    assert queue_handle.deqoptions.correlation == "OrderEvents"


@pytest.mark.parametrize("hub_kind", ["asyncpg", "psycopg", "psqlpy"])
async def test_async_hub_subscribe_registers_caller_queue_immediately(hub_kind: str) -> None:
    """subscribe() pre-registers the calling task's consumer queue before dequeue() runs."""
    if hub_kind == "asyncpg":
        hub: Any = AsyncpgListenerHub(_AsyncpgConfig(_AsyncpgConnection()))  # type: ignore[arg-type]
    elif hub_kind == "psycopg":
        hub = PsycopgAsyncListenerHub(_PsycopgAsyncConfig(_PsycopgAsyncConnection()))  # type: ignore[arg-type]
    else:
        hub = PsqlpyListenerHub(_PsqlpyConfig())  # type: ignore[arg-type]

    await hub.subscribe("alerts")
    hub._dispatch("alerts", "immediate-payload")

    assert await hub.dequeue("alerts", 0.01) == "immediate-payload"
    await hub.shutdown()


class _SpyAsyncHub:
    def __init__(self) -> None:
        self.subscribed: list[str] = []

    async def subscribe(self, channel: str) -> None:
        self.subscribed.append(channel)


@pytest.mark.parametrize(
    "backend_kind",
    [
        "asyncpg_native",
        "asyncpg_hybrid",
        "psycopg_native",
        "psycopg_hybrid",
        "psqlpy_native",
        "psqlpy_hybrid",
        "oracle_aq",
    ],
)
async def test_async_event_backends_delegate_subscribe_to_hub(backend_kind: str) -> None:
    """Native, hybrid, and AQ async event backends forward subscribe() to their underlying hub."""
    backend: Any
    if backend_kind == "asyncpg_native":
        backend = AsyncpgEventsBackend(_HybridConfig())  # type: ignore[arg-type]
    elif backend_kind == "asyncpg_hybrid":
        backend = AsyncpgHybridEventsBackend(_HybridConfig(), _QueueFallback())  # type: ignore[arg-type]
    elif backend_kind == "psycopg_native":
        backend = PsycopgAsyncEventsBackend(_PsycopgNativeConfig())  # type: ignore[arg-type]
    elif backend_kind == "psycopg_hybrid":
        backend = PsycopgAsyncHybridEventsBackend(_PsycopgHybridConfig(), _QueueFallback())  # type: ignore[arg-type]
    elif backend_kind == "psqlpy_native":
        backend = PsqlpyEventsBackend(_PsqlpyNativeConfig())  # type: ignore[arg-type]
    elif backend_kind == "psqlpy_hybrid":
        backend = PsqlpyHybridEventsBackend(_PsqlpyHybridConfig(), _QueueFallback())  # type: ignore[arg-type]
    else:
        oracle_cfg_cls = type(
            "_OracleNativeConfig", (_HybridConfig,), {"__module__": "sqlspec.adapters.oracledb.config"}
        )
        oracle_cfg = oracle_cfg_cls()
        backend = OracleAsyncAQEventBackend(oracle_cfg)  # type: ignore[arg-type]

    spy = _SpyAsyncHub()
    backend._hub = spy
    await backend.subscribe("alerts")

    assert spy.subscribed == ["alerts"]


class _CancellableAsyncpgConnection(_AsyncpgConnection):
    def __init__(self) -> None:
        super().__init__()
        self.listen_started = asyncio.Event()
        self.block_first_listen = True
        self.removed_channels: list[str] = []
        self.events: list[str] = []

    async def add_listener(self, channel: str, callback: Any) -> None:
        self.events.append(f"add_listener:{channel}")
        await super().add_listener(channel, callback)

    async def remove_listener(self, channel: str, callback: Any) -> None:
        self.removed_channels.append(channel)
        await super().remove_listener(channel, callback)

    async def execute(self, statement: str) -> None:
        self.events.append(f"execute:{statement}")
        if statement.startswith("LISTEN ") and self.block_first_listen:
            self.block_first_listen = False
            self.listen_started.set()
            await asyncio.Future()
        await super().execute(statement)


class _CancellablePsycopgAsyncConnection(_PsycopgAsyncConnection):
    def __init__(self) -> None:
        super().__init__()
        self.listen_started = asyncio.Event()
        self.block_first_listen = True

    async def execute(self, statement: Any) -> None:
        if self.block_first_listen:
            self.block_first_listen = False
            self.listen_started.set()
            await asyncio.Future()
        await super().execute(statement)


@pytest.mark.parametrize("hub_kind", ["asyncpg", "psycopg"])
async def test_async_hub_subscribe_cancellation_rolls_back_registration(hub_kind: str) -> None:
    """Cancelling an in-flight subscribe() cleans up hub state so a retry issues LISTEN."""
    if hub_kind == "asyncpg":
        conn: Any = _CancellableAsyncpgConnection()
        hub: Any = AsyncpgListenerHub(_AsyncpgConfig(conn))  # type: ignore[arg-type]
    else:
        conn = _CancellablePsycopgAsyncConnection()
        hub = PsycopgAsyncListenerHub(_PsycopgAsyncConfig(conn))  # type: ignore[arg-type]

    task = asyncio.create_task(hub.subscribe("alerts"))
    await conn.listen_started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert "alerts" not in hub._queues
    if hub_kind == "asyncpg":
        assert "alerts" not in hub._callbacks
        assert conn.removed_channels == ["alerts"]

    await hub.subscribe("alerts")
    assert "alerts" in hub._queues
    assert any("LISTEN" in stmt for stmt in conn.executed)
    await hub.shutdown()


async def test_asyncpg_hub_reconnect_registers_listener_before_listen() -> None:
    """Reconnect re-subscription calls add_listener before LISTEN to avoid dropping notifications."""
    first_conn = _CancellableAsyncpgConnection()
    first_conn.block_first_listen = False
    second_conn = _CancellableAsyncpgConnection()
    second_conn.block_first_listen = False
    hub = AsyncpgListenerHub(_AsyncpgConfig(first_conn, second_conn))  # type: ignore[arg-type]

    await hub.subscribe("alerts")
    first_conn.closed = True
    async with hub._lock:
        await hub._ensure_connection_locked()

    assert second_conn.events == ["add_listener:alerts", 'execute:LISTEN "alerts"']
    await hub.shutdown()


async def test_oracle_async_aq_hub_pool_destroying_hook_returns_shutdown_coroutine() -> None:
    """OracleAsyncAQHub._pool_destroying_hook returns self.shutdown() coroutine and cleans up session."""
    exits = 0

    @asynccontextmanager
    async def _provide_async_session():
        nonlocal exits
        try:
            conn = SimpleNamespace(queue=lambda _name, payload_type="JSON": _Queue())
            yield SimpleNamespace(connection=conn)
        finally:
            exits += 1

    cfg = SimpleNamespace(provide_session=_provide_async_session, get_observability_runtime=lambda: _StubRuntime())
    hub = oracle_hub.OracleAsyncAQHub(
        cfg,  # type: ignore[arg-type]
        queue_name_template="SHARED_AQ_QUEUE",
        visibility=None,
        default_visibility=None,
        wait_ceiling=5,
    )
    await hub.subscribe("alerts")
    hook_coro = hub._pool_destroying_hook({})
    assert asyncio.iscoroutine(hook_coro)
    await hook_coro

    assert exits == 1
    assert hub._queues == {}
    assert hub._session_cm is None
    assert hub._shutting_down is False


async def test_oracle_async_aq_hub_shutdown_sets_flag_before_lock_and_handles_concurrent_shutdowns() -> None:
    """shutdown() sets _shutting_down immediately before acquiring _lock and preserves cleanup across concurrent callers."""
    deq_entered = asyncio.Event()
    release_deq = asyncio.Event()
    exit_entered = asyncio.Event()
    release_exit = asyncio.Event()
    deq_calls = 0
    exit_calls = 0
    queue_handle = _Queue()

    async def _blocking_deqone() -> Any:
        nonlocal deq_calls
        deq_calls += 1
        deq_entered.set()
        await release_deq.wait()
        return None

    queue_handle.deqone = _blocking_deqone  # type: ignore[attr-defined]

    @asynccontextmanager
    async def _provide_async_session():
        nonlocal exit_calls

        async def _rollback() -> None:
            return None

        try:
            conn = SimpleNamespace(queue=lambda _name, payload_type="JSON": queue_handle)
            yield SimpleNamespace(connection=conn, rollback=_rollback)
        finally:
            exit_calls += 1
            exit_entered.set()
            await release_exit.wait()

    cfg = SimpleNamespace(provide_session=_provide_async_session, get_observability_runtime=lambda: _StubRuntime())
    hub = oracle_hub.OracleAsyncAQHub(
        cfg,  # type: ignore[arg-type]
        queue_name_template="SHARED_AQ_QUEUE",
        visibility=None,
        default_visibility=None,
        wait_ceiling=5,
    )
    await hub.subscribe("alerts")

    deq_task_1 = asyncio.create_task(hub.dequeue("alerts", 0.5))
    await deq_entered.wait()

    shutdown_1 = asyncio.create_task(hub.shutdown())
    await asyncio.sleep(0)
    assert hub._shutting_down is True

    deq_task_2 = asyncio.create_task(hub.dequeue("alerts", 0.5))
    shutdown_2 = asyncio.create_task(hub.shutdown())
    await asyncio.sleep(0)

    release_deq.set()
    assert await deq_task_1 is None
    assert await deq_task_2 is None
    assert deq_calls == 1

    await exit_entered.wait()
    assert hub._shutting_down is True
    await shutdown_2
    assert hub._shutting_down is True

    release_exit.set()
    await shutdown_1
    assert exit_calls == 1
    assert hub._shutting_down is False
    assert hub._shutdown_active is False


def test_oracle_sync_aq_hub_shutdown_sets_flag_before_lock_and_blocks_queued_dequeue() -> None:
    """OracleSyncAQHub.shutdown() sets _shutting_down before waiting on _lock so queued dequeue() exits immediately."""
    deq_entered = threading.Event()
    release_deq = threading.Event()
    deq_calls = 0
    exit_calls = 0
    queue_handle = _Queue()

    def _blocking_deqone() -> Any:
        nonlocal deq_calls
        deq_calls += 1
        deq_entered.set()
        release_deq.wait(timeout=2.0)
        return None

    queue_handle.deqone = _blocking_deqone  # type: ignore[attr-defined]

    @contextmanager
    def _provide_sync_session():
        nonlocal exit_calls
        try:
            conn = SimpleNamespace(queue=lambda _name, payload_type="JSON": queue_handle)
            yield SimpleNamespace(connection=conn, rollback=lambda: None)
        finally:
            exit_calls += 1

    cfg = SimpleNamespace(provide_session=_provide_sync_session, get_observability_runtime=lambda: _StubRuntime())
    hub = oracle_hub.OracleSyncAQHub(
        cfg,  # type: ignore[arg-type]
        queue_name_template="SHARED_AQ_QUEUE",
        visibility=None,
        default_visibility=None,
        wait_ceiling=5,
    )
    hub.subscribe("alerts")

    results: list[Any] = []
    deq_thread_1 = threading.Thread(target=lambda: results.append(hub.dequeue("alerts", 0.5)))
    deq_thread_1.start()
    assert deq_entered.wait(timeout=2.0)

    shutdown_thread = threading.Thread(target=hub.shutdown)
    shutdown_thread.start()
    deadline = time.monotonic() + 2.0
    while not hub._shutting_down and time.monotonic() < deadline:
        threading.Event().wait(0.001)
    assert hub._shutting_down is True
    assert shutdown_thread.is_alive() is True

    deq_thread_2 = threading.Thread(target=lambda: results.append(hub.dequeue("alerts", 0.5)))
    deq_thread_2.start()
    deq_thread_2.join(timeout=2.0)
    assert not deq_thread_2.is_alive()
    release_deq.set()

    deq_thread_1.join(timeout=2.0)
    shutdown_thread.join(timeout=2.0)

    assert not deq_thread_1.is_alive()
    assert not shutdown_thread.is_alive()
    assert results == [None, None]
    assert deq_calls == 1
    assert exit_calls == 1
    assert hub._shutting_down is False
    assert hub._shutdown_active is False


async def test_psqlpy_listener_hub_releases_lock_during_ready_probe_and_warns_on_timeout(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """subscribe() releases _lock while awaiting ready probe and logs a warning when the probe times out."""
    listener = _PsqlpyListener(drop_ready_payloads=True)
    probe_started = asyncio.Event()
    release_probe = asyncio.Event()

    class _SlowProbeSession:
        def __init__(self) -> None:
            self.driver = _PsqlpyDriver(listener)

        async def __aenter__(self) -> _PsqlpyDriver:
            probe_started.set()
            await release_probe.wait()
            return self.driver

        async def __aexit__(self, *_exc_info: object) -> None:
            return None

    class _SlowProbeConfig(_PsqlpyConfig):
        def provide_session(self) -> Any:
            return _SlowProbeSession()

    hub = PsqlpyListenerHub(_SlowProbeConfig(listener))  # type: ignore[arg-type]
    subscribe_task = asyncio.create_task(hub.subscribe("alerts"))
    await probe_started.wait()
    assert hub._lock.locked() is False
    await hub.unsubscribe("alerts")
    subscribe_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await subscribe_task

    release_probe.set()
    caplog.clear()
    with caplog.at_level("WARNING", logger="sqlspec.adapters.psqlpy.events.hub"):
        assert await hub.dequeue("metrics", 0.01) is None
    assert any("ready probe timed out" in record.message for record in caplog.records)
    await hub.shutdown()


@pytest.mark.parametrize("hub_kind", ["asyncpg", "psycopg"])
async def test_postgres_async_hub_subscribe_raises_runtime_error_if_connection_missing(
    monkeypatch: pytest.MonkeyPatch, hub_kind: str
) -> None:
    """subscribe() raises RuntimeError instead of asserting when _connection is unexpectedly None."""
    if hub_kind == "asyncpg":
        hub: Any = AsyncpgListenerHub(_AsyncpgConfig(_AsyncpgConnection()))  # type: ignore[arg-type]
    else:
        hub = PsycopgAsyncListenerHub(_PsycopgAsyncConfig(_PsycopgAsyncConnection()))  # type: ignore[arg-type]

    async def _noop(_self: Any) -> None:
        return None

    monkeypatch.setattr(type(hub), "_ensure_connection_locked", _noop)
    with pytest.raises(RuntimeError, match="connection is unavailable"):
        await hub.subscribe("alerts")


async def test_psqlpy_listener_hub_concurrent_subscribe_waits_and_survives_first_cancel() -> None:
    """A peer subscribe() waits on the shared pending event and survives cancellation of the probing task."""
    listener = _PsqlpyListener(drop_ready_payloads=True)
    probe_started = asyncio.Event()
    release_probe = asyncio.Event()

    class _GatedProbeSession:
        def __init__(self) -> None:
            self.driver = _PsqlpyDriver(listener)

        async def __aenter__(self) -> _PsqlpyDriver:
            probe_started.set()
            await release_probe.wait()
            return self.driver

        async def __aexit__(self, *_exc_info: object) -> None:
            return None

    class _GatedProbeConfig(_PsqlpyConfig):
        def provide_session(self) -> Any:
            return _GatedProbeSession()

    hub = PsqlpyListenerHub(_GatedProbeConfig(listener))  # type: ignore[arg-type]
    first_sub = asyncio.create_task(hub.subscribe("alerts"))
    await probe_started.wait()

    second_sub = asyncio.create_task(hub.subscribe("alerts"))
    await _wait_for_async_consumers(hub, "alerts", 2)
    await asyncio.sleep(0)
    assert second_sub.done() is False

    first_sub.cancel()
    with pytest.raises(asyncio.CancelledError):
        await first_sub

    await asyncio.wait_for(second_sub, timeout=1.0)
    assert "alerts" in hub._queues
    assert "alerts" in hub._callbacks
    assert "alerts" in listener.callbacks
    assert len(hub._queues["alerts"]) == 1
    assert second_sub in hub._queues["alerts"]

    await listener.emit("alerts", "after-cancel")
    assert hub._queues["alerts"][second_sub].get_nowait() == "after-cancel"

    release_probe.set()
    await hub.shutdown()


async def test_psqlpy_listener_hub_shutdown_wakes_in_flight_probe_without_resolving_config(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """shutdown() wakes waiting ready probes immediately and prevents unlocked _resolve_listener_config() calls."""
    listener = _PsqlpyListener(drop_ready_payloads=True)
    probe_sent = asyncio.Event()
    resolve_calls = 0
    original_resolve = PsqlpyListenerHub._resolve_listener_config

    def _counting_resolve(self: PsqlpyListenerHub) -> Any:
        nonlocal resolve_calls
        resolve_calls += 1
        return original_resolve(self)

    monkeypatch.setattr(PsqlpyListenerHub, "_resolve_listener_config", _counting_resolve)

    class _SignalingDriver(_PsqlpyDriver):
        async def execute_script(self, statement: Any) -> None:
            await super().execute_script(statement)
            probe_sent.set()

    class _SignalingSession:
        def __init__(self) -> None:
            self.driver = _SignalingDriver(listener)

        async def __aenter__(self) -> _SignalingDriver:
            return self.driver

        async def __aexit__(self, *_exc_info: object) -> None:
            return None

    class _SignalingConfig(_PsqlpyConfig):
        def provide_session(self) -> Any:
            return _SignalingSession()

    hub = PsqlpyListenerHub(_SignalingConfig(listener))  # type: ignore[arg-type]

    caplog.clear()
    with caplog.at_level("WARNING", logger="sqlspec.adapters.psqlpy.events.hub"):
        sub_task = asyncio.create_task(hub.subscribe("alerts"))
        await probe_sent.wait()
        deq_task = asyncio.create_task(hub.dequeue("alerts", 5.0))
        await _wait_for_async_consumers(hub, "alerts", 2)
        calls_before_shutdown = resolve_calls

        started = time.monotonic()
        await hub.shutdown()
        await asyncio.wait_for(sub_task, timeout=1.0)
        assert await asyncio.wait_for(deq_task, timeout=1.0) is None
        assert time.monotonic() - started < 1.0

    assert not any("ready probe timed out" in record.message for record in caplog.records)
    assert hub._listener_config is None
    assert resolve_calls == calls_before_shutdown

    blocked_listener = _PsqlpyListener(drop_ready_payloads=True)
    probe_entered = asyncio.Event()
    release_probe = asyncio.Event()

    class _BlockedSession:
        def __init__(self) -> None:
            self.driver = _PsqlpyDriver(blocked_listener)

        async def __aenter__(self) -> _PsqlpyDriver:
            probe_entered.set()
            await release_probe.wait()
            return self.driver

        async def __aexit__(self, *_exc_info: object) -> None:
            return None

    class _BlockedConfig(_PsqlpyConfig):
        def provide_session(self) -> Any:
            return _BlockedSession()

    blocked_hub = PsqlpyListenerHub(_BlockedConfig(blocked_listener))  # type: ignore[arg-type]
    blocked_sub = asyncio.create_task(blocked_hub.subscribe("alerts"))
    await probe_entered.wait()
    blocked_calls_before_shutdown = resolve_calls
    await blocked_hub.shutdown()
    assert blocked_hub._listener_config is None

    release_probe.set()
    await asyncio.wait_for(blocked_sub, timeout=1.0)
    assert blocked_hub._listener_config is None
    assert resolve_calls == blocked_calls_before_shutdown
    assert blocked_listener.emitted == []


def test_oracle_sync_aq_hub_shutdown_resets_flag_after_interrupted_or_queued_waiter() -> None:
    """OracleSyncAQHub resets _shutting_down when a waiter is interrupted or after an active shutdown finishes."""

    class _InterruptibleLock:
        def __init__(self) -> None:
            self.inner = threading.Lock()
            self.fail_next = False

        def __enter__(self) -> None:
            if self.fail_next:
                self.fail_next = False
                msg = "lock wait interrupted"
                raise KeyboardInterrupt(msg)
            self.inner.acquire()

        def __exit__(self, *_exc_info: object) -> None:
            self.inner.release()

    @contextmanager
    def _simple_session():
        conn = SimpleNamespace(queue=lambda _name, payload_type="JSON": _Queue())
        yield SimpleNamespace(connection=conn, rollback=lambda: None)

    simple_cfg = SimpleNamespace(provide_session=_simple_session, get_observability_runtime=lambda: _StubRuntime())
    interrupted_hub = oracle_hub.OracleSyncAQHub(
        simple_cfg,  # type: ignore[arg-type]
        queue_name_template="SHARED_AQ_QUEUE",
        visibility=None,
        default_visibility=None,
        wait_ceiling=5,
    )
    interrupted_hub.subscribe("alerts")
    lock_wrapper = _InterruptibleLock()
    lock_wrapper.fail_next = True
    interrupted_hub._lock = lock_wrapper  # type: ignore[assignment]

    with pytest.raises(KeyboardInterrupt, match="lock wait interrupted"):
        interrupted_hub.shutdown()

    assert interrupted_hub._shutting_down is False
    assert interrupted_hub._shutdown_active is False
    assert interrupted_hub._shutdown_waiters == 0

    deq_entered = threading.Event()
    release_deq = threading.Event()
    exit_entered = threading.Event()
    release_exit = threading.Event()
    queue_handle = _Queue()

    def _blocking_deqone() -> Any:
        deq_entered.set()
        release_deq.wait(timeout=2.0)
        return None

    queue_handle.deqone = _blocking_deqone  # type: ignore[attr-defined]

    @contextmanager
    def _blocking_session():
        try:
            conn = SimpleNamespace(queue=lambda _name, payload_type="JSON": queue_handle)
            yield SimpleNamespace(connection=conn, rollback=lambda: None)
        finally:
            exit_entered.set()
            release_exit.wait(timeout=2.0)

    concurrent_cfg = SimpleNamespace(
        provide_session=_blocking_session, get_observability_runtime=lambda: _StubRuntime()
    )
    hub = oracle_hub.OracleSyncAQHub(
        concurrent_cfg,  # type: ignore[arg-type]
        queue_name_template="SHARED_AQ_QUEUE",
        visibility=None,
        default_visibility=None,
        wait_ceiling=5,
    )
    hub.subscribe("alerts")

    deq_thread = threading.Thread(target=lambda: hub.dequeue("alerts", 0.5))
    deq_thread.start()
    assert deq_entered.wait(timeout=2.0)

    shutdown_1 = threading.Thread(target=hub.shutdown)
    shutdown_2 = threading.Thread(target=hub.shutdown)
    shutdown_1.start()
    deadline = time.monotonic() + 2.0
    while hub._shutdown_waiters < 1 and time.monotonic() < deadline:
        threading.Event().wait(0.001)
    shutdown_2.start()
    deadline = time.monotonic() + 2.0
    while hub._shutdown_waiters < 2 and time.monotonic() < deadline:
        threading.Event().wait(0.001)
    assert hub._shutdown_waiters == 2
    assert hub._shutting_down is True

    release_deq.set()
    assert exit_entered.wait(timeout=2.0)
    shutdown_2.join(timeout=2.0)
    assert not shutdown_2.is_alive()
    assert hub._shutdown_active is True
    assert hub._shutting_down is True
    assert hub._shutdown_waiters == 1

    release_exit.set()
    shutdown_1.join(timeout=2.0)
    deq_thread.join(timeout=2.0)
    assert not shutdown_1.is_alive()
    assert not deq_thread.is_alive()
    assert hub._shutting_down is False
    assert hub._shutdown_active is False
    assert hub._shutdown_waiters == 0


class _ReleasedProxyAsyncpgConnection(_AsyncpgConnection):
    """Test double that raises asyncpg.InterfaceError from is_closed() after release."""

    def __init__(self) -> None:
        super().__init__()
        self.released = False

    def is_closed(self) -> bool:
        if self.released:
            msg = "cannot call Connection.is_closed(): connection has been released back to the pool"
            raise AsyncpgInterfaceError(msg)
        return self.closed


class _FailingExitAsyncConnectionContext(_AsyncConnectionContext):
    """Context manager whose __aexit__ raises InterfaceError when releasing an already-released proxy."""

    async def __aexit__(self, *_exc_info: object) -> None:
        await super().__aexit__(*_exc_info)
        msg = "connection already released back to the pool"
        raise AsyncpgInterfaceError(msg)


async def test_asyncpg_hub_reconnects_when_is_closed_raises_interface_error_on_released_proxy() -> None:
    """dequeue() and subscribe() recover when PoolConnectionProxy.is_closed() raises asyncpg.InterfaceError."""
    first = _ReleasedProxyAsyncpgConnection()
    replacement = _ReleasedProxyAsyncpgConnection()
    config = _AsyncpgConfig(first, replacement)
    first_cm = _FailingExitAsyncConnectionContext(first, config)
    second_cm = _AsyncConnectionContext(replacement, config)
    contexts = [first_cm, second_cm]

    def _provide_connection() -> Any:
        return contexts.pop(0)

    config.provide_connection = _provide_connection  # type: ignore[method-assign]
    hub = AsyncpgListenerHub(config)  # type: ignore[arg-type]

    await hub.subscribe("alerts")
    first.released = True

    assert await hub.dequeue("alerts", 0.01) is None
    assert hub._connection is replacement
    assert config.connection_enters == 2
    assert config.connection_exits == 1
    assert "alerts" in replacement.callbacks
    assert 'LISTEN "alerts"' in replacement.executed

    replacement.callbacks["alerts"](replacement, 1, "alerts", "after-reconnect")
    assert await hub.dequeue("alerts", 0.05) == "after-reconnect"
    await hub.shutdown()


async def test_asyncpg_hub_guards_detached_native_pool_connection_proxy_and_skips_reconnect_on_shutdown() -> None:
    """Detached native asyncpg PoolConnectionProxy is treated as closed and not reconnected during shutdown."""
    detached_proxy: Any = object.__new__(AsyncpgNativePoolConnectionProxy)
    detached_proxy._con = None
    detached_proxy._holder = None
    replacement = _ReleasedProxyAsyncpgConnection()
    config = _AsyncpgConfig(replacement)
    hub = AsyncpgListenerHub(config)  # type: ignore[arg-type]

    stale_cm = _FailingExitAsyncConnectionContext(detached_proxy, config)
    hub._connection = detached_proxy
    hub._connection_cm = stale_cm
    hub._shutting_down = True

    async with hub._lock:
        await hub._ensure_connection_locked()

    assert hub._connection is None
    assert hub._connection_cm is None
    assert config.connection_exits == 1
    assert config.connection_enters == 0
    assert await hub.dequeue("alerts", 0.01) is None

    hub._shutting_down = False
    hub._connection = detached_proxy
    hub._connection_cm = _FailingExitAsyncConnectionContext(detached_proxy, config)
    await hub.subscribe("alerts")

    assert hub._connection is replacement
    assert config.connection_enters == 1
    assert "alerts" in replacement.callbacks
    await hub.shutdown()


async def test_psqlpy_listener_hub_drops_peer_ready_probe_payloads() -> None:
    """Peer ready-probe payloads carrying an unknown UUID never enter consumer queues."""
    listener = _PsqlpyListener()
    hub = PsqlpyListenerHub(_PsqlpyConfig(listener))  # type: ignore[arg-type]

    await hub.subscribe("alerts")
    hub._dispatch("alerts", "__sqlspec_psqlpy_ready__:other-worker-uuid")
    assert await hub.dequeue("alerts", 0.01) is None

    hub._dispatch("alerts", "real-event")
    assert await hub.dequeue("alerts", 0.01) == "real-event"
    await hub.shutdown()
