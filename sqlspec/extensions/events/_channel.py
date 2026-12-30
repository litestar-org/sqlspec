"""Event channel API with separate sync and async implementations."""

import asyncio
import importlib
import inspect
import logging
import threading
from collections.abc import AsyncIterator, Iterator, Sequence
from contextlib import suppress
from dataclasses import dataclass
from time import perf_counter, sleep
from typing import TYPE_CHECKING, Any, Final, cast, final

from mypy_extensions import mypyc_attr

from sqlspec.exceptions import EventChannelError, ImproperConfigurationError, MissingDependencyError
from sqlspec.extensions.events._buffer import validate_queue_capacity
from sqlspec.extensions.events._hints import get_runtime_hints, resolve_adapter_name
from sqlspec.extensions.events._models import EventMessage
from sqlspec.extensions.events._names import normalize_event_channel_name
from sqlspec.extensions.events._protocols import AsyncEventBackendProtocol, SyncEventBackendProtocol
from sqlspec.extensions.events._queue import SyncTableEventQueue, build_queue_backend
from sqlspec.extensions.events._store import BaseEventQueueStore
from sqlspec.utils.deprecation import warn_deprecation
from sqlspec.utils.logging import get_logger, log_with_context
from sqlspec.utils.type_guards import has_span_attribute
from sqlspec.utils.uuids import uuid4

if TYPE_CHECKING:
    from sqlspec.config import AsyncDatabaseConfig, SyncDatabaseConfig
    from sqlspec.extensions.events._hints import EventRuntimeHints
    from sqlspec.extensions.events._protocols import AsyncEventHandler, SyncEventHandler
    from sqlspec.observability._runtime import ObservabilityRuntime

from sqlspec.utils._lock import Lock as _Lock

__all__ = (
    "AsyncEventChannel",
    "AsyncEventListener",
    "EventMessage",
    "SyncEventChannel",
    "SyncEventListener",
    "load_native_backend",
    "resolve_backend_name",
    "resolve_event_poll_interval",
    "resolve_poll_interval",
)

logger: Final = get_logger("sqlspec.events.channel")
_LISTENER_SHUTDOWN_TIMEOUT: float = 0.5
_POSTGRES_ADAPTERS: Final = frozenset({"asyncpg", "psycopg", "psqlpy"})
_EVENT_BACKENDS: Final = frozenset({"notify", "notify_queue", "poll_queue", "aq", "txeventq"})
_RETIRED_EVENT_BACKENDS: Final = {
    "listen_notify": "notify",
    "listen_notify_durable": "notify_queue",
    "table_queue": "poll_queue",
}


@dataclass(slots=True)
class AsyncEventListener:
    """Represents a running async listener task."""

    id: str
    channel: str
    task: "asyncio.Task[Any]"
    stop_event: "asyncio.Event"
    poll_interval: float

    async def stop(self) -> None:
        """Signal the listener to stop and await task completion."""
        self.stop_event.set()
        if not self.task.done():
            self.task.cancel()
        with suppress(asyncio.CancelledError):
            await self.task


@dataclass(slots=True)
class SyncEventListener:
    """Represents a running sync listener thread."""

    id: str
    channel: str
    thread: threading.Thread
    stop_event: threading.Event
    poll_interval: float

    def stop(self) -> None:
        """Signal the listener to stop and join the thread."""
        self.stop_event.set()
        self.thread.join(timeout=_LISTENER_SHUTDOWN_TIMEOUT)


def resolve_poll_interval(poll_interval: "float | None", default: float) -> float:
    """Resolve poll interval with validation.

    Deprecated in SQLSpec 0.80.0 and scheduled for removal in 0.81.0. Use
    :func:`resolve_event_poll_interval` instead.
    """
    warn_deprecation(
        "0.80.0", "resolve_poll_interval", "function", removal_in="0.81.0", alternative="resolve_event_poll_interval"
    )
    if poll_interval is None:
        return default
    if poll_interval <= 0:
        msg = "poll_interval must be greater than zero"
        raise ImproperConfigurationError(msg)
    return poll_interval


def resolve_event_poll_interval(
    event_poll_interval: "float | None", poll_interval: "float | None", default: float
) -> float:
    """Resolve the event reconciliation interval with compatibility precedence."""
    resolved = event_poll_interval if event_poll_interval is not None else poll_interval
    if resolved is None:
        resolved = default
    if resolved <= 0:
        msg = "event_poll_interval must be greater than zero"
        raise ImproperConfigurationError(msg)
    return resolved


def resolve_backend_name(config: Any, extension_settings: "dict[str, Any]", adapter_name: "str | None" = None) -> str:
    """Resolve and validate the event channel backend name.

    Checks ``extension_settings["backend"]`` first, then falls back to
    ``config.driver_features["events_backend"]`` when ``driver_features`` is a
    ``dict``. When neither is configured, returns ``"notify"`` for
    PostgreSQL-family adapters and ``"poll_queue"`` otherwise.

    Args:
        config: Database configuration instance.
        extension_settings: Events extension settings for the configuration.
        adapter_name: Optional pre-resolved canonical adapter name. When
            ``None``, resolves the adapter name from ``config`` via
            ``resolve_adapter_name``.

    Returns:
        Validated event backend name.

    Raises:
        ImproperConfigurationError: If the configured backend name is retired,
            unknown, or not a string.
    """
    backend_name = extension_settings.get("backend")
    if backend_name is None:
        driver_features = getattr(config, "driver_features", {})
        if isinstance(driver_features, dict):
            backend_name = driver_features.get("events_backend")
    if backend_name is None:
        resolved_adapter = adapter_name if adapter_name is not None else resolve_adapter_name(config)
        return "notify" if resolved_adapter in _POSTGRES_ADAPTERS else "poll_queue"
    if isinstance(backend_name, str) and backend_name in _RETIRED_EVENT_BACKENDS:
        replacement = _RETIRED_EVENT_BACKENDS[backend_name]
        msg = f"Event backend {backend_name!r} was removed; use {replacement!r}"
        raise ImproperConfigurationError(msg)
    if not isinstance(backend_name, str) or backend_name not in _EVENT_BACKENDS:
        valid = ", ".join(sorted(_EVENT_BACKENDS))
        msg = f"Unknown event backend {backend_name!r}; expected one of: {valid}"
        raise ImproperConfigurationError(msg)
    return backend_name


def load_native_backend(
    config: Any, backend_name: str | None, extension_settings: "dict[str, Any]", adapter_name: "str | None" = None
) -> Any | None:
    """Load adapter-specific native backend if available."""
    if backend_name in {None, "poll_queue"}:
        return None
    adapter_name = adapter_name or resolve_adapter_name(config)
    if adapter_name is None:
        return None
    backend_module_name = f"sqlspec.adapters.{adapter_name}.events.backend"
    try:
        backend_module = importlib.import_module(backend_module_name)
    except ModuleNotFoundError:
        log_with_context(
            logger,
            logging.DEBUG,
            "event.listen",
            adapter_name=adapter_name,
            backend_module=backend_module_name,
            status="backend_missing",
        )
        return None
    except ImportError as error:
        log_with_context(
            logger,
            logging.WARNING,
            "event.listen",
            adapter_name=adapter_name,
            backend_module=backend_module_name,
            error_type=type(error).__name__,
            status="backend_import_failed",
        )
        return None

    try:
        factory = backend_module.create_event_backend
    except AttributeError:
        log_with_context(
            logger,
            logging.DEBUG,
            "event.listen",
            adapter_name=adapter_name,
            backend_module=backend_module_name,
            status="backend_factory_missing",
        )
        return None
    try:
        backend = factory(config, backend_name, extension_settings)
    except MissingDependencyError as error:
        log_with_context(
            logger,
            logging.WARNING,
            "event.listen",
            adapter_name=adapter_name,
            backend_name=backend_name,
            error_type=type(error).__name__,
            status="backend_dependency_missing",
        )
        return None
    except ImproperConfigurationError as error:
        log_with_context(
            logger,
            logging.WARNING,
            "event.listen",
            adapter_name=adapter_name,
            backend_name=backend_name,
            error_type=type(error).__name__,
            status="backend_config_rejected",
        )
        return None
    return backend


class SyncEventChannel:
    """Event channel for synchronous database configurations."""

    __slots__ = (
        "_adapter_name",
        "_backend",
        "_backend_name",
        "_config",
        "_event_poll_interval",
        "_listeners",
        "_listeners_lock",
        "_runtime",
    )

    _backend: "SyncEventBackendProtocol"

    def __init__(self, config: "SyncDatabaseConfig[Any, Any, Any]") -> None:
        if config.is_async:
            msg = "SyncEventChannel requires a sync configuration"
            raise ImproperConfigurationError(msg)
        extension_settings: dict[str, Any] = dict(config.extension_config.get("events", {}))
        validate_queue_capacity(extension_settings.get("listener_queue_capacity"), name="listener_queue_capacity")
        self._adapter_name = resolve_adapter_name(config)
        hints = get_runtime_hints(self._adapter_name, config)
        self._event_poll_interval = resolve_event_poll_interval(
            extension_settings.get("event_poll_interval"), extension_settings.get("poll_interval"), hints.poll_interval
        )
        backend, backend_label = _resolve_event_backend(
            config, extension_settings, self._adapter_name, hints, protocol_type=SyncEventBackendProtocol
        )
        self._backend = cast("SyncEventBackendProtocol", backend)
        self._config = config
        self._backend_name = backend_label
        self._runtime = config.get_observability_runtime()
        self._runtime.record_metric("events.poll.interval", self._event_poll_interval)
        self._runtime.increment_metric(f"events.backend.{self._backend_name}.resolved")
        log_with_context(
            logger,
            logging.DEBUG,
            "event.configure",
            adapter_name=self._adapter_name,
            backend_name=self._backend_name,
            event_poll_interval=self._event_poll_interval,
        )
        self._listeners: dict[str, SyncEventListener] = {}
        self._listeners_lock = _Lock()

    @property
    def backend_name(self) -> str:
        """Return the resolved event backend kind, such as ``"notify"`` or ``"poll_queue"``."""
        return self._backend_name

    def metrics_snapshot(self) -> "dict[str, float]":
        """Return the observability metrics recorded for this channel's configuration.

        Returns:
            A new dictionary of metric values keyed under the configuration's diagnostics prefix.
        """
        return self._runtime.metrics_snapshot()

    def publish(self, channel: str, payload: "dict[str, Any]", metadata: "dict[str, Any] | None" = None) -> str:
        """Publish an event to a channel."""
        channel = normalize_event_channel_name(channel)
        if not self._backend.supports_sync:
            msg = "Current events backend does not support sync publishing"
            raise ImproperConfigurationError(msg)
        with _event_span(
            self._runtime, "publish", self._backend_name, self._adapter_name, channel, mode="sync", result="published"
        ):
            event_id = self._backend.publish(channel, payload, metadata)
        log_with_context(
            logger,
            logging.DEBUG,
            "event.publish",
            adapter_name=self._adapter_name,
            backend_name=self._backend_name,
            channel=channel,
            event_id=event_id,
            event_type=_resolve_event_type(payload, metadata),
            mode="sync",
        )
        return event_id

    def publish_many(self, events: "Sequence[tuple[str, dict[str, Any], dict[str, Any] | None]]") -> list[str]:
        """Publish independent events in one grouped operation when supported.

        Backend-native implementations are atomic per grouped call. A backend
        without ``publish_many`` uses an ordered single-event fallback, which is
        not atomic across the full batch.
        """
        normalized = [
            (normalize_event_channel_name(channel), payload, metadata) for channel, payload, metadata in events
        ]
        if not normalized:
            return []
        if not self._backend.supports_sync:
            msg = "Current events backend does not support sync publishing"
            raise ImproperConfigurationError(msg)
        started_at = perf_counter()
        with _event_span(
            self._runtime, "publish_many", self._backend_name, self._adapter_name, mode="sync", result="published"
        ):
            publish_many = getattr(cast("Any", self._backend), "publish_many", None)
            if publish_many is None:
                self._runtime.increment_metric("events.publish.batch_fallback")
                event_ids = [
                    self._backend.publish(channel, payload, metadata) for channel, payload, metadata in normalized
                ]
            else:
                event_ids = cast("list[str]", publish_many(normalized))
        self._runtime.increment_metric("events.publish.batch")
        self._runtime.increment_metric("events.publish.batch_size", len(normalized))
        self._runtime.record_metric("events.publish.batch_latency_ms", (perf_counter() - started_at) * 1000)
        log_with_context(
            logger,
            logging.DEBUG,
            "event.publish_batch",
            adapter_name=self._adapter_name,
            backend_name=self._backend_name,
            batch_size=len(normalized),
            mode="sync",
        )
        return event_ids

    def iter_events(
        self, channel: str, *, event_poll_interval: float | None = None, poll_interval: float | None = None
    ) -> Iterator[EventMessage]:
        """Yield events as they become available."""
        channel = normalize_event_channel_name(channel)
        if not self._backend.supports_sync:
            msg = "Current events backend does not support sync consumption"
            raise ImproperConfigurationError(msg)
        interval = resolve_event_poll_interval(event_poll_interval, poll_interval, self._event_poll_interval)
        return _SyncEventIterator(
            backend=self._backend,
            runtime=self._runtime,
            backend_name=self._backend_name,
            adapter_name=self._adapter_name,
            channel=channel,
            poll_interval=interval,
        )

    def listen(
        self,
        channel: str,
        handler: "SyncEventHandler",
        *,
        event_poll_interval: float | None = None,
        poll_interval: float | None = None,
        auto_ack: bool = True,
    ) -> SyncEventListener:
        """Start a background thread that invokes handler for each event."""
        channel = normalize_event_channel_name(channel)
        if not self._backend.supports_sync:
            msg = "Current events backend does not support sync listeners"
            raise ImproperConfigurationError(msg)
        interval = resolve_event_poll_interval(event_poll_interval, poll_interval, self._event_poll_interval)
        listener_id = uuid4().hex
        stop_event = threading.Event()
        thread = threading.Thread(
            target=self._run_listener, args=(listener_id, channel, handler, stop_event, interval, auto_ack), daemon=True
        )
        listener = SyncEventListener(listener_id, channel, thread, stop_event, interval)
        with self._listeners_lock:
            self._listeners[listener_id] = listener
        self._runtime.increment_metric("events.listener.start")
        log_with_context(
            logger,
            logging.DEBUG,
            "event.listen",
            adapter_name=self._adapter_name,
            backend_name=self._backend_name,
            channel=channel,
            listener_id=listener_id,
            mode="sync",
            status="start",
        )
        thread.start()
        return listener

    def stop_listener(self, listener_id: str) -> None:
        """Stop a running listener."""
        with self._listeners_lock:
            listener = self._listeners.pop(listener_id, None)
        if listener is None:
            return
        listener.stop()
        self._runtime.increment_metric("events.listener.stop")
        log_with_context(
            logger,
            logging.DEBUG,
            "event.listen",
            adapter_name=self._adapter_name,
            backend_name=self._backend_name,
            channel=listener.channel,
            listener_id=listener_id,
            mode="sync",
            status="stop",
        )

    def ack(self, event_id: str) -> None:
        """Acknowledge an event."""
        if not self._backend.supports_sync:
            msg = "Current events backend does not support sync ack"
            raise ImproperConfigurationError(msg)
        with _event_span(self._runtime, "ack", self._backend_name, self._adapter_name, mode="sync", result="acked"):
            self._backend.ack(event_id)

    def nack(self, event_id: str) -> None:
        """Return a leased event to the queue with exponential backoff, or mark it failed at ``max_attempts``."""
        if not self._backend.supports_sync:
            msg = "Current events backend does not support sync nack"
            raise ImproperConfigurationError(msg)
        with _event_span(self._runtime, "nack", self._backend_name, self._adapter_name, mode="sync", result="nacked"):
            self._backend.nack(event_id)

    def shutdown(self) -> None:
        """Shutdown the event channel and release backend resources."""
        started_at = perf_counter()
        span = _start_event_span(self._runtime, "shutdown", self._backend_name, self._adapter_name, mode="sync")
        with self._listeners_lock:
            listeners = list(self._listeners.values())
            self._listeners.clear()
        for listener in listeners:
            listener.stop_event.set()
        try:
            self._backend.shutdown()
        except BaseException as error:
            _end_event_span(self._runtime, span, error=error if isinstance(error, Exception) else None)
            raise
        finally:
            deadline = started_at + _LISTENER_SHUTDOWN_TIMEOUT
            for listener in listeners:
                listener.thread.join(timeout=max(deadline - perf_counter(), 0.0))
            self._runtime.record_metric("events.shutdown.duration_ms", (perf_counter() - started_at) * 1000)
        self._runtime.increment_metric("events.listener.stop", len(listeners))
        _end_event_span(self._runtime, span, result="shutdown")
        self._runtime.increment_metric("events.shutdown")

    def _run_listener(
        self,
        listener_id: str,
        channel: str,
        handler: "SyncEventHandler",
        stop_event: threading.Event,
        poll_interval: float,
        auto_ack: bool,
    ) -> None:
        """Internal listener loop.

        Table queue waits preserve the polling interval and wake on stop.
        Native backends retain their configured notification wait interval.
        """
        try:
            while not stop_event.is_set():
                span = _start_event_span(
                    self._runtime, "dequeue", self._backend_name, self._adapter_name, channel, mode="sync"
                )
                try:
                    if isinstance(self._backend, SyncTableEventQueue):
                        event = self._backend.dequeue(channel, poll_interval, stop_event=stop_event)
                    else:
                        event = self._backend.dequeue(channel, poll_interval)
                except Exception as error:
                    _end_event_span(self._runtime, span, error=error)
                    self._runtime.increment_metric("events.dequeue.error")
                    log_with_context(
                        logger,
                        logging.WARNING,
                        "event.listen",
                        adapter_name=self._adapter_name,
                        backend_name=self._backend_name,
                        channel=channel,
                        listener_id=listener_id,
                        mode="sync",
                        error_type=type(error).__name__,
                        status="dequeue_error",
                    )
                    if not stop_event.is_set() and poll_interval > 0:
                        stop_event.wait(poll_interval)
                    continue
                except BaseException:
                    _end_event_span(self._runtime, span)
                    raise
                if event is None:
                    _end_event_span(self._runtime, span, result="empty")
                    continue
                _end_event_span(self._runtime, span, result="delivered")
                try:
                    handler(event)
                except Exception as error:
                    self._runtime.increment_metric("events.handler.error")
                    if auto_ack and hasattr(self._backend, "nack"):
                        with suppress(Exception):
                            self._backend.nack(event.event_id)
                    log_with_context(
                        logger,
                        logging.WARNING,
                        "event.listen",
                        adapter_name=self._adapter_name,
                        backend_name=self._backend_name,
                        channel=channel,
                        listener_id=listener_id,
                        mode="sync",
                        error_type=type(error).__name__,
                        status="handler_error",
                        event_id=event.event_id,
                        event_type=_resolve_event_type(event.payload, event.metadata),
                    )
                    continue
                if auto_ack:
                    try:
                        self._backend.ack(event.event_id)
                    except Exception as error:
                        self._runtime.increment_metric("events.ack.error")
                        log_with_context(
                            logger,
                            logging.WARNING,
                            "event.listen",
                            adapter_name=self._adapter_name,
                            backend_name=self._backend_name,
                            channel=channel,
                            listener_id=listener_id,
                            mode="sync",
                            error_type=type(error).__name__,
                            status="ack_error",
                            event_id=event.event_id,
                            event_type=_resolve_event_type(event.payload, event.metadata),
                        )
        finally:
            with self._listeners_lock:
                self._listeners.pop(listener_id, None)


class AsyncEventChannel:
    """Event channel for asynchronous database configurations."""

    __slots__ = (
        "_adapter_name",
        "_backend",
        "_backend_name",
        "_config",
        "_event_poll_interval",
        "_listeners",
        "_listeners_lock",
        "_runtime",
    )

    _backend: "AsyncEventBackendProtocol"

    def __init__(self, config: "AsyncDatabaseConfig[Any, Any, Any]") -> None:
        if not config.is_async:
            msg = "AsyncEventChannel requires an async configuration"
            raise ImproperConfigurationError(msg)
        extension_settings: dict[str, Any] = dict(config.extension_config.get("events", {}))
        validate_queue_capacity(extension_settings.get("listener_queue_capacity"), name="listener_queue_capacity")
        self._adapter_name = resolve_adapter_name(config)
        hints = get_runtime_hints(self._adapter_name, config)
        self._event_poll_interval = resolve_event_poll_interval(
            extension_settings.get("event_poll_interval"), extension_settings.get("poll_interval"), hints.poll_interval
        )
        backend, backend_label = _resolve_event_backend(
            config, extension_settings, self._adapter_name, hints, protocol_type=AsyncEventBackendProtocol
        )
        self._backend = cast("AsyncEventBackendProtocol", backend)
        self._config = config
        self._backend_name = backend_label
        self._runtime = config.get_observability_runtime()
        self._runtime.record_metric("events.poll.interval", self._event_poll_interval)
        self._runtime.increment_metric(f"events.backend.{self._backend_name}.resolved")
        log_with_context(
            logger,
            logging.DEBUG,
            "event.configure",
            adapter_name=self._adapter_name,
            backend_name=self._backend_name,
            event_poll_interval=self._event_poll_interval,
        )
        self._listeners: dict[str, AsyncEventListener] = {}
        self._listeners_lock = _Lock()

    @property
    def backend_name(self) -> str:
        """Return the resolved event backend kind, such as ``"notify"`` or ``"poll_queue"``."""
        return self._backend_name

    def metrics_snapshot(self) -> "dict[str, float]":
        """Return the observability metrics recorded for this channel's configuration.

        Returns:
            A new dictionary of metric values keyed under the configuration's diagnostics prefix.
        """
        return self._runtime.metrics_snapshot()

    async def publish(self, channel: str, payload: "dict[str, Any]", metadata: "dict[str, Any] | None" = None) -> str:
        """Publish an event to a channel."""
        channel = normalize_event_channel_name(channel)
        if not self._backend.supports_async:
            msg = "Current events backend does not support async publishing"
            raise ImproperConfigurationError(msg)
        with _event_span(
            self._runtime, "publish", self._backend_name, self._adapter_name, channel, mode="async", result="published"
        ):
            event_id = await self._backend.publish(channel, payload, metadata)
        log_with_context(
            logger,
            logging.DEBUG,
            "event.publish",
            adapter_name=self._adapter_name,
            backend_name=self._backend_name,
            channel=channel,
            event_id=event_id,
            event_type=_resolve_event_type(payload, metadata),
            mode="async",
        )
        return event_id

    async def publish_many(self, events: "Sequence[tuple[str, dict[str, Any], dict[str, Any] | None]]") -> list[str]:
        """Publish independent events in one grouped operation when supported.

        Backend-native implementations are atomic per grouped call. A backend
        without ``publish_many`` uses an ordered single-event fallback, which is
        not atomic across the full batch.
        """
        normalized = [
            (normalize_event_channel_name(channel), payload, metadata) for channel, payload, metadata in events
        ]
        if not normalized:
            return []
        if not self._backend.supports_async:
            msg = "Current events backend does not support async publishing"
            raise ImproperConfigurationError(msg)
        started_at = perf_counter()
        with _event_span(
            self._runtime, "publish_many", self._backend_name, self._adapter_name, mode="async", result="published"
        ):
            publish_many = getattr(cast("Any", self._backend), "publish_many", None)
            if publish_many is None:
                self._runtime.increment_metric("events.publish.batch_fallback")
                event_ids = [
                    await self._backend.publish(channel, payload, metadata) for channel, payload, metadata in normalized
                ]
            else:
                event_ids = cast("list[str]", await publish_many(normalized))
        self._runtime.increment_metric("events.publish.batch")
        self._runtime.increment_metric("events.publish.batch_size", len(normalized))
        self._runtime.record_metric("events.publish.batch_latency_ms", (perf_counter() - started_at) * 1000)
        log_with_context(
            logger,
            logging.DEBUG,
            "event.publish_batch",
            adapter_name=self._adapter_name,
            backend_name=self._backend_name,
            batch_size=len(normalized),
            mode="async",
        )
        return event_ids

    async def subscribe(self, channel: str) -> None:
        """Activate listener subscription and per-task consumer state for ``channel``."""
        channel = normalize_event_channel_name(channel)
        if not self._backend.supports_async:
            msg = "Current events backend does not support async consumption"
            raise ImproperConfigurationError(msg)
        subscribe_fn = getattr(cast("Any", self._backend), "subscribe", None)
        if callable(subscribe_fn):
            result = subscribe_fn(channel)
            if inspect.isawaitable(result):
                await result

    def iter_events(
        self, channel: str, *, event_poll_interval: float | None = None, poll_interval: float | None = None
    ) -> AsyncIterator[EventMessage]:
        """Yield events as they become available."""
        channel = normalize_event_channel_name(channel)
        if not self._backend.supports_async:
            msg = "Current events backend does not support async consumption"
            raise ImproperConfigurationError(msg)
        interval = resolve_event_poll_interval(event_poll_interval, poll_interval, self._event_poll_interval)
        return _AsyncEventIterator(
            backend=self._backend,
            runtime=self._runtime,
            backend_name=self._backend_name,
            adapter_name=self._adapter_name,
            channel=channel,
            poll_interval=interval,
        )

    def listen(
        self,
        channel: str,
        handler: "AsyncEventHandler | SyncEventHandler",
        *,
        event_poll_interval: float | None = None,
        poll_interval: float | None = None,
        auto_ack: bool = True,
    ) -> AsyncEventListener:
        """Start an async task that delivers events to handler."""
        channel = normalize_event_channel_name(channel)
        if not self._backend.supports_async:
            msg = "Current events backend does not support async listeners"
            raise ImproperConfigurationError(msg)
        loop = asyncio.get_running_loop()
        stop_event = asyncio.Event()
        interval = resolve_event_poll_interval(event_poll_interval, poll_interval, self._event_poll_interval)
        listener_id = uuid4().hex
        task = loop.create_task(self._run_listener(listener_id, channel, handler, stop_event, interval, auto_ack))
        listener = AsyncEventListener(listener_id, channel, task, stop_event, interval)
        with self._listeners_lock:
            self._listeners[listener_id] = listener
        self._runtime.increment_metric("events.listener.start")
        log_with_context(
            logger,
            logging.DEBUG,
            "event.listen",
            adapter_name=self._adapter_name,
            backend_name=self._backend_name,
            channel=channel,
            listener_id=listener_id,
            mode="async",
            status="start",
        )
        return listener

    async def stop_listener(self, listener_id: str) -> None:
        """Stop a running listener."""
        with self._listeners_lock:
            listener = self._listeners.pop(listener_id, None)
        if listener is None:
            return
        await listener.stop()
        self._runtime.increment_metric("events.listener.stop")
        log_with_context(
            logger,
            logging.DEBUG,
            "event.listen",
            adapter_name=self._adapter_name,
            backend_name=self._backend_name,
            channel=listener.channel,
            listener_id=listener_id,
            mode="async",
            status="stop",
        )

    async def ack(self, event_id: str) -> None:
        """Acknowledge an event."""
        if not self._backend.supports_async:
            msg = "Current events backend does not support async ack"
            raise ImproperConfigurationError(msg)
        with _event_span(self._runtime, "ack", self._backend_name, self._adapter_name, mode="async", result="acked"):
            await self._backend.ack(event_id)

    async def nack(self, event_id: str) -> None:
        """Return a leased event to the queue with exponential backoff, or mark it failed at ``max_attempts``."""
        if not self._backend.supports_async:
            msg = "Current events backend does not support async nack"
            raise ImproperConfigurationError(msg)
        with _event_span(self._runtime, "nack", self._backend_name, self._adapter_name, mode="async", result="nacked"):
            await self._backend.nack(event_id)

    async def shutdown(self) -> None:
        """Shutdown the event channel and release backend resources."""
        started_at = perf_counter()
        span = _start_event_span(self._runtime, "shutdown", self._backend_name, self._adapter_name, mode="async")
        with self._listeners_lock:
            listeners = list(self._listeners.values())
            self._listeners.clear()
        shutdown_error: BaseException | None = None
        span_ended = False
        try:
            try:
                results = await asyncio.gather(*(listener.stop() for listener in listeners), return_exceptions=True)
                for item in results:
                    if isinstance(item, BaseException) and (
                        shutdown_error is None
                        or (isinstance(shutdown_error, Exception) and not isinstance(item, Exception))
                    ):
                        shutdown_error = item
            except BaseException as error:
                shutdown_error = error
            finally:
                try:
                    await self._backend.shutdown()
                except BaseException as backend_error:
                    if shutdown_error is None or (
                        isinstance(shutdown_error, Exception) and not isinstance(backend_error, Exception)
                    ):
                        shutdown_error = backend_error
            if shutdown_error is None:
                self._runtime.increment_metric("events.listener.stop", len(listeners))
                _end_event_span(self._runtime, span, result="shutdown")
                span_ended = True
                self._runtime.increment_metric("events.shutdown")
        except BaseException as error:
            if not span_ended:
                _end_event_span(self._runtime, span, error=error if isinstance(error, Exception) else None)
                span_ended = True
            raise
        finally:
            self._runtime.record_metric("events.shutdown.duration_ms", (perf_counter() - started_at) * 1000)
        if shutdown_error is not None:
            if not span_ended:
                _end_event_span(
                    self._runtime, span, error=shutdown_error if isinstance(shutdown_error, Exception) else None
                )
            raise shutdown_error

    async def _run_listener(
        self,
        listener_id: str,
        channel: str,
        handler: "AsyncEventHandler | SyncEventHandler",
        stop_event: "asyncio.Event",
        poll_interval: float,
        auto_ack: bool,
    ) -> None:
        """Internal listener loop."""
        try:
            while not stop_event.is_set():
                span = _start_event_span(
                    self._runtime, "dequeue", self._backend_name, self._adapter_name, channel, mode="async"
                )
                dequeue_error: Exception | None = None
                event: EventMessage | None = None
                try:
                    event = await self._backend.dequeue(channel, poll_interval)
                except Exception as error:
                    dequeue_error = error
                except BaseException:
                    _end_event_span(self._runtime, span)
                    raise
                if dequeue_error is not None:
                    _end_event_span(self._runtime, span, error=dequeue_error)
                    self._runtime.increment_metric("events.dequeue.error")
                    log_with_context(
                        logger,
                        logging.WARNING,
                        "event.listen",
                        adapter_name=self._adapter_name,
                        backend_name=self._backend_name,
                        channel=channel,
                        listener_id=listener_id,
                        mode="async",
                        error_type=type(dequeue_error).__name__,
                        status="dequeue_error",
                    )
                    if not stop_event.is_set() and poll_interval > 0:
                        await asyncio.sleep(poll_interval)
                    continue
                if event is None:
                    _end_event_span(self._runtime, span, result="empty")
                    continue
                _end_event_span(self._runtime, span, result="delivered")
                handler_error: Exception | None = None
                try:
                    result = handler(event)
                    if inspect.isawaitable(result):
                        await result
                except Exception as error:
                    handler_error = error
                if handler_error is not None:
                    self._runtime.increment_metric("events.handler.error")
                    if auto_ack and hasattr(self._backend, "nack"):
                        with suppress(Exception):
                            await self._backend.nack(event.event_id)
                    log_with_context(
                        logger,
                        logging.WARNING,
                        "event.listen",
                        adapter_name=self._adapter_name,
                        backend_name=self._backend_name,
                        channel=channel,
                        listener_id=listener_id,
                        mode="async",
                        error_type=type(handler_error).__name__,
                        status="handler_error",
                        event_id=event.event_id,
                        event_type=_resolve_event_type(event.payload, event.metadata),
                    )
                    continue
                if auto_ack:
                    ack_error: Exception | None = None
                    try:
                        await self._backend.ack(event.event_id)
                    except Exception as error:
                        ack_error = error
                    if ack_error is not None:
                        self._runtime.increment_metric("events.ack.error")
                        log_with_context(
                            logger,
                            logging.WARNING,
                            "event.listen",
                            adapter_name=self._adapter_name,
                            backend_name=self._backend_name,
                            channel=channel,
                            listener_id=listener_id,
                            mode="async",
                            error_type=type(ack_error).__name__,
                            status="ack_error",
                            event_id=event.event_id,
                            event_type=_resolve_event_type(event.payload, event.metadata),
                        )
        finally:
            with self._listeners_lock:
                self._listeners.pop(listener_id, None)


def _resolve_event_type(payload: "dict[str, Any]", metadata: "dict[str, Any] | None") -> "str | None":
    """Resolve event type from payload or metadata."""
    if metadata and metadata.get("event_type"):
        return str(metadata["event_type"])
    if payload.get("event_type") is not None:
        return str(payload["event_type"])
    if payload.get("type") is not None:
        return str(payload["type"])
    return None


def _resolve_event_backend(
    config: Any,
    extension_settings: "dict[str, Any]",
    adapter_name: "str | None",
    hints: "EventRuntimeHints",
    *,
    protocol_type: "type[Any]",
) -> "tuple[Any, str]":
    """Resolve the event backend and label for one configuration.

    Falls back to the table queue backend when no native backend is available,
    logging a warning when a non-default backend was requested.

    Args:
        config: Database configuration instance.
        extension_settings: Events extension settings for the configuration.
        adapter_name: Resolved adapter name, if any.
        hints: Adapter event runtime hints.
        protocol_type: Backend protocol the native backend must satisfy to
            report its own backend name.

    Returns:
        Tuple of resolved backend and backend label.
    """
    _validate_adapter_event_settings(extension_settings, adapter_name, config=config)
    backend_name = resolve_backend_name(config, extension_settings, adapter_name)
    native_backend = load_native_backend(config, backend_name, extension_settings, adapter_name=adapter_name)
    if native_backend is None:
        if backend_name not in {None, "poll_queue"}:
            log_with_context(
                logger,
                logging.WARNING,
                "event.listen",
                adapter_name=adapter_name,
                backend_name=backend_name,
                fallback_backend="poll_queue",
                status="backend_unavailable",
            )
        queue_backend = build_queue_backend(config, extension_settings, adapter_name=adapter_name, hints=hints)
        return queue_backend, "poll_queue"
    if isinstance(native_backend, protocol_type):
        return native_backend, cast("str", native_backend.backend_name)
    return native_backend, backend_name or "poll_queue"


def _validate_adapter_event_settings(
    settings: "dict[str, Any]", adapter_name: "str | None", *, config: Any = None
) -> None:
    """Apply the adapter store's accepted keys to native and polling channels."""
    explicit_store = getattr(config, "events_store_class", None) if config is not None else None
    if not isinstance(explicit_store, type) and config is not None:
        explicit_store = getattr(type(config), "events_store_class", None)
    if isinstance(explicit_store, type) and issubclass(explicit_store, BaseEventQueueStore):
        store_options = cast("frozenset[str]", getattr(explicit_store, "extension_config_options", frozenset()))
        allowed = BaseEventQueueStore.extension_config_options | store_options
        target_label = adapter_name or resolve_adapter_name(explicit_store) or explicit_store.__name__
    else:
        if adapter_name is None:
            return
        module_name = f"sqlspec.adapters.{adapter_name}.events.store"
        try:
            module = importlib.import_module(module_name)
        except ModuleNotFoundError as error:
            if error.name not in {module_name, module_name.rsplit(".", 1)[0], f"sqlspec.adapters.{adapter_name}"}:
                raise
            return
        allowed = BaseEventQueueStore.extension_config_options
        for name in getattr(module, "__all__", ()):
            store_type = cast("type[BaseEventQueueStore[Any]]", getattr(module, name))
            if (
                isinstance(store_type, type)
                and issubclass(store_type, BaseEventQueueStore)
                and resolve_adapter_name(store_type) == adapter_name
            ):
                allowed = allowed | store_type.extension_config_options
        target_label = adapter_name
    unsupported = sorted(set(settings).difference(allowed))
    if unsupported:
        keys = ", ".join(repr(key) for key in unsupported)
        msg = f"Unsupported events configuration key(s) for {target_label}: {keys}"
        raise ImproperConfigurationError(msg)


def _start_event_span(
    runtime: "ObservabilityRuntime",
    operation: str,
    backend_name: str,
    adapter_name: "str | None",
    channel: "str | None" = None,
    mode: str = "sync",
) -> Any:
    """Start an observability span for event operations."""
    if not runtime.span_manager.is_enabled:
        return None
    attributes: dict[str, Any] = {
        "sqlspec.events.operation": operation,
        "sqlspec.events.backend": backend_name,
        "sqlspec.events.mode": mode,
    }
    if adapter_name:
        attributes["sqlspec.events.adapter"] = adapter_name
    if channel:
        attributes["sqlspec.events.channel"] = channel
    return runtime.start_span(f"sqlspec.events.{operation}", attributes=attributes)


def _end_event_span(
    runtime: "ObservabilityRuntime", span: Any, *, error: "Exception | None" = None, result: "str | None" = None
) -> None:
    """End an observability span."""
    if span is None:
        return
    if result is not None and has_span_attribute(span):
        span.set_attribute("sqlspec.events.result", result)
    runtime.end_span(span, error=error)


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class _EventSpanScope:
    """Slotted context manager managing an observability span around one event operation."""

    __slots__ = ("_adapter_name", "_backend_name", "_channel", "_mode", "_operation", "_result", "_runtime", "_span")

    def __init__(
        self,
        runtime: "ObservabilityRuntime",
        operation: str,
        backend_name: str,
        adapter_name: "str | None",
        channel: "str | None" = None,
        *,
        mode: str = "sync",
        result: str,
    ) -> None:
        self._runtime = runtime
        self._operation = operation
        self._backend_name = backend_name
        self._adapter_name = adapter_name
        self._channel = channel
        self._mode = mode
        self._result = result
        self._span: Any = None

    def __enter__(self) -> Any:
        span = _start_event_span(
            self._runtime, self._operation, self._backend_name, self._adapter_name, self._channel, mode=self._mode
        )
        self._span = span
        return span

    def __exit__(self, exc_type: "type[BaseException] | None", exc_val: "BaseException | None", exc_tb: Any) -> None:
        span = self._span
        if span is None:
            return
        if isinstance(exc_val, Exception):
            _end_event_span(self._runtime, span, error=exc_val)
        elif exc_val is None:
            _end_event_span(self._runtime, span, result=self._result)
        else:
            _end_event_span(self._runtime, span)


def _event_span(
    runtime: "ObservabilityRuntime",
    operation: str,
    backend_name: str,
    adapter_name: "str | None",
    channel: "str | None" = None,
    *,
    mode: str = "sync",
    result: str,
) -> _EventSpanScope:
    """Manage an observability span around one event operation."""
    return _EventSpanScope(runtime, operation, backend_name, adapter_name, channel, mode=mode, result=result)


def _record_event_delivery(
    runtime: "ObservabilityRuntime",
    backend_name: str,
    adapter_name: "str | None",
    channel: str,
    event: EventMessage,
    mode: str,
) -> None:
    """Record delivery metrics and debug logging for iterated events."""
    runtime.increment_metric("events.deliver")
    log_with_context(
        logger,
        logging.DEBUG,
        "event.receive",
        adapter_name=adapter_name,
        backend_name=backend_name,
        channel=channel,
        event_id=event.event_id,
        event_type=_resolve_event_type(event.payload, event.metadata),
        mode=mode,
    )


class _SyncEventIterator:
    """Explicit sync iterator for event channel consumption."""

    __slots__ = ("_adapter_name", "_backend", "_backend_name", "_channel", "_closed", "_poll_interval", "_runtime")

    def __init__(
        self,
        *,
        backend: "SyncEventBackendProtocol",
        runtime: "ObservabilityRuntime",
        backend_name: str,
        adapter_name: "str | None",
        channel: str,
        poll_interval: float,
    ) -> None:
        self._backend = backend
        self._runtime = runtime
        self._backend_name = backend_name
        self._adapter_name = adapter_name
        self._channel = channel
        self._poll_interval = poll_interval
        self._closed = False

    def __iter__(self) -> Iterator[EventMessage]:
        """Return the iterator."""
        return self

    def __next__(self) -> EventMessage:
        """Return the next available event."""
        if self._closed:
            raise StopIteration
        while True:
            span = _start_event_span(
                self._runtime, "dequeue", self._backend_name, self._adapter_name, self._channel, mode="sync"
            )
            try:
                event = self._backend.dequeue(self._channel, self._poll_interval)
            except (EventChannelError, ValueError) as error:
                _end_event_span(self._runtime, span, error=error)
                self._runtime.increment_metric("events.dequeue.error")
                log_with_context(
                    logger,
                    logging.WARNING,
                    "event.receive",
                    adapter_name=self._adapter_name,
                    backend_name=self._backend_name,
                    channel=self._channel,
                    mode="sync",
                    error_type=type(error).__name__,
                    status="malformed_payload",
                )
                if self._poll_interval > 0:
                    sleep(self._poll_interval)
                continue
            except Exception as error:
                _end_event_span(self._runtime, span, error=error)
                raise
            except BaseException:
                _end_event_span(self._runtime, span)
                raise
            if event is None:
                _end_event_span(self._runtime, span, result="empty")
                continue
            _end_event_span(self._runtime, span, result="delivered")
            _record_event_delivery(
                self._runtime, self._backend_name, self._adapter_name, self._channel, event, mode="sync"
            )
            return event

    def close(self) -> None:
        """Close the iterator."""
        self._closed = True


class _AsyncEventIterator:
    """Explicit async iterator for event channel consumption."""

    __slots__ = ("_adapter_name", "_backend", "_backend_name", "_channel", "_closed", "_poll_interval", "_runtime")

    def __init__(
        self,
        *,
        backend: "AsyncEventBackendProtocol",
        runtime: "ObservabilityRuntime",
        backend_name: str,
        adapter_name: "str | None",
        channel: str,
        poll_interval: float,
    ) -> None:
        self._backend = backend
        self._runtime = runtime
        self._backend_name = backend_name
        self._adapter_name = adapter_name
        self._channel = channel
        self._poll_interval = poll_interval
        self._closed = False

    def __aiter__(self) -> AsyncIterator[EventMessage]:
        """Return the async iterator."""
        return self

    async def __anext__(self) -> EventMessage:
        """Return the next available event."""
        if self._closed:
            raise StopAsyncIteration
        while True:
            span = _start_event_span(
                self._runtime, "dequeue", self._backend_name, self._adapter_name, self._channel, mode="async"
            )
            try:
                event = await self._backend.dequeue(self._channel, self._poll_interval)
            except (EventChannelError, ValueError) as error:
                _end_event_span(self._runtime, span, error=error)
                self._runtime.increment_metric("events.dequeue.error")
                log_with_context(
                    logger,
                    logging.WARNING,
                    "event.receive",
                    adapter_name=self._adapter_name,
                    backend_name=self._backend_name,
                    channel=self._channel,
                    mode="async",
                    error_type=type(error).__name__,
                    status="malformed_payload",
                )
                if self._poll_interval > 0:
                    await asyncio.sleep(self._poll_interval)
                continue
            except Exception as error:
                _end_event_span(self._runtime, span, error=error)
                raise
            except BaseException:
                _end_event_span(self._runtime, span)
                raise
            if event is None:
                _end_event_span(self._runtime, span, result="empty")
                continue
            _end_event_span(self._runtime, span, result="delivered")
            _record_event_delivery(
                self._runtime, self._backend_name, self._adapter_name, self._channel, event, mode="async"
            )
            return event

    async def aclose(self) -> None:
        """Close the async iterator."""
        self._closed = True
