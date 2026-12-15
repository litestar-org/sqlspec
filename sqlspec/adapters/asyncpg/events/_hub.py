"""Persistent LISTEN/NOTIFY hub for asyncpg event backends.

Owns a single dedicated asyncpg connection per backend instance. Subscribe /
unsubscribe are serialized under an asyncio.Lock so concurrent callers cannot
race on the shared connection (the asyncpg.InterfaceError "another operation
is in progress" hazard). asyncpg's per-channel add_listener callback fans
notifications into one queue per consumer task.
"""

import asyncio
import contextlib
import logging
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, cast
from weakref import WeakKeyDictionary

from sqlspec.exceptions import EventChannelError, ImproperConfigurationError
from sqlspec.extensions.events._buffer import enqueue_with_capacity, resolve_listener_queue_capacity
from sqlspec.extensions.events._store import normalize_event_channel_name
from sqlspec.utils.logging import get_logger, log_with_context
from sqlspec.utils.type_guards import has_add_listener

if TYPE_CHECKING:
    from collections.abc import Callable

    from sqlspec.adapters.asyncpg.config import AsyncpgConfig

__all__ = ("AsyncpgListenerHub",)

logger = get_logger("sqlspec.adapters.asyncpg.events.hub")


class AsyncpgListenerHub:
    """Per-channel persistent listener for asyncpg-based event backends."""

    __slots__ = (
        "_backend_name",
        "_callbacks",
        "_config",
        "_connection",
        "_connection_cm",
        "_listener_config",
        "_listener_queue_capacity",
        "_lock",
        "_pool_destroying_registered",
        "_queues",
        "_shutting_down",
    )

    def __init__(self, config: "AsyncpgConfig", backend_name: str = "notify") -> None:
        self._backend_name = backend_name
        self._config = config
        self._listener_config: AsyncpgConfig | None = None
        self._lock = asyncio.Lock()
        self._listener_queue_capacity = resolve_listener_queue_capacity(config)
        self._queues: dict[str, WeakKeyDictionary[asyncio.Task[Any], asyncio.Queue[str]]] = {}
        self._callbacks: dict[str, Callable[..., None]] = {}
        self._connection_cm: Any | None = None
        self._connection: Any | None = None
        self._shutting_down = False
        self._pool_destroying_registered = False

    async def subscribe(self, channel: str) -> None:
        async with self._lock:
            if self._shutting_down:
                msg = "AsyncpgListenerHub is shutting down"
                raise RuntimeError(msg)
            task = asyncio.current_task()
            await self._ensure_connection_locked()
            if channel in self._queues:
                if task is not None:
                    self._get_consumer_queue(channel)
                return
            validated = normalize_event_channel_name(channel)
            connection = self._connection
            assert connection is not None

            def _callback(_conn: Any, _pid: int, notified_channel: str, payload: str) -> None:
                self._dispatch(notified_channel, payload)

            queues: WeakKeyDictionary[asyncio.Task[Any], asyncio.Queue[str]] = WeakKeyDictionary()
            if task is not None:
                queues[task] = asyncio.Queue(maxsize=self._listener_queue_capacity or 0)
            self._queues[channel] = queues
            self._callbacks[channel] = _callback
            subscribe_error: BaseException | None = None
            try:
                await connection.add_listener(channel, _callback)
                await connection.execute(f"LISTEN {_quote_channel_identifier(validated)}")
            except BaseException as exc:
                subscribe_error = exc
            if subscribe_error is not None:
                self._queues.pop(channel, None)
                self._callbacks.pop(channel, None)
                with contextlib.suppress(Exception, asyncio.CancelledError):
                    await connection.remove_listener(channel, _callback)
                raise subscribe_error

    async def unsubscribe(self, channel: str) -> None:
        async with self._lock:
            if channel not in self._queues:
                return
            connection = self._connection
            callback = self._callbacks.pop(channel, None)
            self._queues.pop(channel, None)
            if connection is None:
                return
            if callback is not None:
                with contextlib.suppress(Exception):
                    await connection.remove_listener(channel, callback)
            validated = normalize_event_channel_name(channel)
            with contextlib.suppress(Exception):
                await connection.execute(f"UNLISTEN {_quote_channel_identifier(validated)}")

    async def dequeue(self, channel: str, poll_interval: float) -> "str | None":
        if channel not in self._queues:
            await self.subscribe(channel)
        async with self._lock:
            await self._ensure_connection_locked()
        queue = self._get_consumer_queue(channel)
        if queue is None:
            return None
        try:
            payload = await asyncio.wait_for(queue.get(), timeout=poll_interval)
        except TimeoutError:
            return None
        else:
            self._record_queue_depth()
            return payload

    async def shutdown(self) -> None:
        async with self._lock:
            if self._shutting_down:
                return
            self._shutting_down = True
            connection = self._connection
            connection_cm = self._connection_cm
            channels = list(self._queues.keys())
            callbacks = dict(self._callbacks)
            self._queues.clear()
            self._callbacks.clear()
            self._connection = None
            self._connection_cm = None
            self._record_queue_depth()
        if connection is not None:
            for channel in channels:
                callback = callbacks.get(channel)
                if callback is not None:
                    with contextlib.suppress(Exception):
                        await connection.remove_listener(channel, callback)
                validated = normalize_event_channel_name(channel)
                with contextlib.suppress(Exception):
                    await connection.execute(f"UNLISTEN {_quote_channel_identifier(validated)}")
        if connection_cm is not None:
            with contextlib.suppress(Exception):
                await connection_cm.__aexit__(None, None, None)
            _record_listener_lifecycle(self._config, self._backend_name, "release")
        listener_config = self._listener_config
        self._listener_config = None
        if (
            listener_config is not None
            and listener_config is not self._config
            and callable(getattr(listener_config, "close_pool", None))
        ):
            with contextlib.suppress(Exception):
                await listener_config.close_pool()
        self._shutting_down = False

    def is_subscribed(self, channel: str) -> bool:
        return channel in self._queues

    def _get_consumer_queue(self, channel: str) -> "asyncio.Queue[str] | None":
        task = asyncio.current_task()
        if task is None:
            msg = "AsyncpgListenerHub.dequeue requires an active asyncio task"
            raise RuntimeError(msg)
        queues = self._queues.get(channel)
        if queues is None:
            return None
        queue = queues.get(task)
        if queue is None:
            queue = asyncio.Queue(maxsize=self._listener_queue_capacity or 0)
            queues[task] = queue
        return queue

    def _resolve_listener_config(self) -> "AsyncpgConfig":
        if self._listener_config is not None:
            return self._listener_config
        raw_features = getattr(self._config, "driver_features", None)
        driver_features = raw_features if isinstance(raw_features, dict) else {}
        pooler_mode = str(driver_features.get("pooler_mode") or "session").lower()
        raw_direct_dsn = driver_features.get("direct_dsn")
        direct_dsn = raw_direct_dsn if isinstance(raw_direct_dsn, (str, Mapping)) and raw_direct_dsn else None
        if pooler_mode in {"transaction", "statement"} and not direct_dsn:
            logger.warning(
                "PostgreSQL LISTEN/NOTIFY cannot run under pooler_mode=%r without configuring driver_features['direct_dsn']",
                pooler_mode,
            )
            msg = (
                f"PostgreSQL LISTEN/NOTIFY cannot run under pooler_mode={pooler_mode!r} without "
                "configuring driver_features['direct_dsn']"
            )
            raise ImproperConfigurationError(msg)
        derive_fn = getattr(self._config, "derive_direct_config", None)
        self._listener_config = (
            cast("AsyncpgConfig", derive_fn()) if direct_dsn and callable(derive_fn) else self._config
        )
        return self._listener_config

    async def _ensure_connection_locked(self) -> None:
        if self._connection is not None and not self._connection.is_closed():
            return
        reconnecting = self._connection_cm is not None
        if self._connection_cm is not None:
            with contextlib.suppress(Exception):
                await self._connection_cm.__aexit__(None, None, None)
            _record_listener_lifecycle(self._config, self._backend_name, "release")
            self._connection = None
            self._connection_cm = None
        listener_config = self._resolve_listener_config()
        connection_cm = listener_config.provide_connection()
        connection = await connection_cm.__aenter__()
        if connection is None or not has_add_listener(connection):
            with contextlib.suppress(Exception):
                await connection_cm.__aexit__(None, None, None)
            msg = "PostgreSQL connection does not support LISTEN/NOTIFY callbacks"
            raise EventChannelError(msg)
        self._connection_cm = connection_cm
        self._connection = connection
        listener_connection = cast("Any", connection)
        listen_error: BaseException | None = None
        try:
            for channel, callback in self._callbacks.items():
                validated = normalize_event_channel_name(channel)
                await listener_connection.add_listener(channel, callback)
                await listener_connection.execute(f"LISTEN {_quote_channel_identifier(validated)}")
        except BaseException as exc:
            listen_error = exc
        if listen_error is not None:
            self._connection = None
            self._connection_cm = None
            with contextlib.suppress(Exception, asyncio.CancelledError):
                await connection_cm.__aexit__(None, None, None)
            raise listen_error
        _record_listener_lifecycle(self._config, self._backend_name, "acquire")
        if reconnecting:
            _record_listener_lifecycle(self._config, self._backend_name, "reconnect")
        _record_listener_lifecycle(self._config, self._backend_name, "ready")
        self._register_pool_destroying()

    def _register_pool_destroying(self) -> None:
        if self._pool_destroying_registered:
            return
        runtime = self._config.get_observability_runtime()
        runtime.register_lifecycle_hook("on_pool_destroying", self._pool_destroying_hook)
        self._pool_destroying_registered = True

    def _pool_destroying_hook(self, _context: "dict[str, Any]") -> "Any":
        return self.shutdown()

    def _dispatch(self, channel: str, payload: str) -> None:
        queues = self._queues.get(channel)
        if queues is None:
            return
        for queue in list(queues.values()):
            if enqueue_with_capacity(queue, payload, self._listener_queue_capacity, empty_error=asyncio.QueueEmpty):
                self._config.get_observability_runtime().increment_metric("events.listener.queue.dropped")
        self._record_queue_depth()

    def _record_queue_depth(self) -> None:
        depth = sum(queue.qsize() for queues in self._queues.values() for queue in queues.values())
        self._config.get_observability_runtime().record_metric("events.listener.queue.depth", depth)


def _quote_channel_identifier(channel: str) -> str:
    """Return a double-quoted PostgreSQL identifier for a validated channel name."""
    return '"' + channel.replace('"', '""') + '"'


def _record_listener_lifecycle(config: "AsyncpgConfig", backend_name: str, status: str) -> None:
    config.get_observability_runtime().increment_metric(f"events.listener.{status}")
    log_with_context(
        logger,
        logging.DEBUG,
        "event.listener.connection",
        adapter_name="asyncpg",
        backend_name=backend_name,
        connection_role="listener",
        status=status,
    )
