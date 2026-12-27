"""Persistent listener hub for psqlpy event backends.

Owns the psqlpy Listener handle for the backend's lifetime. Each channel
gets a single driver-level callback registered once via ``add_callback``
that dispatches into one queue per consumer task. Subscribe / unsubscribe
are serialized under an asyncio.Lock; ``clear_channel_callbacks`` only
runs on unsubscribe / shutdown so concurrent peers cannot wipe each
other's callbacks mid-iteration.
"""

# pyright: reportPrivateUsage=false

import asyncio
import contextlib
from typing import TYPE_CHECKING, Any, cast
from weakref import WeakKeyDictionary

from sqlspec.core.statement import SQL
from sqlspec.extensions.events._buffer import resolve_listener_queue_capacity
from sqlspec.extensions.events._store import (
    dispatch_listener_queues,
    normalize_event_channel_name,
    record_listener_queue_depth,
    record_postgres_listener_lifecycle,
    resolve_postgres_listener_config,
)
from sqlspec.utils.logging import get_logger
from sqlspec.utils.sync_tools import exit_async_context
from sqlspec.utils.type_guards import is_notification
from sqlspec.utils.uuids import uuid4

if TYPE_CHECKING:
    from collections.abc import Callable

    from sqlspec.adapters.psqlpy._typing import PsqlpyListener
    from sqlspec.adapters.psqlpy.config import PsqlpyConfig

__all__ = ("PsqlpyListenerHub",)

logger = get_logger("sqlspec.adapters.psqlpy.events.hub")


_PSQLPY_CALLBACK_MIN_ARGS = 3
_READY_TIMEOUT = 5.0
_READY_PAYLOAD_PREFIX = "__sqlspec_psqlpy_ready__:"


class _PsqlpyHubCallback:
    """Driver-facing callback that normalizes psqlpy notify args and dispatches."""

    __slots__ = ("_channel", "_dispatch")

    def __init__(self, channel: str, dispatch: "Callable[[str, str], None]") -> None:
        self._channel = channel
        self._dispatch = dispatch

    async def __call__(self, *args: Any) -> None:
        if not args:
            return
        notified_channel: str | None = None
        payload: str | None = None
        if len(args) == 1:
            message = args[0]
            if is_notification(message):
                notified_channel = message.channel
                payload = message.payload
        elif len(args) >= _PSQLPY_CALLBACK_MIN_ARGS:
            value1 = cast("str", args[1])
            value2 = cast("str", args[2])
            if value1 == self._channel:
                notified_channel = value1
                payload = value2
            elif value2 == self._channel:
                notified_channel = value2
                payload = value1
        if notified_channel is None or notified_channel != self._channel or payload is None:
            return
        self._dispatch(self._channel, payload)


class PsqlpyListenerHub:
    """Per-channel persistent listener for psqlpy event backends."""

    __slots__ = (
        "_backend_name",
        "_callbacks",
        "_config",
        "_listener",
        "_listener_config",
        "_listener_queue_capacity",
        "_listener_started",
        "_lock",
        "_pool_destroying_registered",
        "_queues",
        "_ready_events",
        "_shutting_down",
    )

    def __init__(self, config: "PsqlpyConfig", backend_name: str = "notify") -> None:
        self._backend_name = backend_name
        self._config = config
        self._listener_config: PsqlpyConfig | None = None
        self._lock = asyncio.Lock()
        self._listener_queue_capacity = resolve_listener_queue_capacity(config)
        self._queues: dict[str, WeakKeyDictionary[asyncio.Task[Any], asyncio.Queue[str]]] = {}
        self._callbacks: dict[str, _PsqlpyHubCallback] = {}
        self._ready_events: dict[str, dict[str, asyncio.Event]] = {}
        self._listener: Any | None = None
        self._listener_started = False
        self._shutting_down = False
        self._pool_destroying_registered = False

    async def subscribe(self, channel: str) -> None:
        pending_probe: tuple[Any, _PsqlpyHubCallback, str, asyncio.Event] | None = None
        async with self._lock:
            if self._shutting_down:
                msg = "PsqlpyListenerHub is shutting down"
                raise RuntimeError(msg)
            task = asyncio.current_task()
            await self._ensure_listener_locked()
            if channel in self._queues:
                if task is not None:
                    self._get_consumer_queue(channel, task=task)
                return
            _queue, pending_probe = await self._subscribe_locked(channel, consumer_task=task)
        if pending_probe is not None:
            await self._await_ready_probe(channel, pending_probe, timeout=_READY_TIMEOUT)

    async def unsubscribe(self, channel: str) -> None:
        async with self._lock:
            if channel not in self._queues:
                return
            listener = self._listener
            self._queues.pop(channel, None)
            self._callbacks.pop(channel, None)
            if listener is None:
                return
            with contextlib.suppress(Exception):
                await listener.clear_channel_callbacks(channel=channel)

    async def dequeue(self, channel: str, poll_interval: float) -> "str | None":
        task = asyncio.current_task()
        if task is None:  # pragma: no cover
            msg = "PsqlpyListenerHub.dequeue requires an active asyncio task"
            raise RuntimeError(msg)
        pending_probe: tuple[Any, _PsqlpyHubCallback, str, asyncio.Event] | None = None
        async with self._lock:
            await self._ensure_listener_locked()
            if channel not in self._queues:
                queue, pending_probe = await self._subscribe_locked(channel, consumer_task=task)
            else:
                queue = self._get_consumer_queue(channel, task=task)
        if pending_probe is not None:
            await self._await_ready_probe(channel, pending_probe, timeout=poll_interval)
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
            listener = self._listener
            channels = list(self._queues.keys())
            was_started = self._listener_started
            self._queues.clear()
            self._callbacks.clear()
            self._ready_events.clear()
            self._record_queue_depth()
            self._listener = None
            self._listener_started = False
        if listener is not None:
            for channel in channels:
                with contextlib.suppress(Exception):
                    await listener.clear_channel_callbacks(channel=channel)
            if was_started:
                with contextlib.suppress(Exception):
                    listener.abort_listen()
            with contextlib.suppress(Exception):
                await listener.shutdown()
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

    def _get_consumer_queue(
        self, channel: str, *, task: "asyncio.Task[Any] | None" = None
    ) -> "asyncio.Queue[str] | None":
        task = task or asyncio.current_task()
        if task is None:  # pragma: no cover
            msg = "PsqlpyListenerHub.dequeue requires an active asyncio task"
            raise RuntimeError(msg)
        queues = self._queues.get(channel)
        if queues is None:
            return None
        queue = queues.get(task)
        if queue is None:
            queue = asyncio.Queue(maxsize=self._listener_queue_capacity or 0)
            queues[task] = queue
        return queue

    async def _subscribe_locked(
        self, channel: str, *, consumer_task: "asyncio.Task[Any] | None" = None
    ) -> "tuple[asyncio.Queue[str] | None, tuple[Any, _PsqlpyHubCallback, str, asyncio.Event]]":
        if self._shutting_down:
            msg = "PsqlpyListenerHub is shutting down"
            raise RuntimeError(msg)
        normalize_event_channel_name(channel)
        listener = await self._ensure_listener_locked()
        callback = _PsqlpyHubCallback(channel, self._dispatch)
        queues: WeakKeyDictionary[asyncio.Task[Any], asyncio.Queue[str]] = WeakKeyDictionary()
        consumer_queue: asyncio.Queue[str] | None = None
        if consumer_task is not None:
            consumer_queue = asyncio.Queue(maxsize=self._listener_queue_capacity or 0)
            queues[consumer_task] = consumer_queue
        ready_payload = f"{_READY_PAYLOAD_PREFIX}{uuid4().hex}"
        ready_event = asyncio.Event()
        self._queues[channel] = queues
        self._callbacks[channel] = callback
        self._ready_events.setdefault(channel, {})[ready_payload] = ready_event
        subscribe_error: BaseException | None = None
        try:
            await listener.add_callback(channel=channel, callback=callback.__call__)
            if self._listener_started:
                listener.abort_listen()
            listener.listen()
            self._listener_started = True
        except BaseException as exc:
            subscribe_error = exc
        if subscribe_error is not None:
            self._pop_ready_event(channel, ready_payload)
            self._queues.pop(channel, None)
            self._callbacks.pop(channel, None)
            with contextlib.suppress(Exception):
                await listener.clear_channel_callbacks(channel=channel)
            raise subscribe_error
        return consumer_queue, (listener, callback, ready_payload, ready_event)

    async def _await_ready_probe(
        self, channel: str, pending_probe: "tuple[Any, _PsqlpyHubCallback, str, asyncio.Event]", *, timeout: float
    ) -> None:
        listener, callback, ready_payload, ready_event = pending_probe
        try:
            await self._wait_until_ready(channel, payload=ready_payload, ready=ready_event, timeout=timeout)
        except BaseException:
            async with self._lock:
                if self._callbacks.get(channel) is callback:
                    self._queues.pop(channel, None)
                    self._callbacks.pop(channel, None)
                    with contextlib.suppress(Exception):
                        await listener.clear_channel_callbacks(channel=channel)
            raise

    def _resolve_listener_config(self) -> "PsqlpyConfig":
        if self._listener_config is None:
            self._listener_config = cast("PsqlpyConfig", resolve_postgres_listener_config(self._config, logger))
        return self._listener_config

    async def _ensure_listener_locked(self) -> "PsqlpyListener":
        if self._listener is not None and self._listener.is_started:
            return cast("PsqlpyListener", self._listener)
        previous_listener = self._listener
        reconnecting = previous_listener is not None
        if previous_listener is not None:
            if self._listener_started:
                with contextlib.suppress(Exception):
                    previous_listener.abort_listen()
            with contextlib.suppress(Exception):
                await previous_listener.shutdown()
            _record_listener_lifecycle(self._config, self._backend_name, "release")
            self._listener = None
            self._listener_started = False
        listener_config = self._resolve_listener_config()
        pool = await listener_config.provide_pool()
        listener = pool.listener()
        await listener.startup()
        self._listener = listener
        callback_error: Exception | None = None
        try:
            for channel, callback in self._callbacks.items():
                await listener.add_callback(channel=channel, callback=callback.__call__)
        except Exception as exc:
            callback_error = exc
        if callback_error is not None:
            self._listener = None
            with contextlib.suppress(Exception):
                await listener.shutdown()
            raise callback_error
        if self._callbacks:
            listener.listen()
            self._listener_started = True
        _record_listener_lifecycle(self._config, self._backend_name, "acquire")
        if reconnecting:
            _record_listener_lifecycle(self._config, self._backend_name, "reconnect")
        _record_listener_lifecycle(self._config, self._backend_name, "ready")
        self._register_pool_destroying()
        return listener

    def _register_pool_destroying(self) -> None:
        if self._pool_destroying_registered:
            return
        runtime = self._config.get_observability_runtime()
        runtime.register_lifecycle_hook("on_pool_destroying", self._pool_destroying_hook)
        self._pool_destroying_registered = True

    def _pool_destroying_hook(self, _context: "dict[str, Any]") -> "Any":
        return self.shutdown()

    async def _wait_until_ready(self, channel: str, *, payload: str, ready: asyncio.Event, timeout: float) -> None:
        try:
            listener_config = self._resolve_listener_config()
            probe_session = listener_config.provide_session()
            driver = await probe_session.__aenter__()
            probe_error: BaseException | None = None
            try:
                await driver.execute_script(SQL("SELECT pg_notify($1, $2)", channel, payload))
                await driver.commit()
            except BaseException as caught:
                probe_error = caught
            await exit_async_context(probe_session, probe_error)
            await asyncio.wait_for(ready.wait(), timeout=timeout)
        except TimeoutError:
            logger.warning("psqlpy listener ready probe timed out for channel %s", channel)
        finally:
            self._pop_ready_event(channel, payload)

    def _pop_ready_event(self, channel: str, payload: str) -> None:
        payloads = self._ready_events.get(channel)
        if payloads is not None:
            payloads.pop(payload, None)
            if not payloads:
                self._ready_events.pop(channel, None)

    def _dispatch(self, channel: str, payload: str) -> None:
        ready = self._ready_events.get(channel, {}).get(payload)
        if ready is not None:
            ready.set()
            return
        queues = self._queues.get(channel)
        if queues is None:
            return
        dispatch_listener_queues(
            self._config,
            list(queues.values()),
            payload,
            capacity=self._listener_queue_capacity,
            empty_error=asyncio.QueueEmpty,
        )
        self._record_queue_depth()

    def _record_queue_depth(self) -> None:
        record_listener_queue_depth(self._config, self._queues.values())


def _record_listener_lifecycle(config: "PsqlpyConfig", backend_name: str, status: str) -> None:
    record_postgres_listener_lifecycle(config, logger, adapter_name="psqlpy", backend_name=backend_name, status=status)
