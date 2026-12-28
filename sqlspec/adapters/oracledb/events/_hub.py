"""Persistent Oracle AQ queue-handle caches for Oracle AQ event backends.

Eliminates per-iteration session + queue handle acquisition. The hub holds a
single dedicated connection per backend instance and caches one queue handle
per subscribed channel. Each dequeue uses the cached handle and honors the
caller's poll_interval (capped at the configured aq_wait_seconds ceiling).
"""

import asyncio
import contextlib
import logging
from math import ceil
from typing import TYPE_CHECKING, Any, Final

from sqlspec.adapters.oracledb._typing import DatabaseError as OracleDatabaseError
from sqlspec.exceptions import EventChannelError
from sqlspec.extensions.events._store import normalize_event_channel_name
from sqlspec.utils.logging import get_logger, log_with_context

try:
    from librt.threading import Lock as _Lock
except ImportError:
    from threading import Lock as _Lock  # type: ignore[assignment]

if TYPE_CHECKING:
    from sqlspec.adapters.oracledb.config import OracleAsyncConfig, OracleSyncConfig

__all__ = ("OracleAsyncAQHub", "OracleSyncAQHub", "format_aq_correlation")

logger: Final = get_logger("sqlspec.adapters.oracledb.events.hub")


class OracleSyncAQHub:
    """Per-channel persistent queue-handle cache for sync Oracle AQ."""

    __slots__ = (
        "_backend_name",
        "_config",
        "_default_visibility",
        "_lock",
        "_pool_destroying_registered",
        "_queue_name_template",
        "_queues",
        "_session_cm",
        "_session_driver",
        "_shutdown_active",
        "_shutdown_generation",
        "_shutdown_waiters",
        "_shutting_down",
        "_state_lock",
        "_visibility",
        "_wait_ceiling",
    )

    def __init__(
        self,
        config: "OracleSyncConfig",
        *,
        queue_name_template: str,
        visibility: "int | None",
        default_visibility: "int | None",
        wait_ceiling: int,
        backend_name: str = "aq",
    ) -> None:
        self._config = config
        self._queue_name_template = queue_name_template
        self._visibility = visibility
        self._default_visibility = default_visibility
        self._wait_ceiling = wait_ceiling
        self._backend_name = backend_name
        self._lock = _Lock()
        self._state_lock = _Lock()
        self._queues: dict[str, Any] = {}
        self._session_cm: Any | None = None
        self._session_driver: Any | None = None
        self._shutdown_active = False
        self._shutdown_generation = 0
        self._shutdown_waiters = 0
        self._shutting_down = False
        self._pool_destroying_registered = False

    def subscribe(self, channel: str) -> None:
        with self._lock:
            self._ensure_handle_locked(channel)

    def dequeue(self, channel: str, poll_interval: float) -> "Any | None":
        if self._shutting_down:
            return None
        generation = self._shutdown_generation
        with self._lock:
            if self._shutting_down or self._shutdown_generation != generation:
                return None
            queue = self._ensure_handle_locked(channel)
            driver = self._session_driver
            if driver is None:
                return None
            wait_seconds = _resolve_wait_seconds(poll_interval, self._wait_ceiling)
            _apply_deq_options(
                queue,
                self._visibility,
                self._default_visibility,
                wait_seconds,
                format_aq_correlation(channel, self._backend_name),
                allow_condition=self._backend_name != "txeventq",
            )
            try:
                message = queue.deqone()
            except Exception as error:
                if not isinstance(error, OracleDatabaseError):
                    raise
                log_with_context(
                    logger,
                    logging.WARNING,
                    "event.receive",
                    adapter_name="oracledb",
                    backend_name=self._backend_name,
                    mode="sync",
                    error_type=type(error).__name__,
                    status="failed",
                )
                with contextlib.suppress(Exception):
                    driver.rollback()
                session_cm = self._session_cm
                self._queues.clear()
                self._session_cm = None
                self._session_driver = None
                if session_cm is not None:
                    with contextlib.suppress(Exception):
                        session_cm.__exit__(None, None, None)
                return None
            if message is None:
                with contextlib.suppress(Exception):
                    driver.rollback()
                return None
            payload = message.payload
            with contextlib.suppress(Exception):
                driver.commit()
        return payload

    def shutdown(self) -> None:
        with self._state_lock:
            self._shutdown_waiters += 1
            self._shutting_down = True
        is_owner = False
        session_cm: Any | None = None
        try:
            with self._lock:
                with self._state_lock:
                    if not self._shutdown_active:
                        self._shutdown_active = True
                        self._shutdown_generation += 1
                        self._shutting_down = True
                        is_owner = True
                if is_owner:
                    session_cm = self._session_cm
                    self._queues.clear()
                    self._session_cm = None
                    self._session_driver = None
            if is_owner and session_cm is not None:
                with contextlib.suppress(Exception):
                    session_cm.__exit__(None, None, None)
        finally:
            with self._state_lock:
                self._shutdown_waiters -= 1
                if is_owner:
                    self._shutdown_active = False
                if not self._shutdown_active and self._shutdown_waiters == 0:
                    self._shutting_down = False

    def _ensure_handle_locked(self, channel: str) -> Any:
        cached = self._queues.get(channel)
        if cached is not None:
            return cached
        driver = self._session_driver
        if driver is None:
            session_cm = self._config.provide_session()
            driver = session_cm.__enter__()
            self._session_cm = session_cm
            self._session_driver = driver
            self._register_pool_destroying()
        connection = getattr(driver, "connection", None)
        if connection is None:
            msg = "Oracle driver does not expose a raw connection"
            raise EventChannelError(msg)
        queue_name = _channel_queue_name(self._queue_name_template, channel)
        queue = connection.queue(queue_name, payload_type="JSON")
        self._queues[channel] = queue
        return queue

    def _register_pool_destroying(self) -> None:
        if self._pool_destroying_registered:
            return
        runtime = self._config.get_observability_runtime()
        runtime.register_lifecycle_hook("on_pool_destroying", self._pool_destroying_hook)
        self._pool_destroying_registered = True

    def _pool_destroying_hook(self, _context: "dict[str, Any]") -> None:
        self.shutdown()


class OracleAsyncAQHub:
    """Per-channel persistent queue-handle cache for async Oracle AQ."""

    __slots__ = (
        "_backend_name",
        "_config",
        "_default_visibility",
        "_lock",
        "_pool_destroying_registered",
        "_queue_name_template",
        "_queues",
        "_session_cm",
        "_session_driver",
        "_shutdown_active",
        "_shutdown_generation",
        "_shutdown_waiters",
        "_shutting_down",
        "_visibility",
        "_wait_ceiling",
    )

    def __init__(
        self,
        config: "OracleAsyncConfig",
        *,
        queue_name_template: str,
        visibility: "int | None",
        default_visibility: "int | None",
        wait_ceiling: int,
        backend_name: str = "aq",
    ) -> None:
        self._config = config
        self._queue_name_template = queue_name_template
        self._visibility = visibility
        self._default_visibility = default_visibility
        self._wait_ceiling = wait_ceiling
        self._backend_name = backend_name
        self._lock = asyncio.Lock()
        self._queues: dict[str, Any] = {}
        self._session_cm: Any | None = None
        self._session_driver: Any | None = None
        self._shutdown_active = False
        self._shutdown_generation = 0
        self._shutdown_waiters = 0
        self._shutting_down = False
        self._pool_destroying_registered = False

    async def subscribe(self, channel: str) -> None:
        async with self._lock:
            await self._ensure_handle_locked(channel)

    async def dequeue(self, channel: str, poll_interval: float) -> "Any | None":
        if self._shutting_down:
            return None
        generation = self._shutdown_generation
        async with self._lock:
            if self._shutting_down or self._shutdown_generation != generation:
                return None
            queue = await self._ensure_handle_locked(channel)
            driver = self._session_driver
            if driver is None:
                return None
            wait_seconds = _resolve_wait_seconds(poll_interval, self._wait_ceiling)
            _apply_deq_options(
                queue,
                self._visibility,
                self._default_visibility,
                wait_seconds,
                format_aq_correlation(channel, self._backend_name),
                allow_condition=self._backend_name != "txeventq",
            )
            dequeue_error: Exception | None = None
            message: Any = None
            try:
                message = await queue.deqone()
            except Exception as error:
                dequeue_error = error
            if dequeue_error is not None:
                if not isinstance(dequeue_error, OracleDatabaseError):
                    raise dequeue_error
                log_with_context(
                    logger,
                    logging.WARNING,
                    "event.receive",
                    adapter_name="oracledb",
                    backend_name=self._backend_name,
                    mode="async",
                    error_type=type(dequeue_error).__name__,
                    status="failed",
                )
                with contextlib.suppress(Exception):
                    await driver.rollback()
                session_cm = self._session_cm
                self._queues.clear()
                self._session_cm = None
                self._session_driver = None
                if session_cm is not None:
                    with contextlib.suppress(Exception):
                        await session_cm.__aexit__(None, None, None)
                return None
            if message is None:
                with contextlib.suppress(Exception):
                    await driver.rollback()
                return None
            payload = message.payload
            with contextlib.suppress(Exception):
                await driver.commit()
        return payload

    async def shutdown(self) -> None:
        self._shutting_down = True
        self._shutdown_waiters += 1
        is_owner = False
        session_cm: Any | None = None
        try:
            async with self._lock:
                if not self._shutdown_active:
                    self._shutdown_active = True
                    self._shutdown_generation += 1
                    self._shutting_down = True
                    is_owner = True
                    session_cm = self._session_cm
                    self._queues.clear()
                    self._session_cm = None
                    self._session_driver = None
            if is_owner and session_cm is not None:
                with contextlib.suppress(Exception):
                    await session_cm.__aexit__(None, None, None)
        finally:
            self._shutdown_waiters -= 1
            if is_owner:
                self._shutdown_active = False
            if not self._shutdown_active and self._shutdown_waiters == 0:
                self._shutting_down = False

    async def _ensure_handle_locked(self, channel: str) -> Any:
        cached = self._queues.get(channel)
        if cached is not None:
            return cached
        driver = self._session_driver
        if driver is None:
            session_cm = self._config.provide_session()
            driver = await session_cm.__aenter__()
            self._session_cm = session_cm
            self._session_driver = driver
            self._register_pool_destroying()
        connection = getattr(driver, "connection", None)
        if connection is None:
            msg = "Oracle driver does not expose a raw connection"
            raise EventChannelError(msg)
        queue_name = _channel_queue_name(self._queue_name_template, channel)
        queue = connection.queue(queue_name, payload_type="JSON")
        self._queues[channel] = queue
        return queue

    def _register_pool_destroying(self) -> None:
        if self._pool_destroying_registered:
            return
        runtime = self._config.get_observability_runtime()
        runtime.register_lifecycle_hook("on_pool_destroying", self._pool_destroying_hook)
        self._pool_destroying_registered = True

    def _pool_destroying_hook(self, _context: "dict[str, Any]") -> "Any":
        return self.shutdown()


def format_aq_correlation(channel: str, backend_name: str = "aq") -> str:
    """Return a wildcard-safe Oracle correlation identifier for ``channel``.

    Classic AQ supports exact ``corrid`` predicates via ``deqoptions.condition``,
    so normalized channel names pass through verbatim. TxEventQ rejects
    ``deqoptions.condition`` and evaluates ``deqoptions.correlation`` with SQL
    ``LIKE`` semantics, so translating ``_`` to ``-`` preserves an injective,
    wildcard-free correlation key across valid normalized channels.
    """
    normalized = normalize_event_channel_name(channel)
    if backend_name == "txeventq":
        return normalized.replace("_", "-")
    return normalized


def _apply_deq_options(
    queue: Any,
    visibility: "int | None",
    default_visibility: "int | None",
    wait_seconds: float,
    correlation: str,
    *,
    allow_condition: bool = True,
) -> None:
    """Configure a queue's dequeue options in place (python-oracledb 4.x API).

    Oracle AQ ``deqoptions.correlation`` interprets ``_`` and ``%`` as SQL ``LIKE``
    wildcards, so classic AQ channel names containing either character filter on
    exact ``corrid`` equality via ``deqoptions.condition`` instead. Transactional
    Event Queues (``txeventq``) reject SQL ``condition`` filters and must reject
    raw ``_`` or ``%`` patterns rather than silently matching wildcards.
    """
    options = queue.deqoptions
    options.wait = 0 if wait_seconds <= 0 else ceil(wait_seconds)
    if "_" in correlation or "%" in correlation:
        if not allow_condition:
            msg = (
                f"TxEventQ channel name {correlation!r} cannot contain '_' or '%' because "
                "Oracle deqoptions.correlation interprets them as LIKE wildcards"
            )
            raise EventChannelError(msg)
        escaped = correlation.replace("'", "''")
        options.condition = f"corrid = '{escaped}'"
    else:
        options.correlation = correlation
    if visibility is not None:
        options.visibility = visibility
    elif default_visibility is not None:
        options.visibility = default_visibility


def _channel_queue_name(template: str, channel: str) -> str:
    """Apply a queue-name template (supports ``{channel}`` substitution)."""
    if isinstance(template, str) and "{" in template:
        with contextlib.suppress(Exception):
            return template.format(channel=channel.upper())
    return template


def _resolve_wait_seconds(poll_interval: float, ceiling: int) -> float:
    """Cap the caller's poll_interval at the configured aq_wait_seconds ceiling."""
    interval = max(float(poll_interval), 0.0)
    if ceiling <= 0:
        return interval
    return min(interval, float(ceiling))
