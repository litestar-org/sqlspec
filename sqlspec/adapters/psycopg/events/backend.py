# pyright: reportPrivateUsage=false
"""Psycopg LISTEN/NOTIFY and hybrid event backends."""

import logging
import threading
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Final, cast

from sqlspec.adapters.psycopg.events._hub import PsycopgAsyncListenerHub, PsycopgSyncListenerHub
from sqlspec.core import SQL
from sqlspec.exceptions import ImproperConfigurationError
from sqlspec.extensions.events import (
    AsyncTableEventQueue,
    EventMessage,
    SyncTableEventQueue,
    build_queue_backend,
    decode_notify_payload,
    encode_notify_payload,
)
from sqlspec.utils.adapters import resolve_adapter_name
from sqlspec.utils.logging import get_logger, log_with_context
from sqlspec.utils.serializers import from_json, to_json
from sqlspec.utils.uuids import uuid4

if TYPE_CHECKING:
    from collections.abc import Sequence

    from sqlspec.adapters.psycopg.config import PsycopgAsyncConfig, PsycopgSyncConfig

__all__ = (
    "PsycopgAsyncEventsBackend",
    "PsycopgAsyncHybridEventsBackend",
    "PsycopgSyncEventsBackend",
    "PsycopgSyncHybridEventsBackend",
    "create_event_backend",
)

logger: Final = get_logger("sqlspec.adapters.psycopg.events.backend")
_MIN_LISTENER_POOL_SIZE: Final = 2
_MAX_SEEN_MARKERS: Final = 1_024


class _MarkerDrainState:
    __slots__ = ("_lock", "_pending", "_recovering", "_seen")

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._pending: dict[str, int] = {}
        self._recovering: set[str] = set()
        self._seen: dict[tuple[str, str], None] = {}

    def take(self, channel: str) -> bool:
        with self._lock:
            return self._take_locked(channel)

    def register(self, channel: str, marker_id: "str | None", batch_size: int) -> "tuple[bool, bool]":
        with self._lock:
            is_new = marker_id is None or (channel, marker_id) not in self._seen
            if is_new:
                if marker_id is not None:
                    if len(self._seen) >= _MAX_SEEN_MARKERS:
                        self._seen.pop(next(iter(self._seen)))
                    self._seen[(channel, marker_id)] = None
                self._pending[channel] = self._pending.get(channel, 0) + max(batch_size, 1)
            return is_new, self._take_locked(channel)

    def begin_recovery(self, channel: str) -> None:
        with self._lock:
            if channel not in self._recovering and len(self._recovering) >= _MAX_SEEN_MARKERS:
                self._recovering.pop()
            self._recovering.add(channel)

    def clear(self, channel: str) -> None:
        with self._lock:
            self._pending.pop(channel, None)
            self._recovering.discard(channel)

    def reset(self) -> None:
        with self._lock:
            self._pending.clear()
            self._recovering.clear()
            self._seen.clear()

    def _take_locked(self, channel: str) -> bool:
        if channel in self._recovering:
            return True
        pending = self._pending.get(channel, 0)
        if pending <= 0:
            return False
        if pending == 1:
            self._pending.pop(channel, None)
        else:
            self._pending[channel] = pending - 1
        return True


class PsycopgSyncEventsBackend:
    """Native LISTEN/NOTIFY backend for sync psycopg adapters."""

    __slots__ = ("_config", "_hub", "_runtime")

    supports_sync = True
    supports_async = False
    backend_name = "notify"

    def __init__(self, config: "PsycopgSyncConfig") -> None:
        if resolve_adapter_name(config) not in {"psycopg", "cockroach_psycopg"}:
            msg = "Psycopg events backend requires a Psycopg adapter"
            raise ImproperConfigurationError(msg)
        if config.is_async:
            msg = "PsycopgSyncEventsBackend requires a sync adapter"
            raise ImproperConfigurationError(msg)
        self._config = config
        self._runtime = config.get_observability_runtime()
        self._hub: PsycopgSyncListenerHub | None = None
        log_with_context(
            logger,
            logging.DEBUG,
            "event.listen",
            adapter_name="psycopg",
            backend_name=self.backend_name,
            mode="sync",
            status="backend_ready",
        )

    def publish(self, channel: str, payload: "dict[str, Any]", metadata: "dict[str, Any] | None" = None) -> str:
        self._runtime.increment_metric("events.publisher.session")
        event_id = uuid4().hex
        with self._config.provide_session() as driver:
            driver.execute(
                SQL(
                    "SELECT pg_notify(:channel, :payload)",
                    {"channel": channel, "payload": encode_notify_payload(event_id, payload, metadata)},
                )
            )
            driver.commit()
        self._runtime.increment_metric("events.publish.native")
        return event_id

    def publish_many(self, events: "Sequence[tuple[str, dict[str, Any], dict[str, Any] | None]]") -> list[str]:
        """Publish unchanged per-event envelopes through one producer session."""
        if not events:
            return []
        event_ids: list[str] = []
        parameters: list[dict[str, str]] = []
        for channel, payload, metadata in events:
            event_id = uuid4().hex
            event_ids.append(event_id)
            parameters.append({"channel": channel, "payload": encode_notify_payload(event_id, payload, metadata)})
        self._runtime.increment_metric("events.publisher.session")
        with self._config.provide_session() as driver:
            was_autocommit = bool(getattr(driver.connection, "autocommit", False))
            driver.begin()
            try:
                driver.execute_many("SELECT pg_notify(:channel, :payload)", parameters)
                driver.commit()
            except BaseException:
                driver.rollback()
                raise
            finally:
                if was_autocommit:
                    driver.connection.autocommit = True
        self._runtime.increment_metric("events.publisher.statement")
        self._runtime.increment_metric("events.publish.native", len(parameters))
        return event_ids

    def subscribe(self, channel: str) -> None:
        """Start listening on the channel and pre-register the calling thread's queue."""
        self._ensure_hub().subscribe(channel)

    def dequeue(self, channel: str, poll_interval: float) -> EventMessage | None:
        hub = self._ensure_hub()
        payload = hub.dequeue(channel, poll_interval)
        if payload is None:
            self._runtime.increment_metric("events.listener.timeout")
            return None
        self._runtime.increment_metric("events.listener.wakeup")
        event = decode_notify_payload(channel, payload)
        _record_dequeue_result(self._runtime, event)
        return event

    def ack(self, _event_id: str) -> None:
        self._runtime.increment_metric("events.ack")

    def nack(self, _event_id: str) -> None:
        """Return an event to the queue (no-op for native LISTEN/NOTIFY)."""

    def shutdown(self) -> None:
        hub = self._hub
        if hub is not None:
            self._hub = None
            hub.shutdown()

    def _ensure_hub(self) -> PsycopgSyncListenerHub:
        if self._hub is None:
            self._hub = PsycopgSyncListenerHub(self._config, self.backend_name)
        return self._hub


class PsycopgAsyncEventsBackend:
    """Native LISTEN/NOTIFY backend for async psycopg adapters."""

    __slots__ = ("_config", "_hub", "_runtime")

    supports_sync = False
    supports_async = True
    backend_name = "notify"

    def __init__(self, config: "PsycopgAsyncConfig") -> None:
        if resolve_adapter_name(config) not in {"psycopg", "cockroach_psycopg"}:
            msg = "Psycopg events backend requires a Psycopg adapter"
            raise ImproperConfigurationError(msg)
        if not config.is_async:
            msg = "PsycopgAsyncEventsBackend requires an async adapter"
            raise ImproperConfigurationError(msg)
        self._config = config
        self._runtime = config.get_observability_runtime()
        self._hub: PsycopgAsyncListenerHub | None = None

    async def publish(self, channel: str, payload: "dict[str, Any]", metadata: "dict[str, Any] | None" = None) -> str:
        self._runtime.increment_metric("events.publisher.session")
        event_id = uuid4().hex
        async with self._config.provide_session() as driver:
            await driver.execute(
                SQL(
                    "SELECT pg_notify(:channel, :payload)",
                    {"channel": channel, "payload": encode_notify_payload(event_id, payload, metadata)},
                )
            )
            await driver.commit()
        self._runtime.increment_metric("events.publish.native")
        return event_id

    async def publish_many(self, events: "Sequence[tuple[str, dict[str, Any], dict[str, Any] | None]]") -> list[str]:
        """Publish unchanged per-event envelopes through one producer session."""
        if not events:
            return []
        event_ids: list[str] = []
        parameters: list[dict[str, str]] = []
        for channel, payload, metadata in events:
            event_id = uuid4().hex
            event_ids.append(event_id)
            parameters.append({"channel": channel, "payload": encode_notify_payload(event_id, payload, metadata)})
        self._runtime.increment_metric("events.publisher.session")
        async with self._config.provide_session() as driver:
            was_autocommit = bool(getattr(driver.connection, "autocommit", False))
            await driver.begin()
            try:
                await driver.execute_many("SELECT pg_notify(:channel, :payload)", parameters)
                await driver.commit()
            except BaseException:
                await driver.rollback()
                raise
            finally:
                if was_autocommit:
                    await driver.connection.set_autocommit(True)
        self._runtime.increment_metric("events.publisher.statement")
        self._runtime.increment_metric("events.publish.native", len(parameters))
        return event_ids

    async def subscribe(self, channel: str) -> None:
        await self._ensure_hub().subscribe(channel)

    async def dequeue(self, channel: str, poll_interval: float) -> EventMessage | None:
        hub = self._ensure_hub()
        payload = await hub.dequeue(channel, poll_interval)
        if payload is None:
            self._runtime.increment_metric("events.listener.timeout")
            return None
        self._runtime.increment_metric("events.listener.wakeup")
        event = decode_notify_payload(channel, payload)
        _record_dequeue_result(self._runtime, event)
        return event

    async def ack(self, _event_id: str) -> None:
        self._runtime.increment_metric("events.ack")

    async def nack(self, _event_id: str) -> None:
        """Return an event to the queue (no-op for native LISTEN/NOTIFY)."""

    async def shutdown(self) -> None:
        hub = self._hub
        if hub is not None:
            self._hub = None
            await hub.shutdown()

    def _ensure_hub(self) -> PsycopgAsyncListenerHub:
        if self._hub is None:
            self._hub = PsycopgAsyncListenerHub(self._config, self.backend_name)
        return self._hub


class PsycopgSyncHybridEventsBackend:
    """Durable hybrid backend for sync psycopg adapters."""

    __slots__ = ("_config", "_hub", "_marker_state", "_queue", "_runtime")

    supports_sync = True
    supports_async = False
    backend_name = "notify_queue"

    def __init__(self, config: "PsycopgSyncConfig", queue: "SyncTableEventQueue") -> None:
        if resolve_adapter_name(config) not in {"psycopg", "cockroach_psycopg"}:
            msg = "Psycopg hybrid backend requires a Psycopg adapter"
            raise ImproperConfigurationError(msg)
        if config.is_async:
            msg = "PsycopgSyncHybridEventsBackend requires a sync adapter"
            raise ImproperConfigurationError(msg)
        self._config = config
        self._queue = queue
        self._runtime = config.get_observability_runtime()
        self._marker_state = _MarkerDrainState()
        self._hub: PsycopgSyncListenerHub | None = None
        log_with_context(
            logger,
            logging.DEBUG,
            "event.listen",
            adapter_name="psycopg",
            backend_name=self.backend_name,
            mode="sync",
            status="backend_ready",
        )

    def publish(self, channel: str, payload: "dict[str, Any]", metadata: "dict[str, Any] | None" = None) -> str:
        self._runtime.increment_metric("events.publisher.session")
        event_id = uuid4().hex
        self._publish_durable(channel, event_id, payload, metadata)
        self._runtime.increment_metric("events.publish.native")
        return event_id

    def publish_many(self, events: "Sequence[tuple[str, dict[str, Any], dict[str, Any] | None]]") -> list[str]:
        """Persist a batch and publish one compact wakeup marker per channel."""
        if not events:
            return []
        event_ids, records = self._queue._batch_insert_parameters(events)
        marker_counts: dict[str, int] = {}
        for channel, _payload, _metadata in events:
            marker_counts[channel] = marker_counts.get(channel, 0) + 1
        marker_id = uuid4().hex
        markers = [
            {"channel": channel, "payload": to_json({"batch_size": count, "marker_id": marker_id})}
            for channel, count in marker_counts.items()
        ]
        self._runtime.increment_metric("events.publisher.session")
        with self._config.provide_session() as driver:
            was_autocommit = bool(getattr(driver.connection, "autocommit", False))
            driver.begin()
            try:
                driver.execute_many(
                    self._queue._insert_statement, records, statement_config=self._queue._statement_config
                )
                driver.execute_many("SELECT pg_notify(:channel, :payload)", markers)
                driver.commit()
            except BaseException:
                driver.rollback()
                raise
            finally:
                if was_autocommit:
                    driver.connection.autocommit = True
        self._runtime.increment_metric("events.publisher.statement", 2)
        self._runtime.increment_metric("events.publish.native", len(records))
        return event_ids

    def subscribe(self, channel: str) -> None:
        """Start listening on the channel and pre-register the calling thread's queue."""
        self._ensure_hub().subscribe(channel)

    def dequeue(self, channel: str, poll_interval: float) -> EventMessage | None:
        if self._marker_state.take(channel):
            return self._dequeue_hinted(channel)
        hub = self._ensure_hub()
        while True:
            payload = hub.dequeue(channel, poll_interval)
            if payload is None:
                return self._dequeue_reconciled(channel)
            self._runtime.increment_metric("events.listener.wakeup")
            parsed_payload = _parse_notify_payload(payload)
            batch_size = _extract_batch_size(parsed_payload)
            is_new, should_drain = self._marker_state.register(channel, _extract_marker_id(parsed_payload), batch_size)
            if is_new and batch_size > 1:
                self._runtime.increment_metric("events.marker.coalesced", batch_size - 1)
            if not should_drain:
                self._runtime.increment_metric("events.marker.duplicate")
                continue
            event_id = _extract_event_id(parsed_payload)
            if event_id is not None:
                event = self._queue.dequeue_by_event_id(event_id, channel)
                if event is not None:
                    self._runtime.increment_metric("events.marker.drain")
                    _record_dequeue_result(self._runtime, event)
                    return event
            return self._dequeue_hinted(channel)

    def ack(self, event_id: str) -> None:
        if self._queue.ack(event_id):
            self._runtime.increment_metric("events.ack")
        else:
            self._runtime.increment_metric("events.ack.unowned")

    def nack(self, event_id: str) -> None:
        if self._queue.nack(event_id):
            self._runtime.increment_metric("events.nack")
        else:
            self._runtime.increment_metric("events.nack.unowned")

    def shutdown(self) -> None:
        hub = self._hub
        try:
            if hub is not None:
                self._hub = None
                hub.shutdown()
        finally:
            self._marker_state.reset()

    def _ensure_hub(self) -> PsycopgSyncListenerHub:
        if self._hub is None:
            self._hub = PsycopgSyncListenerHub(self._config, self.backend_name)
        return self._hub

    def _dequeue_hinted(self, channel: str) -> EventMessage | None:
        event = self._queue.dequeue(channel)
        if event is None:
            self._marker_state.clear(channel)
            self._runtime.increment_metric("events.marker.shortfall")
            return None
        self._runtime.increment_metric("events.marker.drain")
        _record_dequeue_result(self._runtime, event)
        return event

    def _dequeue_reconciled(self, channel: str) -> EventMessage | None:
        self._runtime.increment_metric("events.poll.fallback")
        event = self._queue.dequeue(channel)
        if event is None:
            self._runtime.increment_metric("events.listener.timeout")
            return None
        self._marker_state.begin_recovery(channel)
        self._runtime.increment_metric("events.marker.miss")
        _record_dequeue_result(self._runtime, event)
        return event

    def _publish_durable(
        self, channel: str, event_id: str, payload: "dict[str, Any]", metadata: "dict[str, Any] | None"
    ) -> None:
        now = datetime.now(UTC)
        with self._config.provide_session() as driver:
            was_autocommit = bool(getattr(driver.connection, "autocommit", False))
            driver.begin()
            try:
                driver.execute(
                    SQL(
                        self._queue._insert_statement,
                        {
                            "event_id": event_id,
                            "channel": channel,
                            "payload_json": to_json(payload),
                            "metadata_json": to_json(metadata) if metadata is not None else None,
                            "status": "pending",
                            "available_at": now,
                            "lease_expires_at": None,
                            "attempts": 0,
                            "created_at": now,
                        },
                        statement_config=self._queue._statement_config,
                    )
                )
                driver.execute(
                    SQL(
                        "SELECT pg_notify(:channel, :payload)",
                        {"channel": channel, "payload": to_json({"event_id": event_id})},
                    )
                )
                driver.commit()
            except BaseException:
                driver.rollback()
                raise
            finally:
                if was_autocommit:
                    driver.connection.autocommit = True


class PsycopgAsyncHybridEventsBackend:
    """Durable hybrid backend for async psycopg adapters."""

    __slots__ = ("_config", "_hub", "_marker_state", "_queue", "_runtime")

    supports_sync = False
    supports_async = True
    backend_name = "notify_queue"

    def __init__(self, config: "PsycopgAsyncConfig", queue: "AsyncTableEventQueue") -> None:
        if resolve_adapter_name(config) not in {"psycopg", "cockroach_psycopg"}:
            msg = "Psycopg hybrid backend requires a Psycopg adapter"
            raise ImproperConfigurationError(msg)
        if not config.is_async:
            msg = "PsycopgAsyncHybridEventsBackend requires an async adapter"
            raise ImproperConfigurationError(msg)
        self._config = config
        self._queue = queue
        self._runtime = config.get_observability_runtime()
        self._marker_state = _MarkerDrainState()
        self._hub: PsycopgAsyncListenerHub | None = None

    async def publish(self, channel: str, payload: "dict[str, Any]", metadata: "dict[str, Any] | None" = None) -> str:
        self._runtime.increment_metric("events.publisher.session")
        event_id = uuid4().hex
        await self._publish_durable(channel, event_id, payload, metadata)
        self._runtime.increment_metric("events.publish.native")
        return event_id

    async def publish_many(self, events: "Sequence[tuple[str, dict[str, Any], dict[str, Any] | None]]") -> list[str]:
        """Persist a batch and publish one compact wakeup marker per channel."""
        if not events:
            return []
        event_ids, records = self._queue._batch_insert_parameters(events)
        marker_counts: dict[str, int] = {}
        for channel, _payload, _metadata in events:
            marker_counts[channel] = marker_counts.get(channel, 0) + 1
        marker_id = uuid4().hex
        markers = [
            {"channel": channel, "payload": to_json({"batch_size": count, "marker_id": marker_id})}
            for channel, count in marker_counts.items()
        ]
        self._runtime.increment_metric("events.publisher.session")
        async with self._config.provide_session() as driver:
            was_autocommit = bool(getattr(driver.connection, "autocommit", False))
            await driver.begin()
            try:
                await driver.execute_many(
                    self._queue._insert_statement, records, statement_config=self._queue._statement_config
                )
                await driver.execute_many("SELECT pg_notify(:channel, :payload)", markers)
                await driver.commit()
            except BaseException:
                await driver.rollback()
                raise
            finally:
                if was_autocommit:
                    await driver.connection.set_autocommit(True)
        self._runtime.increment_metric("events.publisher.statement", 2)
        self._runtime.increment_metric("events.publish.native", len(records))
        return event_ids

    async def subscribe(self, channel: str) -> None:
        await self._ensure_hub().subscribe(channel)

    async def dequeue(self, channel: str, poll_interval: float) -> EventMessage | None:
        if self._marker_state.take(channel):
            return await self._dequeue_hinted(channel)
        hub = self._ensure_hub()
        while True:
            payload = await hub.dequeue(channel, poll_interval)
            if payload is None:
                return await self._dequeue_reconciled(channel)
            self._runtime.increment_metric("events.listener.wakeup")
            parsed_payload = _parse_notify_payload(payload)
            batch_size = _extract_batch_size(parsed_payload)
            is_new, should_drain = self._marker_state.register(channel, _extract_marker_id(parsed_payload), batch_size)
            if is_new and batch_size > 1:
                self._runtime.increment_metric("events.marker.coalesced", batch_size - 1)
            if not should_drain:
                self._runtime.increment_metric("events.marker.duplicate")
                continue
            event_id = _extract_event_id(parsed_payload)
            if event_id is not None:
                event = await self._queue.dequeue_by_event_id(event_id, channel)
                if event is not None:
                    self._runtime.increment_metric("events.marker.drain")
                    _record_dequeue_result(self._runtime, event)
                    return event
            return await self._dequeue_hinted(channel)

    async def ack(self, event_id: str) -> None:
        if await self._queue.ack(event_id):
            self._runtime.increment_metric("events.ack")
        else:
            self._runtime.increment_metric("events.ack.unowned")

    async def nack(self, event_id: str) -> None:
        if await self._queue.nack(event_id):
            self._runtime.increment_metric("events.nack")
        else:
            self._runtime.increment_metric("events.nack.unowned")

    async def shutdown(self) -> None:
        hub = self._hub
        try:
            if hub is not None:
                self._hub = None
                await hub.shutdown()
        finally:
            self._marker_state.reset()

    def _ensure_hub(self) -> PsycopgAsyncListenerHub:
        if self._hub is None:
            self._hub = PsycopgAsyncListenerHub(self._config, self.backend_name)
        return self._hub

    async def _dequeue_hinted(self, channel: str) -> EventMessage | None:
        event = await self._queue.dequeue(channel)
        if event is None:
            self._marker_state.clear(channel)
            self._runtime.increment_metric("events.marker.shortfall")
            return None
        self._runtime.increment_metric("events.marker.drain")
        _record_dequeue_result(self._runtime, event)
        return event

    async def _dequeue_reconciled(self, channel: str) -> EventMessage | None:
        self._runtime.increment_metric("events.poll.fallback")
        event = await self._queue.dequeue(channel)
        if event is None:
            self._runtime.increment_metric("events.listener.timeout")
            return None
        self._marker_state.begin_recovery(channel)
        self._runtime.increment_metric("events.marker.miss")
        _record_dequeue_result(self._runtime, event)
        return event

    async def _publish_durable(
        self, channel: str, event_id: str, payload: "dict[str, Any]", metadata: "dict[str, Any] | None"
    ) -> None:
        now = datetime.now(UTC)
        async with self._config.provide_session() as driver:
            was_autocommit = bool(getattr(driver.connection, "autocommit", False))
            await driver.begin()
            try:
                await driver.execute(
                    SQL(
                        self._queue._insert_statement,
                        {
                            "event_id": event_id,
                            "channel": channel,
                            "payload_json": to_json(payload),
                            "metadata_json": to_json(metadata) if metadata is not None else None,
                            "status": "pending",
                            "available_at": now,
                            "lease_expires_at": None,
                            "attempts": 0,
                            "created_at": now,
                        },
                        statement_config=self._queue._statement_config,
                    )
                )
                await driver.execute(
                    SQL(
                        "SELECT pg_notify(:channel, :payload)",
                        {"channel": channel, "payload": to_json({"event_id": event_id})},
                    )
                )
                await driver.commit()
            except BaseException:
                await driver.rollback()
                raise
            finally:
                if was_autocommit:
                    await driver.connection.set_autocommit(True)


def create_event_backend(
    config: "PsycopgAsyncConfig | PsycopgSyncConfig", backend_name: str, extension_settings: "dict[str, Any]"
) -> (
    PsycopgSyncEventsBackend
    | PsycopgAsyncEventsBackend
    | PsycopgSyncHybridEventsBackend
    | PsycopgAsyncHybridEventsBackend
    | None
):
    """EventChannel factory for the native psycopg backend."""
    if backend_name in {"notify", "notify_queue"}:
        _validate_listener_pool_capacity(config)
    is_async = config.is_async
    match (backend_name, is_async):
        case ("notify", False):
            try:
                return PsycopgSyncEventsBackend(config)  # type: ignore[arg-type]
            except ImproperConfigurationError:
                return None
        case ("notify", True):
            try:
                return PsycopgAsyncEventsBackend(config)  # type: ignore[arg-type]
            except ImproperConfigurationError:
                return None
        case ("notify_queue", False):
            sync_queue = cast(
                "SyncTableEventQueue", build_queue_backend(config, extension_settings, adapter_name="psycopg")
            )
            try:
                return PsycopgSyncHybridEventsBackend(config, sync_queue)  # type: ignore[arg-type]
            except ImproperConfigurationError:
                return None
        case ("notify_queue", True):
            async_queue = cast(
                "AsyncTableEventQueue", build_queue_backend(config, extension_settings, adapter_name="psycopg")
            )
            try:
                return PsycopgAsyncHybridEventsBackend(config, async_queue)  # type: ignore[arg-type]
            except ImproperConfigurationError:
                return None
        case _:
            return None


def _validate_listener_pool_capacity(config: "PsycopgAsyncConfig | PsycopgSyncConfig") -> None:
    max_size = config.connection_config.get("max_size")
    effective_max = max_size if max_size is not None else config.connection_config.get("min_size")
    if effective_max is not None and effective_max < _MIN_LISTENER_POOL_SIZE:
        msg = f"{type(config).__name__} native event listeners require pool max_size >= {_MIN_LISTENER_POOL_SIZE}"
        raise ImproperConfigurationError(msg)


def _parse_notify_payload(payload: "dict[str, Any] | str | None") -> "dict[str, Any] | None":
    if isinstance(payload, dict):
        return payload
    if not payload or not isinstance(payload, str):
        return None
    try:
        raw = from_json(payload)
        return raw if isinstance(raw, dict) else None
    except (TypeError, ValueError):
        return None


def _extract_event_id(payload: "dict[str, Any] | str | None") -> "str | None":
    parsed = payload if isinstance(payload, dict) else _parse_notify_payload(payload)
    if parsed is None:
        return None
    event_id = parsed.get("event_id")
    return event_id if isinstance(event_id, str) else None


def _extract_batch_size(payload: "dict[str, Any] | str | None") -> int:
    parsed = payload if isinstance(payload, dict) else _parse_notify_payload(payload)
    if parsed is None:
        return 0
    batch_size = parsed.get("batch_size")
    return batch_size if isinstance(batch_size, int) else 0


def _extract_marker_id(payload: "dict[str, Any] | str | None") -> "str | None":
    parsed = payload if isinstance(payload, dict) else _parse_notify_payload(payload)
    if parsed is None:
        return None
    marker_id = parsed.get("marker_id", parsed.get("event_id"))
    return marker_id if isinstance(marker_id, str) else None


def _record_dequeue_result(runtime: Any, event: "EventMessage | None") -> None:
    if event is None:
        return
    latency_ms = max(0.0, (datetime.now(UTC) - event.created_at).total_seconds() * 1000)
    runtime.record_metric("events.dequeue.latency_ms", latency_ms)
