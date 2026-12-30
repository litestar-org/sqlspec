"""Shared PostgreSQL event backend bases, marker tracking, and listener hub helpers."""

# pyright: reportPrivateUsage=false

import contextlib
import logging
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Final

from sqlspec.exceptions import ImproperConfigurationError
from sqlspec.extensions.events._payload import decode_notify_payload, encode_notify_payload
from sqlspec.extensions.events._store import dispatch_listener_queues, record_listener_queue_depth
from sqlspec.utils._lock import Lock as _Lock
from sqlspec.utils.logging import log_with_context
from sqlspec.utils.serializers import from_json, to_json
from sqlspec.utils.uuids import uuid4

if TYPE_CHECKING:
    from sqlspec.extensions.events._models import EventMessage
    from sqlspec.extensions.events._queue import AsyncTableEventQueue

__all__ = (
    "MAX_SEEN_MARKERS",
    "MIN_LISTENER_POOL_SIZE",
    "BasePostgresHybridBackend",
    "BasePostgresNotifyBackend",
    "MarkerDrainState",
    "build_batch_markers",
    "close_derived_listener_pool_async",
    "close_derived_listener_pool_sync",
    "dispatch_and_record_queue_depth",
    "extract_batch_size",
    "extract_event_id",
    "extract_marker_id",
    "get_or_create_consumer_queue",
    "parse_notify_payload",
    "record_dequeue_result",
    "register_pool_destroying_hook",
    "validate_listener_pool_capacity",
)

MIN_LISTENER_POOL_SIZE: Final = 2
MAX_SEEN_MARKERS: Final = 1_024


class MarkerDrainState:
    """Bounded per-channel wakeup marker tracker for hybrid LISTEN/NOTIFY queues."""

    __slots__ = ("_lock", "_pending", "_recovering", "_seen")

    def __init__(self, *, thread_safe: bool = False) -> None:
        self._lock: _Lock | None = _Lock() if thread_safe else None
        self._pending: dict[str, int] = {}
        self._recovering: set[str] = set()
        self._seen: dict[tuple[str, str], None] = {}

    def take(self, channel: str) -> bool:
        """Consume one pending wakeup token for ``channel`` if available."""
        lock = self._lock
        if lock is None:
            return self._take_unlocked(channel)
        with lock:
            return self._take_unlocked(channel)

    def register(self, channel: str, marker_id: str | None, batch_size: int) -> tuple[bool, bool]:
        """Record a wakeup marker and report ``(is_new, should_drain)``."""
        lock = self._lock
        if lock is None:
            return self._register_unlocked(channel, marker_id, batch_size)
        with lock:
            return self._register_unlocked(channel, marker_id, batch_size)

    def begin_recovery(self, channel: str) -> None:
        """Enable draining for ``channel`` after a timeout-reconciled hit."""
        lock = self._lock
        if lock is None:
            self._begin_recovery_unlocked(channel)
            return
        with lock:
            self._begin_recovery_unlocked(channel)

    def clear(self, channel: str) -> None:
        """Drop pending tokens and recovery mode for ``channel``."""
        lock = self._lock
        if lock is None:
            self._pending.pop(channel, None)
            self._recovering.discard(channel)
            return
        with lock:
            self._pending.pop(channel, None)
            self._recovering.discard(channel)

    def reset(self) -> None:
        """Reset all tracked channel markers and recovery state."""
        lock = self._lock
        if lock is None:
            self._pending.clear()
            self._recovering.clear()
            self._seen.clear()
            return
        with lock:
            self._pending.clear()
            self._recovering.clear()
            self._seen.clear()

    def _take_unlocked(self, channel: str) -> bool:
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

    def _register_unlocked(self, channel: str, marker_id: str | None, batch_size: int) -> tuple[bool, bool]:
        is_new = marker_id is None or (channel, marker_id) not in self._seen
        if is_new:
            if marker_id is not None:
                if len(self._seen) >= MAX_SEEN_MARKERS:
                    self._seen.pop(next(iter(self._seen)))
                self._seen[(channel, marker_id)] = None
            self._pending[channel] = self._pending.get(channel, 0) + max(batch_size, 1)
        return is_new, self._take_unlocked(channel)

    def _begin_recovery_unlocked(self, channel: str) -> None:
        if channel not in self._recovering and len(self._recovering) >= MAX_SEEN_MARKERS:
            self._recovering.pop()
        self._recovering.add(channel)


class BasePostgresNotifyBackend:
    """Shared async LISTEN/NOTIFY backend lifecycle over adapter-specific hubs and queries."""

    __slots__ = ("_config", "_hub", "_runtime")

    supports_sync = False
    supports_async = True
    backend_name = "notify"

    def __init__(self, config: Any, *, logger: logging.Logger | None = None, adapter_name: str | None = None) -> None:
        self._config = config
        self._runtime = config.get_observability_runtime()
        self._hub: Any | None = None
        if logger is not None and adapter_name is not None:
            log_with_context(
                logger,
                logging.DEBUG,
                "event.listen",
                adapter_name=adapter_name,
                backend_name=self.backend_name,
                mode="async",
                status="backend_ready",
            )

    async def publish(self, channel: str, payload: dict[str, Any], metadata: dict[str, Any] | None = None) -> str:
        """Publish a single notification payload via ``pg_notify``."""
        self._runtime.increment_metric("events.publisher.session")
        event_id = uuid4().hex
        await self._publish_notify(channel, encode_notify_payload(event_id, payload, metadata))
        self._runtime.increment_metric("events.publish.native")
        return event_id

    async def publish_many(self, events: Sequence[tuple[str, dict[str, Any], dict[str, Any] | None]]) -> list[str]:
        """Publish unchanged per-event envelopes through one producer session."""
        if not events:
            return []
        event_ids: list[str] = []
        envelopes: list[tuple[str, str]] = []
        for channel, payload, metadata in events:
            event_id = uuid4().hex
            event_ids.append(event_id)
            envelopes.append((channel, encode_notify_payload(event_id, payload, metadata)))
        self._runtime.increment_metric("events.publisher.session")
        await self._publish_notify_many(envelopes)
        self._runtime.increment_metric("events.publisher.statement")
        self._runtime.increment_metric("events.publish.native", len(envelopes))
        return event_ids

    async def subscribe(self, channel: str) -> None:
        """Activate listener subscription for ``channel``."""
        await self._ensure_hub().subscribe(channel)

    async def dequeue(self, channel: str, poll_interval: float) -> "EventMessage | None":
        """Wait for and decode the next notification on ``channel``."""
        hub = self._ensure_hub()
        payload = await hub.dequeue(channel, poll_interval)
        if payload is None:
            self._runtime.increment_metric("events.listener.timeout")
            return None
        self._runtime.increment_metric("events.listener.wakeup")
        event = decode_notify_payload(channel, payload)
        record_dequeue_result(self._runtime, event)
        return event

    async def ack(self, _event_id: str) -> None:
        """Record acknowledgement metric for native LISTEN/NOTIFY delivery."""
        self._runtime.increment_metric("events.ack")

    async def nack(self, _event_id: str) -> None:
        """Return an event to the queue (no-op for native LISTEN/NOTIFY)."""

    async def shutdown(self) -> None:
        """Shut down the active listener hub if one was created."""
        hub = self._hub
        if hub is not None:
            self._hub = None
            await hub.shutdown()

    def _ensure_hub(self) -> Any:
        if self._hub is None:
            self._hub = self._build_hub()
        return self._hub

    def _build_hub(self) -> Any:
        raise NotImplementedError

    async def _publish_notify(self, channel: str, encoded_payload: str) -> None:
        raise NotImplementedError

    async def _publish_notify_many(self, envelopes: list[tuple[str, str]]) -> None:
        raise NotImplementedError


class BasePostgresHybridBackend:
    """Shared async hybrid durable-queue plus LISTEN/NOTIFY backend lifecycle."""

    __slots__ = ("_config", "_hub", "_marker_state", "_queue", "_runtime")

    supports_sync = False
    supports_async = True
    backend_name = "notify_queue"

    def __init__(
        self,
        config: Any,
        queue: "AsyncTableEventQueue",
        *,
        logger: logging.Logger | None = None,
        adapter_name: str | None = None,
    ) -> None:
        self._config = config
        self._runtime = config.get_observability_runtime()
        self._queue = queue
        self._marker_state = MarkerDrainState()
        self._hub: Any | None = None
        if logger is not None and adapter_name is not None:
            log_with_context(
                logger,
                logging.DEBUG,
                "event.listen",
                adapter_name=adapter_name,
                backend_name=self.backend_name,
                mode="async",
                status="backend_ready",
            )

    async def publish(self, channel: str, payload: dict[str, Any], metadata: dict[str, Any] | None = None) -> str:
        """Persist an event row and emit a compact wakeup notification."""
        self._runtime.increment_metric("events.publisher.session")
        event_id = uuid4().hex
        await self._publish_durable(channel, event_id, payload, metadata)
        self._runtime.increment_metric("events.publish.native")
        return event_id

    async def publish_many(self, events: Sequence[tuple[str, dict[str, Any], dict[str, Any] | None]]) -> list[str]:
        """Persist a batch and publish one compact wakeup marker per channel."""
        if not events:
            return []
        event_ids, records = self._queue._batch_insert_parameters(events)
        markers = build_batch_markers(events)
        self._runtime.increment_metric("events.publisher.session")
        await self._publish_durable_many(records, markers)
        self._runtime.increment_metric("events.publisher.statement", 2)
        self._runtime.increment_metric("events.publish.native", len(records))
        return event_ids

    async def subscribe(self, channel: str) -> None:
        """Activate listener subscription for ``channel``."""
        await self._ensure_hub().subscribe(channel)

    async def dequeue(self, channel: str, poll_interval: float) -> "EventMessage | None":
        """Drain hinted queue entries or wait for the next notification wakeup."""
        if self._marker_state.take(channel):
            return await self._dequeue_hinted(channel)
        hub = self._ensure_hub()
        while True:
            payload = await hub.dequeue(channel, poll_interval)
            if payload is None:
                return await self._dequeue_reconciled(channel)
            self._runtime.increment_metric("events.listener.wakeup")
            parsed_payload = parse_notify_payload(payload)
            batch_size = extract_batch_size(parsed_payload)
            is_new, should_drain = self._marker_state.register(channel, extract_marker_id(parsed_payload), batch_size)
            if is_new and batch_size > 1:
                self._runtime.increment_metric("events.marker.coalesced", batch_size - 1)
            if not should_drain:
                self._runtime.increment_metric("events.marker.duplicate")
                continue
            event_id = extract_event_id(parsed_payload)
            if event_id is not None:
                event = await self._queue.dequeue_by_event_id(event_id, channel)
                if event is not None:
                    self._runtime.increment_metric("events.marker.drain")
                    record_dequeue_result(self._runtime, event)
                    return event
            return await self._dequeue_hinted(channel)

    async def ack(self, event_id: str) -> None:
        """Acknowledge a leased queue event through the backing table queue."""
        await self._queue.ack(event_id)

    async def nack(self, event_id: str) -> None:
        """Return a leased queue event through the backing table queue."""
        await self._queue.nack(event_id)

    async def shutdown(self) -> None:
        """Shut down the listener hub and clear tracked wakeup markers."""
        hub = self._hub
        try:
            if hub is not None:
                self._hub = None
                await hub.shutdown()
        finally:
            self._marker_state.reset()

    def _ensure_hub(self) -> Any:
        if self._hub is None:
            self._hub = self._build_hub()
        return self._hub

    def _build_hub(self) -> Any:
        raise NotImplementedError

    async def _publish_durable(
        self, channel: str, event_id: str, payload: dict[str, Any], metadata: dict[str, Any] | None
    ) -> None:
        raise NotImplementedError

    async def _publish_durable_many(self, records: list[Any], markers: list[tuple[str, str]]) -> None:
        raise NotImplementedError

    async def _dequeue_hinted(self, channel: str) -> "EventMessage | None":
        event = await self._queue.dequeue(channel)
        if event is None:
            self._marker_state.clear(channel)
            self._runtime.increment_metric("events.marker.shortfall")
            return None
        self._runtime.increment_metric("events.marker.drain")
        record_dequeue_result(self._runtime, event)
        return event

    async def _dequeue_reconciled(self, channel: str) -> "EventMessage | None":
        self._runtime.increment_metric("events.poll.fallback")
        event = await self._queue.dequeue(channel)
        if event is None:
            self._runtime.increment_metric("events.listener.timeout")
            return None
        self._marker_state.begin_recovery(channel)
        self._runtime.increment_metric("events.marker.miss")
        record_dequeue_result(self._runtime, event)
        return event


def build_batch_markers(events: Sequence[tuple[str, dict[str, Any], dict[str, Any] | None]]) -> list[tuple[str, str]]:
    """Build one compact JSON wakeup marker per distinct channel in ``events``."""
    marker_counts: dict[str, int] = {}
    for channel, _payload, _metadata in events:
        marker_counts[channel] = marker_counts.get(channel, 0) + 1
    marker_id = uuid4().hex
    return [
        (channel, to_json({"batch_size": count, "marker_id": marker_id})) for channel, count in marker_counts.items()
    ]


def validate_listener_pool_capacity(config: Any, *, pool_size_key: str, fallback_key: str | None = None) -> None:
    """Validate that pool capacity supports a dedicated listener connection unless ``direct_dsn`` is set."""
    raw_features = config.driver_features
    driver_features = raw_features if isinstance(raw_features, dict) else {}
    if driver_features.get("direct_dsn"):
        return
    max_size = config.connection_config.get(pool_size_key)
    effective_max = (
        max_size if max_size is not None or fallback_key is None else config.connection_config.get(fallback_key)
    )
    if effective_max is not None and effective_max < MIN_LISTENER_POOL_SIZE:
        msg = f"{type(config).__name__} native event listeners require pool {pool_size_key} >= {MIN_LISTENER_POOL_SIZE}"
        raise ImproperConfigurationError(msg)


def parse_notify_payload(payload: dict[str, Any] | str | None) -> dict[str, Any] | None:
    """Parse a JSON notification payload dictionary, returning ``None`` on malformed input."""
    if isinstance(payload, dict):
        return payload
    if not payload or not isinstance(payload, str):
        return None
    try:
        raw = from_json(payload)
        return raw if isinstance(raw, dict) else None
    except (TypeError, ValueError):
        return None


def extract_event_id(payload: dict[str, Any] | str | None) -> str | None:
    """Extract the string ``event_id`` field from a notification payload."""
    parsed = payload if isinstance(payload, dict) else parse_notify_payload(payload)
    if parsed is None:
        return None
    event_id = parsed.get("event_id")
    return event_id if isinstance(event_id, str) else None


def extract_batch_size(payload: dict[str, Any] | str | None) -> int:
    """Extract the integer ``batch_size`` field from a notification payload."""
    parsed = payload if isinstance(payload, dict) else parse_notify_payload(payload)
    if parsed is None:
        return 0
    batch_size = parsed.get("batch_size")
    return batch_size if isinstance(batch_size, int) else 0


def extract_marker_id(payload: dict[str, Any] | str | None) -> str | None:
    """Extract the string ``marker_id`` (falling back to ``event_id``) from a notification payload."""
    parsed = payload if isinstance(payload, dict) else parse_notify_payload(payload)
    if parsed is None:
        return None
    marker_id = parsed.get("marker_id", parsed.get("event_id"))
    return marker_id if isinstance(marker_id, str) else None


def record_dequeue_result(runtime: Any, event: "EventMessage | None") -> None:
    """Record dequeue latency metric for a delivered event message."""
    if event is None:
        return
    latency_ms = max(0.0, (datetime.now(UTC) - event.created_at).total_seconds() * 1000)
    runtime.record_metric("events.dequeue.latency_ms", latency_ms)


def get_or_create_consumer_queue(
    queue_groups: Mapping[str, Any],
    channel: str,
    owner: Any,
    *,
    capacity: int | None,
    queue_factory: Callable[[int], Any],
) -> Any | None:
    """Return the existing queue for ``(channel, owner)`` or create and store a new one."""
    queues = queue_groups.get(channel)
    if queues is None:
        return None
    queue = queues.get(owner)
    if queue is None:
        queue = queue_factory(capacity or 0)
        queues[owner] = queue
    return queue


def dispatch_and_record_queue_depth(
    config: Any,
    queue_groups: Mapping[str, Any],
    channel: str,
    payload: str,
    *,
    capacity: int | None,
    empty_error: type[Exception],
) -> None:
    """Fan out ``payload`` to every consumer queue on ``channel`` and record total queue depth."""
    queues = queue_groups.get(channel)
    if queues is None:
        return
    dispatch_listener_queues(config, list(queues.values()), payload, capacity=capacity, empty_error=empty_error)
    record_listener_queue_depth(config, list(queue_groups.values()))


async def close_derived_listener_pool_async(listener_config: Any, primary_config: Any) -> None:
    """Close an async pool owned by a derived ``direct_dsn`` listener configuration."""
    if (
        listener_config is not None
        and listener_config is not primary_config
        and callable(getattr(listener_config, "close_pool", None))
    ):
        with contextlib.suppress(Exception):
            await listener_config.close_pool()


def close_derived_listener_pool_sync(listener_config: Any, primary_config: Any) -> None:
    """Close a sync pool owned by a derived ``direct_dsn`` listener configuration."""
    if (
        listener_config is not None
        and listener_config is not primary_config
        and callable(getattr(listener_config, "close_pool", None))
    ):
        with contextlib.suppress(Exception):
            listener_config.close_pool()


def register_pool_destroying_hook(config: Any, callback: Callable[[dict[str, Any]], Any], *, registered: bool) -> bool:
    """Register ``on_pool_destroying`` once on ``config``'s observability runtime."""
    if registered:
        return True
    runtime = config.get_observability_runtime()
    runtime.register_lifecycle_hook("on_pool_destroying", callback)
    return True
