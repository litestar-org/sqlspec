"""Litestar channels backend backed by SQLSpec's EventChannel."""

import asyncio
import hashlib
import inspect
import re
from typing import TYPE_CHECKING, Any, Final

from litestar.channels.backends.base import ChannelsBackend

from sqlspec.extensions.events import MAX_NOTIFY_BYTES, measure_notify_payload
from sqlspec.extensions.events._buffer import enqueue_with_capacity, validate_queue_capacity
from sqlspec.utils.logging import get_logger

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Iterable, Sequence

    from sqlspec.extensions.events import AsyncEventChannel

try:
    from librt.base64 import b64decode as _b64decode
    from librt.base64 import b64encode as _b64encode
except ImportError:
    from base64 import b64decode as _b64decode
    from base64 import b64encode as _b64encode

__all__ = ("SQLSpecChannelsBackend",)

logger: Final = get_logger("sqlspec.extensions.litestar.channels")

_IDENTIFIER_PATTERN: Final = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_MAX_CHANNEL_CACHE_SIZE: Final = 1024


class SQLSpecChannelsBackend(ChannelsBackend):
    """A Litestar Channels backend implemented on top of SQLSpec's EventChannel.

    This backend allows Litestar's ChannelsPlugin to use a SQLSpec database as the
    broker. Under the hood it relies on SQLSpec's events extension, which can be
    configured to use a durable table queue or native adapter backends.
    """

    def __init__(
        self,
        event_channel: "AsyncEventChannel",
        *,
        channel_prefix: str = "litestar",
        poll_interval: float = 0.2,
        output_queue_capacity: int | None = None,
    ) -> None:
        if not _IDENTIFIER_PATTERN.fullmatch(channel_prefix):
            msg = f"channel_prefix must be a valid identifier, got: {channel_prefix!r}"
            raise ValueError(msg)
        if poll_interval <= 0:
            msg = "poll_interval must be greater than zero"
            raise ValueError(msg)
        self._output_queue_capacity = validate_queue_capacity(
            output_queue_capacity, name="output_queue_capacity", error_type=ValueError
        )
        self._event_channel = event_channel
        self._channel_prefix = channel_prefix
        self._poll_interval = poll_interval
        self._output_queue: asyncio.Queue[tuple[str, bytes]] | None = None
        self._dropped_message_count = 0
        self._shutdown = asyncio.Event()
        self._tasks: dict[str, asyncio.Task[None]] = {}
        self._ready_states: dict[str, _ChannelReadyState] = {}
        self._to_db_channel: dict[str, str] = {}

    @property
    def output_queue_depth(self) -> int:
        """Return the number of buffered channel messages."""
        return self._output_queue.qsize() if self._output_queue is not None else 0

    @property
    def dropped_message_count(self) -> int:
        """Return the cumulative number of messages dropped due to overflow."""
        return self._dropped_message_count

    @property
    def notify_budget(self) -> "int | None":
        """Return the NOTIFY byte budget, or None when the event backend has no payload limit.

        Only the ``notify`` backend carries each payload inside a PostgreSQL
        notification; every other backend kind returns None.
        """
        return MAX_NOTIFY_BYTES if self._event_channel.backend_name == "notify" else None

    async def on_startup(self) -> None:
        self._shutdown.clear()
        if self._output_queue is None:
            self._output_queue = asyncio.Queue()

    async def on_shutdown(self) -> None:
        self._shutdown.set()
        for state in self._ready_states.values():
            state.ready.set()
        self._ready_states.clear()
        tasks = list(self._tasks.values())
        self._tasks.clear()
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._to_db_channel.clear()
        self._output_queue = None
        await self._event_channel.shutdown()

    def measure(self, data: bytes) -> int:
        """Return the encoded size of the PostgreSQL ``notify`` envelope that wraps ``data``.

        Args:
            data: Channel payload to measure.

        Returns:
            The UTF-8 byte size of the ``notify`` envelope carrying the base64-wrapped ``data``.
        """
        return measure_notify_payload(self._wrap_payload(data), None)

    def fits(self, data: bytes) -> bool:
        """Return whether ``data`` fits the event backend's payload budget.

        Args:
            data: Channel payload to check.

        Returns:
            True when the backend has no payload budget or the encoded envelope is within it.
        """
        budget = self.notify_budget
        return budget is None or self.measure(data) <= budget

    def metrics_snapshot(self) -> "dict[str, float]":
        """Return configuration metrics merged with this backend instance's queue counters.

        Returns:
            Every observability metric recorded for the event channel's database
            configuration, plus this backend's ``channels.output_queue_depth`` and
            ``channels.dropped_message_count``.
        """
        snapshot = self._event_channel.metrics_snapshot()
        snapshot["channels.output_queue_depth"] = float(self.output_queue_depth)
        snapshot["channels.dropped_message_count"] = float(self._dropped_message_count)
        return snapshot

    async def publish(self, data: bytes, channels: "Iterable[str]") -> None:
        await self.publish_many((data,), channels)

    async def publish_many(self, data: "Sequence[bytes]", channels: "Iterable[str]") -> None:
        """Publish independent payloads through one event-channel batch.

        Args:
            data: Ordered payloads to publish.
            channels: Litestar channel names that receive each payload.
        """
        db_channels = [self._db_channel_name(channel) for channel in channels]
        events = [(db_channel, self._wrap_payload(payload), None) for payload in data for db_channel in db_channels]
        await self._event_channel.publish_many(events)

    async def subscribe(self, channels: "Iterable[str]") -> None:
        pending: list[_ChannelReadyState] = []
        for channel in channels:
            if channel in self._tasks:
                existing = self._ready_states.get(channel)
                if existing is not None and not existing.ready.is_set():
                    pending.append(existing)
                continue
            db_channel = self._db_channel_name(channel)
            state = _ChannelReadyState()
            self._ready_states[channel] = state
            task = asyncio.create_task(self._stream_channel(channel, db_channel, state))
            if not task.done():
                self._tasks[channel] = task
            else:
                self._ready_states.pop(channel, None)
            pending.append(state)
        if pending:
            await asyncio.gather(*(state.ready.wait() for state in pending))
            for state in pending:
                if state.error is not None:
                    self._cleanup_channel_mappings()
                    raise state.error

    async def unsubscribe(self, channels: "Iterable[str]") -> None:
        cancelled: list[asyncio.Task[None]] = []
        for channel in channels:
            state = self._ready_states.pop(channel, None)
            if state is not None:
                state.ready.set()
            task = self._tasks.pop(channel, None)
            if task is None:
                continue
            task.cancel()
            cancelled.append(task)
        if cancelled:
            await asyncio.gather(*cancelled, return_exceptions=True)
        self._cleanup_channel_mappings()

    def stream_events(self) -> "AsyncGenerator[tuple[str, bytes], None]":
        return self._event_generator()

    async def get_history(self, channel: str, limit: int | None = None) -> list[bytes]:
        """Return history entries for a channel.

        SQLSpec's event queue is primarily designed for durable delivery, not
        for history replay. For now, this backend does not expose history.
        """

        return []

    def _cleanup_channel_mappings(self) -> None:
        active = set(self._tasks)
        removed = [name for name in self._to_db_channel if name not in active]
        for name in removed:
            self._to_db_channel.pop(name, None)

    async def _event_generator(self) -> "AsyncGenerator[tuple[str, bytes], None]":
        if self._output_queue is None:
            msg = "SQLSpecChannelsBackend not started - call ChannelsPlugin.on_startup() first"
            raise RuntimeError(msg)
        queue = self._output_queue
        while True:
            item = await queue.get()
            yield item

    def _db_channel_name(self, channel: str) -> str:
        existing = self._to_db_channel.get(channel)
        if existing:
            return existing
        digest = hashlib.sha256(channel.encode("utf-8")).hexdigest()[:24]
        db_channel = f"{self._channel_prefix}_{digest}"
        if len(self._to_db_channel) >= _MAX_CHANNEL_CACHE_SIZE:
            evict_key = next((key for key in self._to_db_channel if key not in self._tasks), None)
            if evict_key is not None:
                self._to_db_channel.pop(evict_key, None)
        if channel in self._tasks or len(self._to_db_channel) < _MAX_CHANNEL_CACHE_SIZE:
            self._to_db_channel[channel] = db_channel
        return db_channel

    async def _stream_channel(
        self, channel: str, db_channel: str, ready_state: "_ChannelReadyState | None" = None
    ) -> None:
        try:
            subscribe_fn = getattr(self._event_channel, "subscribe", None)
            if callable(subscribe_fn):
                try:
                    subscribe_result = subscribe_fn(db_channel)
                    if inspect.isawaitable(subscribe_result):
                        await subscribe_result
                except Exception as error:
                    if ready_state is not None:
                        ready_state.error = error
                        ready_state.ready.set()
                        return
                    raise
            if ready_state is not None:
                ready_state.ready.set()
            if self._shutdown.is_set():
                return
            async for message in self._event_channel.iter_events(db_channel, poll_interval=self._poll_interval):
                if self._shutdown.is_set():
                    return
                payload = message.payload
                decoded = self._decode_payload(payload)
                if decoded is None:
                    logger.warning("litestar channel %s dropped malformed payload: %r", channel, payload)
                    await self._event_channel.ack(message.event_id)
                    continue
                output_queue = self._require_output_queue()
                if enqueue_with_capacity(
                    output_queue, (channel, decoded), self._output_queue_capacity, empty_error=asyncio.QueueEmpty
                ):
                    self._dropped_message_count += 1
                await self._event_channel.ack(message.event_id)
        except asyncio.CancelledError:
            raise
        except Exception as error:  # pragma: no cover
            logger.warning("litestar channel %s stream worker error: %s", channel, error)
        finally:
            if ready_state is not None and not ready_state.ready.is_set():
                ready_state.ready.set()
            current_task = asyncio.current_task()
            if self._tasks.get(channel) is current_task:
                self._tasks.pop(channel, None)
                self._ready_states.pop(channel, None)

    def _require_output_queue(self) -> asyncio.Queue[tuple[str, bytes]]:
        """Return the initialized output queue or raise if the stream is not started."""
        output_queue = self._output_queue
        if output_queue is None:
            msg = "SQLSpecChannelsBackend output queue is not initialized"
            raise RuntimeError(msg)
        return output_queue

    @staticmethod
    def _wrap_payload(data: bytes) -> "dict[str, Any]":
        """Return the event payload that carries ``data`` as base64 text."""
        raw = data if type(data) is bytes else bytes(data)
        return {"data_b64": _b64encode(raw).decode("ascii")}

    @staticmethod
    def _decode_payload(payload: Any) -> bytes | None:
        if not isinstance(payload, dict):
            return None
        encoded = payload.get("data_b64")
        if not isinstance(encoded, str):
            return None
        try:
            return _b64decode(encoded.encode("ascii"))
        except (ValueError, UnicodeEncodeError):
            return None


class _ChannelReadyState:
    __slots__ = ("error", "ready")

    def __init__(self) -> None:
        self.ready = asyncio.Event()
        self.error: BaseException | None = None
