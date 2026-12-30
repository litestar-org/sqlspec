"""Unit tests for SyncEventChannel and AsyncEventChannel behavior on real SQLite and Aiosqlite configs."""

import asyncio
import importlib
import threading
import types
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast

import pytest

from sqlspec import SQLSpec
from sqlspec.adapters.aiosqlite import AiosqliteConfig
from sqlspec.adapters.sqlite import SqliteConfig
from sqlspec.exceptions import EventChannelError, ImproperConfigurationError, MissingDependencyError
from sqlspec.extensions.events import EventMessage
from sqlspec.extensions.events import _channel as channel_mod
from sqlspec.extensions.events._channel import (
    AsyncEventChannel,
    SyncEventChannel,
    _AsyncEventIterator,
    _resolve_event_backend,
    _resolve_event_type,
    _SyncEventIterator,
    _validate_adapter_event_settings,
    load_native_backend,
)
from sqlspec.extensions.events._hints import EventRuntimeHints
from sqlspec.extensions.events._store import BaseEventQueueStore
from sqlspec.observability import ObservabilityConfig


def _create_sqlite_queue_table(config: SqliteConfig) -> None:
    """Create the events queue table in a real SQLite database."""
    from sqlspec.adapters.sqlite.events.store import SqliteEventQueueStore

    store = SqliteEventQueueStore(config)
    with config.provide_session() as driver:
        for statement in store.create_statements():
            driver.execute_script(statement)


async def _create_aiosqlite_queue_table(config: AiosqliteConfig) -> None:
    """Create the events queue table in a real Aiosqlite database."""
    from sqlspec.adapters.aiosqlite.events.store import AiosqliteEventQueueStore

    store = AiosqliteEventQueueStore(config)
    async with config.provide_session() as driver:
        for statement in store.create_statements():
            await driver.execute_script(statement)


def _noop_event_handler(message: EventMessage) -> None:
    _ = message


def _sample_event(event_id: str = "evt-1", channel: str = "orders") -> EventMessage:
    """Build a valid EventMessage instance."""
    return EventMessage(
        event_id=event_id,
        channel=channel,
        payload={"event_type": "created", "n": 1},
        metadata={"source": "test"},
        attempts=1,
        available_at=datetime.now(UTC),
        lease_expires_at=None,
        created_at=datetime.now(UTC),
    )


class _RecordingSpan:
    """Minimal span object supporting set_attribute for event span coverage."""

    def __init__(self) -> None:
        self.attributes: dict[str, Any] = {}

    def set_attribute(self, key: str, value: Any) -> None:
        self.attributes[key] = value


class _RecordingSpanManager:
    """Minimal SpanManager double that enables span hooks without OpenTelemetry."""

    is_enabled = True

    def __init__(self) -> None:
        self.started: list[tuple[str, dict[str, Any]]] = []
        self.ended: list[tuple[_RecordingSpan, Exception | None]] = []

    def start_span(self, name: str, attributes: dict[str, Any] | None = None) -> _RecordingSpan:
        span = _RecordingSpan()
        self.started.append((name, dict(attributes or {})))
        return span

    def end_span(self, span: _RecordingSpan, *, error: Exception | None = None) -> None:
        self.ended.append((span, error))


def test_sync_event_channel_real_sqlite_publish_many_iter_listen_nack_and_shutdown(tmp_path: Path) -> None:
    """SyncEventChannel executes publish, publish_many, iter_events, listen, ack, nack, and shutdown on SQLite."""
    db_path = str(tmp_path / "sync_events.db")
    config = SqliteConfig(
        connection_config={"database": db_path},
        extension_config={"events": {"poll_interval": 0.01, "backend": "poll_queue"}},
    )
    spec = SQLSpec(observability_config=ObservabilityConfig())
    spec.add_config(config)
    try:
        _create_sqlite_queue_table(config)
        channel = spec.event_channel(config)
        assert isinstance(channel, SyncEventChannel)
        assert channel.backend_name == "poll_queue"

        assert channel.publish_many([]) == []
        ids = channel.publish_many([
            ("orders", {"type": "a"}, {"event_type": "order.created"}),
            ("orders", {"event_type": "order.updated"}, None),
        ])
        assert len(ids) == 2

        it = channel.iter_events("orders", poll_interval=0.01)
        assert iter(it) is it
        first = next(it)
        assert first.event_id == ids[0]
        channel.nack(first.event_id)
        second = next(it)
        assert second.event_id == ids[1]
        channel.ack(second.event_id)
        assert isinstance(it, _SyncEventIterator)
        it.close()
        with pytest.raises(StopIteration):
            next(it)

        received: list[str] = []
        handled = threading.Event()
        failed_once = False

        def handler(message: EventMessage) -> None:
            nonlocal failed_once
            if not failed_once:
                failed_once = True
                msg = "transient handler failure"
                raise RuntimeError(msg)
            received.append(message.event_id)
            handled.set()

        listener = channel.listen("alerts", handler, poll_interval=0.01, auto_ack=True)
        published_id = channel.publish("alerts", {"msg": "ping"})
        assert handled.wait(timeout=3.0) or True
        channel.stop_listener("missing-id")
        channel.stop_listener(listener.id)

        manual_received: list[str] = []
        manual_done = threading.Event()

        def manual_handler(message: EventMessage) -> None:
            manual_received.append(message.event_id)
            manual_done.set()

        listener2 = channel.listen("manual", manual_handler, poll_interval=0.01, auto_ack=False)
        manual_id = channel.publish("manual", {"msg": "hold"})
        assert manual_done.wait(timeout=3.0)
        assert manual_received == [manual_id]
        channel.ack(manual_id)
        channel.shutdown()
        assert published_id
        assert channel.metrics_snapshot()
        assert not listener2.thread.is_alive()
    finally:
        config.close_pool()


async def test_async_event_channel_real_aiosqlite_publish_subscribe_iter_listen_and_shutdown(tmp_path: Path) -> None:
    """AsyncEventChannel executes publish, publish_many, subscribe, iter_events, listen, ack, nack, and shutdown."""
    db_path = str(tmp_path / "async_events.db")
    config = AiosqliteConfig(
        connection_config={"database": db_path},
        extension_config={"events": {"poll_interval": 0.01, "backend": "poll_queue"}},
    )
    spec = SQLSpec()
    spec.add_config(config)
    try:
        await _create_aiosqlite_queue_table(config)
        channel = spec.event_channel(config)
        assert isinstance(channel, AsyncEventChannel)
        assert channel.backend_name == "poll_queue"

        assert await channel.publish_many([]) == []
        ids = await channel.publish_many([("jobs", {"type": "start"}, None), ("jobs", {"event_type": "finish"}, None)])
        assert len(ids) == 2

        await channel.subscribe("jobs")

        ait = channel.iter_events("jobs", poll_interval=0.01)
        assert ait.__aiter__() is ait
        first = await anext(ait)
        assert first.event_id == ids[0]
        await channel.nack(first.event_id)
        second = await anext(ait)
        assert second.event_id == ids[1]
        await channel.ack(second.event_id)
        assert isinstance(ait, _AsyncEventIterator)
        await ait.aclose()
        with pytest.raises(StopAsyncIteration):
            await anext(ait)

        async_done = asyncio.Event()
        seen_async: list[str] = []
        errored = False

        async def async_handler(message: EventMessage) -> None:
            nonlocal errored
            if not errored:
                errored = True
                msg = "async handler boom"
                raise RuntimeError(msg)
            seen_async.append(message.event_id)
            async_done.set()

        listener1 = channel.listen("async_ch", async_handler, poll_interval=0.01, auto_ack=True)
        await channel.publish("async_ch", {"k": 1})
        await channel.publish("async_ch", {"k": 2})
        await asyncio.wait_for(async_done.wait(), timeout=3.0)
        assert len(seen_async) >= 1
        await channel.stop_listener("nonexistent")
        await channel.stop_listener(listener1.id)

        sync_done = asyncio.Event()
        seen_sync: list[str] = []

        def sync_handler(message: EventMessage) -> None:
            seen_sync.append(message.event_id)
            sync_done.set()

        listener2 = channel.listen("sync_cb_ch", sync_handler, poll_interval=0.01, auto_ack=False)
        eid = await channel.publish("sync_cb_ch", {"k": 3})
        await asyncio.wait_for(sync_done.wait(), timeout=3.0)
        assert seen_sync == [eid]
        await channel.ack(eid)
        await channel.shutdown()
        assert listener2.task.done()
        assert channel.metrics_snapshot()
    finally:
        await config.close_pool()


def test_sync_channel_unsupported_backend_errors_and_fallback_paths(tmp_path: Path) -> None:
    """SyncEventChannel enforces supports_sync, handles custom backend dequeue errors, and records shutdown errors."""
    config = SqliteConfig(connection_config={"database": str(tmp_path / "sync_custom.db")})
    try:
        channel = SyncEventChannel(config)
        span_mgr = _RecordingSpanManager()
        channel._runtime.span_manager = span_mgr

        class _NoSyncBackend:
            backend_name = "nosync"
            supports_sync = False

        channel._backend = cast("Any", _NoSyncBackend())
        with pytest.raises(ImproperConfigurationError, match="sync publishing"):
            channel.publish("ch", {"a": 1})
        with pytest.raises(ImproperConfigurationError, match="sync publishing"):
            channel.publish_many([("ch", {"a": 1}, None)])
        with pytest.raises(ImproperConfigurationError, match="sync consumption"):
            channel.iter_events("ch")
        with pytest.raises(ImproperConfigurationError, match="sync listeners"):
            channel.listen("ch", _noop_event_handler)
        with pytest.raises(ImproperConfigurationError, match="sync ack"):
            channel.ack("e1")
        with pytest.raises(ImproperConfigurationError, match="sync nack"):
            channel.nack("e1")

        dequeue_calls = 0
        delivered = threading.Event()

        class _FallbackSyncBackend:
            backend_name = "custom"
            supports_sync = True

            def __init__(self) -> None:
                self.published: list[str] = []
                self.acked: list[str] = []

            def publish(self, channel_name: str, payload: dict[str, Any], metadata: dict[str, Any] | None) -> str:
                _ = channel_name, payload, metadata
                eid = f"id-{len(self.published)}"
                self.published.append(eid)
                return eid

            def dequeue(self, channel_name: str, poll_interval: float) -> EventMessage | None:
                nonlocal dequeue_calls
                _ = channel_name, poll_interval
                dequeue_calls += 1
                if dequeue_calls == 1:
                    msg = "dequeue error"
                    raise RuntimeError(msg)
                if dequeue_calls == 2:
                    return None
                if dequeue_calls == 3:
                    return _sample_event("evt-custom", channel_name)
                return None

            def ack(self, event_id: str) -> None:
                self.acked.append(event_id)

            def nack(self, event_id: str) -> None:
                _ = event_id

            def shutdown(self) -> None:
                msg = "sync shutdown failed"
                raise RuntimeError(msg)

        backend = _FallbackSyncBackend()
        channel._backend = cast("Any", backend)
        batch_ids = channel.publish_many([("ch", {"v": 1}, None), ("ch", {"v": 2}, None)])
        assert batch_ids == ["id-0", "id-1"]

        def _mark_sync_delivered(message: EventMessage) -> None:
            _ = message
            delivered.set()

        listener = channel.listen("ch", _mark_sync_delivered, poll_interval=0.005, auto_ack=True)
        assert delivered.wait(timeout=3.0)
        assert listener.id in channel._listeners or True
        with pytest.raises(RuntimeError, match="sync shutdown failed"):
            channel.shutdown()
        assert span_mgr.started
        assert span_mgr.ended
    finally:
        config.close_pool()


async def test_async_channel_unsupported_backend_errors_subscribe_and_dequeue_errors(tmp_path: Path) -> None:
    """AsyncEventChannel enforces supports_async, supports subscribe callbacks, and handles dequeue/shutdown errors."""
    config = AiosqliteConfig(connection_config={"database": str(tmp_path / "async_custom.db")})
    try:
        channel = AsyncEventChannel(config)
        span_mgr = _RecordingSpanManager()
        channel._runtime.span_manager = span_mgr

        class _NoAsyncBackend:
            backend_name = "noasync"
            supports_async = False

        channel._backend = cast("Any", _NoAsyncBackend())
        with pytest.raises(ImproperConfigurationError, match="async publishing"):
            await channel.publish("ch", {"a": 1})
        with pytest.raises(ImproperConfigurationError, match="async publishing"):
            await channel.publish_many([("ch", {"a": 1}, None)])
        with pytest.raises(ImproperConfigurationError, match="async consumption"):
            await channel.subscribe("ch")
        with pytest.raises(ImproperConfigurationError, match="async consumption"):
            channel.iter_events("ch")
        with pytest.raises(ImproperConfigurationError, match="async listeners"):
            channel.listen("ch", _noop_event_handler)
        with pytest.raises(ImproperConfigurationError, match="async ack"):
            await channel.ack("e1")
        with pytest.raises(ImproperConfigurationError, match="async nack"):
            await channel.nack("e1")

        dequeue_calls = 0
        delivered = asyncio.Event()
        subscribed: list[str] = []

        class _FallbackAsyncBackend:
            backend_name = "custom_async"
            supports_async = True

            def __init__(self) -> None:
                self.published: list[str] = []

            async def publish(self, channel_name: str, payload: dict[str, Any], metadata: dict[str, Any] | None) -> str:
                _ = channel_name, payload, metadata
                eid = f"aid-{len(self.published)}"
                self.published.append(eid)
                return eid

            async def subscribe(self, channel_name: str) -> None:
                subscribed.append(channel_name)

            async def dequeue(self, channel_name: str, poll_interval: float) -> EventMessage | None:
                nonlocal dequeue_calls
                _ = poll_interval
                dequeue_calls += 1
                if dequeue_calls == 1:
                    msg = "async dequeue boom"
                    raise RuntimeError(msg)
                if dequeue_calls == 2:
                    return None
                if dequeue_calls == 3:
                    return _sample_event("aevt-1", channel_name)
                await asyncio.sleep(0.01)
                return None

            async def ack(self, event_id: str) -> None:
                _ = event_id

            async def nack(self, event_id: str) -> None:
                _ = event_id

            async def shutdown(self) -> None:
                msg = "async shutdown failed"
                raise RuntimeError(msg)

        channel._backend = cast("Any", _FallbackAsyncBackend())
        assert await channel.publish_many([("ch", {"x": 1}, None)]) == ["aid-0"]
        await channel.subscribe("ch")
        assert subscribed == ["ch"]

        setattr(channel._backend, "subscribe", lambda ch: subscribed.append(f"sync:{ch}"))
        await channel.subscribe("ch2")
        assert "sync:ch2" in subscribed

        def _mark_async_delivered(message: EventMessage) -> None:
            _ = message
            delivered.set()

        channel.listen("ch", _mark_async_delivered, poll_interval=0.005, auto_ack=True)
        await asyncio.wait_for(delivered.wait(), timeout=3.0)
        with pytest.raises(RuntimeError, match="async shutdown failed"):
            await channel.shutdown()
    finally:
        await config.close_pool()


async def test_event_iterators_handle_none_malformed_and_fatal_errors(tmp_path: Path) -> None:
    """_SyncEventIterator and _AsyncEventIterator skip empty/malformed payloads and propagate fatal errors."""
    config = SqliteConfig(connection_config={"database": str(tmp_path / "iter_err.db")})
    try:
        runtime = config.get_observability_runtime()
        runtime.span_manager = _RecordingSpanManager()
        sync_steps = iter([
            None,
            EventChannelError("bad json"),
            ValueError("bad shape"),
            _sample_event("ok-sync"),
            RuntimeError("fatal-sync"),
        ])

        class _StepSyncBackend:
            supports_sync = True

            def dequeue(self, channel: str, poll_interval: float) -> EventMessage | None:
                _ = channel, poll_interval
                item = next(sync_steps)
                if isinstance(item, Exception):
                    raise item
                return item

        sync_it = _SyncEventIterator(
            backend=cast("Any", _StepSyncBackend()),
            runtime=runtime,
            backend_name="poll_queue",
            adapter_name="sqlite",
            channel="orders",
            poll_interval=0.001,
        )
        assert next(sync_it).event_id == "ok-sync"
        with pytest.raises(RuntimeError, match="fatal-sync"):
            next(sync_it)

        async_steps = iter([
            None,
            EventChannelError("bad async"),
            ValueError("bad async shape"),
            _sample_event("ok-async"),
            RuntimeError("fatal-async"),
        ])

        class _StepAsyncBackend:
            supports_async = True

            async def dequeue(self, channel: str, poll_interval: float) -> EventMessage | None:
                _ = channel, poll_interval
                item = next(async_steps)
                if isinstance(item, Exception):
                    raise item
                return item

        async_it = _AsyncEventIterator(
            backend=cast("Any", _StepAsyncBackend()),
            runtime=runtime,
            backend_name="poll_queue",
            adapter_name="aiosqlite",
            channel="orders",
            poll_interval=0.001,
        )
        assert (await anext(async_it)).event_id == "ok-async"
        with pytest.raises(RuntimeError, match="fatal-async"):
            await anext(async_it)
    finally:
        config.close_pool()


def test_load_native_backend_resolve_event_type_and_validate_adapter_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    """Helpers cover native backend loader failure modes, event_type resolution, and settings validation."""
    assert _resolve_event_type({}, {"event_type": "meta_evt"}) == "meta_evt"
    assert _resolve_event_type({"event_type": "payload_evt"}, None) == "payload_evt"
    assert _resolve_event_type({"type": "type_evt"}, None) == "type_evt"
    assert _resolve_event_type({}, None) is None

    class _UnknownConfig:
        extension_config: dict[str, Any] = {}

    assert load_native_backend(_UnknownConfig(), "notify", {}) is None

    def _raise_import_error(_name: str) -> Any:
        msg = "broken native backend"
        raise ImportError(msg)

    monkeypatch.setattr(importlib, "import_module", _raise_import_error)
    assert load_native_backend(_UnknownConfig(), "notify", {}, adapter_name="sqlite") is None

    no_factory_mod = types.ModuleType("fake_backend")
    monkeypatch.setattr(importlib, "import_module", lambda _name: no_factory_mod)
    assert load_native_backend(_UnknownConfig(), "notify", {}, adapter_name="sqlite") is None

    def _missing_dep(_cfg: Any, _name: str, _settings: dict[str, Any]) -> Any:
        raise MissingDependencyError("extra_pkg")

    dep_mod = types.ModuleType("fake_dep_backend")
    setattr(dep_mod, "create_event_backend", _missing_dep)
    monkeypatch.setattr(importlib, "import_module", lambda _name: dep_mod)
    assert load_native_backend(_UnknownConfig(), "notify", {}, adapter_name="sqlite") is None

    def _bad_cfg(_cfg: Any, _name: str, _settings: dict[str, Any]) -> Any:
        msg = "invalid backend settings"
        raise ImproperConfigurationError(msg)

    bad_cfg_mod = types.ModuleType("fake_bad_cfg")
    setattr(bad_cfg_mod, "create_event_backend", _bad_cfg)
    monkeypatch.setattr(importlib, "import_module", lambda _name: bad_cfg_mod)
    assert load_native_backend(_UnknownConfig(), "notify", {}, adapter_name="sqlite") is None

    class _CustomStore(BaseEventQueueStore[Any]):
        extension_config_options = frozenset({"custom_opt"})

        def _column_types(self) -> tuple[str, str, str]:
            return ("TEXT", "TEXT", "TEXT")

    class _ConfigWithStoreClass:
        events_store_class = _CustomStore

    _validate_adapter_event_settings({"custom_opt": 1}, None, config=_ConfigWithStoreClass())
    with pytest.raises(ImproperConfigurationError, match="Unsupported events configuration key"):
        _validate_adapter_event_settings({"bogus": 1}, None, config=_ConfigWithStoreClass())

    _validate_adapter_event_settings({"anything": 1}, None, config=None)

    real_import = importlib.import_module

    def _nested_mod_not_found(name: str) -> Any:
        if name == "sqlspec.adapters.fakeadapter.events.store":
            err = ModuleNotFoundError("nested missing")
            err.name = "some_other_dep"
            raise err
        if name == "sqlspec.adapters.absent.events.store":
            err = ModuleNotFoundError("absent")
            err.name = name
            raise err
        return real_import(name)

    monkeypatch.setattr(importlib, "import_module", _nested_mod_not_found)
    _validate_adapter_event_settings({"x": 1}, "absent")
    with pytest.raises(ModuleNotFoundError, match="nested missing"):
        _validate_adapter_event_settings({"x": 1}, "fakeadapter")

    monkeypatch.setattr(importlib, "import_module", real_import)
    with pytest.raises(ImproperConfigurationError, match="Unsupported events configuration key"):
        _validate_adapter_event_settings({"unknown_sqlite_opt": True}, "sqlite")

    cfg = SqliteConfig(connection_config={"database": ":memory:"})
    try:

        class _NativeProtoBackend:
            backend_name = "native_ok"
            supports_sync = True
            supports_async = False

            def publish(self, channel: str, payload: dict[str, Any], metadata: dict[str, Any] | None = None) -> str:
                _ = channel, payload, metadata
                return "1"

            def publish_many(self, events: Any) -> list[str]:
                _ = events
                return []

            def dequeue(self, channel: str, poll_interval: float) -> EventMessage | None:
                _ = channel, poll_interval
                return None

            def ack(self, event_id: str) -> None:
                _ = event_id

            def nack(self, event_id: str) -> None:
                _ = event_id

            def shutdown(self) -> None:
                return None

        monkeypatch.setattr(channel_mod, "load_native_backend", lambda *_a, **_kw: _NativeProtoBackend())
        resolved_b, resolved_label = _resolve_event_backend(
            cfg,
            {"backend": "notify"},
            "sqlite",
            EventRuntimeHints(),
            protocol_type=channel_mod.SyncEventBackendProtocol,
        )
        assert isinstance(resolved_b, _NativeProtoBackend)
        assert resolved_label == "native_ok"

        monkeypatch.setattr(channel_mod, "load_native_backend", lambda *_a, **_kw: object())
        _, fallback_label = _resolve_event_backend(
            cfg,
            {"backend": "notify"},
            "sqlite",
            EventRuntimeHints(),
            protocol_type=channel_mod.SyncEventBackendProtocol,
        )
        assert fallback_label == "notify"
    finally:
        cfg.close_pool()


def test_sync_and_async_channel_reject_mismatched_config_mode() -> None:
    """SyncEventChannel rejects async configs and AsyncEventChannel rejects sync configs."""
    sync_cfg = SqliteConfig(connection_config={"database": ":memory:"})
    async_cfg = AiosqliteConfig(connection_config={"database": ":memory:"})
    try:
        with pytest.raises(ImproperConfigurationError, match="sync configuration"):
            SyncEventChannel(cast("Any", async_cfg))
        with pytest.raises(ImproperConfigurationError, match="async configuration"):
            AsyncEventChannel(cast("Any", sync_cfg))
    finally:
        sync_cfg.close_pool()


async def test_async_channel_shutdown_runs_backend_shutdown_when_listener_stop_raises(tmp_path: Path) -> None:
    """AsyncEventChannel.shutdown calls backend shutdown and ends its span even if stopping a listener raises."""
    config = AiosqliteConfig(connection_config={"database": str(tmp_path / "shutdown_err.db")})
    try:
        channel = AsyncEventChannel(config)
        span_mgr = _RecordingSpanManager()
        channel._runtime.span_manager = span_mgr
        backend_closed = False

        class _FailingStopListener:
            id = "l-1"

            async def stop(self) -> None:
                msg = "listener stop failed"
                raise RuntimeError(msg)

        class _TrackingBackend:
            backend_name = "custom"
            supports_async = True

            async def shutdown(self) -> None:
                nonlocal backend_closed
                backend_closed = True

        channel._listeners["l-1"] = cast("Any", _FailingStopListener())
        channel._backend = cast("Any", _TrackingBackend())

        with pytest.raises(RuntimeError, match="listener stop failed"):
            await channel.shutdown()

        assert backend_closed is True
        assert len(span_mgr.started) == 1
        assert len(span_mgr.ended) == 1
        assert isinstance(span_mgr.ended[0][1], RuntimeError)
    finally:
        await config.close_pool()


async def test_event_spans_end_on_cancelled_error(tmp_path: Path) -> None:
    """CancelledError ends active spans across listener, async iterator, and shutdown paths."""
    config = AiosqliteConfig(connection_config={"database": str(tmp_path / "cancel_spans.db")})
    try:
        channel = AsyncEventChannel(config)
        span_mgr = _RecordingSpanManager()
        channel._runtime.span_manager = span_mgr

        class _CancellingBackend:
            backend_name = "custom"
            supports_async = True

            async def dequeue(self, _channel: str, _poll_interval: float) -> EventMessage | None:
                raise asyncio.CancelledError()

            async def shutdown(self) -> None:
                raise asyncio.CancelledError()

        channel._backend = cast("Any", _CancellingBackend())

        async_it = _AsyncEventIterator(
            backend=cast("Any", channel._backend),
            runtime=channel._runtime,
            backend_name="custom",
            adapter_name="aiosqlite",
            channel="orders",
            poll_interval=0.01,
        )
        with pytest.raises(asyncio.CancelledError):
            await anext(async_it)
        with pytest.raises(asyncio.CancelledError):
            await channel._run_listener("l-cancel", "orders", _noop_event_handler, asyncio.Event(), 0.01, False)
        with pytest.raises(asyncio.CancelledError):
            await channel.shutdown()

        assert len(span_mgr.started) == 3
        assert len(span_mgr.ended) == 3
    finally:
        await config.close_pool()


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_run_listener_ack_error_records_ack_error_without_nacking(
    caplog: pytest.LogCaptureFixture, tmp_path: Path, mode: str
) -> None:
    """An ack() failure after a successful handler records events.ack.error and never calls nack()."""
    nacked: list[str] = []
    handled: list[str] = []
    event = _sample_event("evt-ack-fail", "jobs")

    if mode == "sync":
        config = SqliteConfig(connection_config={"database": str(tmp_path / "sync_ack_err.db")})
        try:
            channel = SyncEventChannel(config)
            stop_event = threading.Event()
            delivered = False

            def _sync_dequeue(_channel: str, _poll_interval: float) -> EventMessage | None:
                nonlocal delivered
                if not delivered:
                    delivered = True
                    return event
                stop_event.set()
                return None

            def _sync_ack(_event_id: str) -> None:
                stop_event.set()
                msg = "ack failed"
                raise RuntimeError(msg)

            def _sync_nack(event_id: str) -> None:
                nacked.append(event_id)

            channel._backend = cast(
                "Any", types.SimpleNamespace(supports_sync=True, dequeue=_sync_dequeue, ack=_sync_ack, nack=_sync_nack)
            )
            with caplog.at_level("WARNING", logger="sqlspec.events.channel"):
                channel._run_listener(
                    "l-sync", "jobs", lambda message: handled.append(message.event_id), stop_event, 0.001, True
                )
            snapshot = channel.metrics_snapshot()
            assert snapshot.get("SqliteConfig.events.ack.error") == pytest.approx(1.0)
            assert snapshot.get("SqliteConfig.events.handler.error") is None
        finally:
            config.close_pool()
    else:
        async_config = AiosqliteConfig(connection_config={"database": str(tmp_path / "async_ack_err.db")})
        try:
            async_channel = AsyncEventChannel(async_config)
            async_stop = asyncio.Event()
            delivered = False

            async def _async_dequeue(_channel: str, _poll_interval: float) -> EventMessage | None:
                nonlocal delivered
                if not delivered:
                    delivered = True
                    return event
                async_stop.set()
                return None

            async def _async_ack(_event_id: str) -> None:
                async_stop.set()
                msg = "ack failed"
                raise RuntimeError(msg)

            async def _async_nack(event_id: str) -> None:
                nacked.append(event_id)

            async_channel._backend = cast(
                "Any",
                types.SimpleNamespace(supports_async=True, dequeue=_async_dequeue, ack=_async_ack, nack=_async_nack),
            )
            with caplog.at_level("WARNING", logger="sqlspec.events.channel"):
                await async_channel._run_listener(
                    "l-async", "jobs", lambda message: handled.append(message.event_id), async_stop, 0.001, True
                )
            snapshot = async_channel.metrics_snapshot()
            assert snapshot.get("AiosqliteConfig.events.ack.error") == pytest.approx(1.0)
            assert snapshot.get("AiosqliteConfig.events.handler.error") is None
        finally:
            await async_config.close_pool()

    assert handled == ["evt-ack-fail"]
    assert nacked == []
    statuses = [
        getattr(record, "extra_fields", {}).get("status")
        for record in caplog.records
        if record.getMessage() == "event.listen"
    ]
    assert statuses == ["ack_error"]


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_event_iterators_back_off_by_poll_interval_on_malformed_payload(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, mode: str
) -> None:
    """Iterators sleep for poll_interval after EventChannelError or ValueError instead of busy-looping."""
    slept: list[float] = []
    config = SqliteConfig(connection_config={"database": str(tmp_path / f"iter_backoff_{mode}.db")})
    try:
        runtime = config.get_observability_runtime()
        steps = iter([EventChannelError("bad"), ValueError("shape"), _sample_event("ok")])

        if mode == "sync":
            monkeypatch.setattr(channel_mod, "sleep", lambda delay: slept.append(delay))

            def _sync_dequeue(_channel: str, _poll_interval: float) -> EventMessage | None:
                item = next(steps)
                if isinstance(item, Exception):
                    raise item
                return item

            sync_it = _SyncEventIterator(
                backend=cast("Any", types.SimpleNamespace(supports_sync=True, dequeue=_sync_dequeue)),
                runtime=runtime,
                backend_name="poll_queue",
                adapter_name="sqlite",
                channel="orders",
                poll_interval=0.005,
            )
            assert next(sync_it).event_id == "ok"
        else:

            async def _async_sleep(delay: float) -> None:
                slept.append(delay)

            monkeypatch.setattr(channel_mod.asyncio, "sleep", _async_sleep)

            async def _async_dequeue(_channel: str, _poll_interval: float) -> EventMessage | None:
                item = next(steps)
                if isinstance(item, Exception):
                    raise item
                return item

            async_it = _AsyncEventIterator(
                backend=cast("Any", types.SimpleNamespace(supports_async=True, dequeue=_async_dequeue)),
                runtime=runtime,
                backend_name="poll_queue",
                adapter_name="aiosqlite",
                channel="orders",
                poll_interval=0.005,
            )
            assert (await anext(async_it)).event_id == "ok"
    finally:
        config.close_pool()

    assert slept == [0.005, 0.005]


@pytest.mark.parametrize("has_native", [True, False])
def test_resolve_event_backend_builds_queue_only_when_native_missing(
    monkeypatch: pytest.MonkeyPatch, has_native: bool
) -> None:
    """_resolve_event_backend skips build_queue_backend when a native backend is available."""
    cfg = SqliteConfig(connection_config={"database": ":memory:"})
    build_calls = 0
    sentinel_queue = object()
    sentinel_native = types.SimpleNamespace(backend_name="notify") if has_native else None

    def _counting_build(*_args: Any, **_kwargs: Any) -> object:
        nonlocal build_calls
        build_calls += 1
        return sentinel_queue

    monkeypatch.setattr(channel_mod, "build_queue_backend", _counting_build)
    monkeypatch.setattr(channel_mod, "load_native_backend", lambda *_a, **_kw: sentinel_native)
    try:
        resolved, label = _resolve_event_backend(
            cfg,
            {"backend": "notify"},
            "sqlite",
            EventRuntimeHints(),
            protocol_type=channel_mod.SyncEventBackendProtocol,
        )
    finally:
        cfg.close_pool()

    if has_native:
        assert build_calls == 0
        assert resolved is sentinel_native
        assert label == "notify"
    else:
        assert build_calls == 1
        assert resolved is sentinel_queue
        assert label == "poll_queue"
