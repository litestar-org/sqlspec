"""Runtime helpers that bundle lifecycle, observer, and span orchestration."""

from collections.abc import Mapping
from contextvars import ContextVar
from time import time
from typing import TYPE_CHECKING, Any, Final, cast, final
from urllib.parse import urlsplit, urlunsplit

from sqlspec.observability._common import (
    compute_sql_hash,
    get_trace_context,
    redact_sql_literals,
    resolve_effective_db_system,
)
from sqlspec.observability._config import LoggingConfig, ObservabilityConfig, StatementObserver
from sqlspec.observability._dispatcher import LifecycleDispatcher, LifecycleHook
from sqlspec.observability._observer import StatementEvent, create_event, create_statement_observer
from sqlspec.observability._spans import SpanManager
from sqlspec.utils.correlation import CorrelationContext
from sqlspec.utils.logging import get_logger
from sqlspec.utils.type_guards import has_span_attribute

if TYPE_CHECKING:
    from collections.abc import Iterable

    from sqlspec.storage.pipeline import StorageTelemetry

try:
    from librt.threading import Lock as _Lock
except ImportError:
    from threading import Lock as _Lock  # type: ignore[assignment]

__all__ = ("ObservabilityRuntime", "compute_sql_hash")


logger: Final = get_logger("sqlspec.observability.runtime")

_MIN_WALL_CLOCK_EPOCH_S: Final = 1_000_000_000.0
_SPAN_SQL_MAX_CHARS: Final[int] = 4096
_CORRELATION_UNSET: Final[Any] = object()
_LAST_QUERY_REDACTION: Final[ContextVar[tuple[str, str, bool, str, str | None] | None]] = ContextVar(
    "sqlspec_last_query_redaction", default=None
)


@final
class ObservabilityRuntime:
    """Aggregates dispatchers, observers, spans, and custom metrics."""

    __slots__ = (
        "_custom_span_manager",
        "_db_system_cache",
        "_has_session_lifecycle_cached",
        "_is_idle_cached",
        "_lock",
        "_metrics",
        "_native_span_manager",
        "_redaction",
        "_statement_observers",
        "bind_key",
        "config",
        "config_name",
        "hook_generation",
        "lifecycle",
    )

    def __init__(
        self, config: ObservabilityConfig | None = None, *, bind_key: str | None = None, config_name: str | None = None
    ) -> None:
        config = config.copy() if config else ObservabilityConfig()
        if config.logging is None:
            config.logging = LoggingConfig()
        self.config = config
        self.bind_key = bind_key
        self.config_name = config_name or "SQLSpecConfig"
        lifecycle_config = cast("dict[str, Iterable[LifecycleHook]] | None", config.lifecycle)
        self.lifecycle = LifecycleDispatcher(lifecycle_config)
        self._native_span_manager: SpanManager | None = SpanManager(config.telemetry)
        self._custom_span_manager: Any = None
        observers: list[StatementObserver] = []
        if config.statement_observers:
            observers.extend(config.statement_observers)
        if config.print_sql:
            observers.append(create_statement_observer(config.logging, cloud_formatter=config.cloud_formatter))
        self._statement_observers = tuple(observers)
        self._redaction = config.redaction.copy() if config.redaction else None
        self._lock = _Lock()
        self._metrics: dict[str, float] = {}
        self._db_system_cache: dict[tuple[str, str | None], str] = {}
        self._has_session_lifecycle_cached = False
        self._is_idle_cached = True
        self.hook_generation = 0
        self._refresh_cached_flags()

    @property
    def span_manager(self) -> Any:
        """Return the active span manager instance."""
        custom = self._custom_span_manager
        return self._native_span_manager if custom is None else custom

    @span_manager.setter
    def span_manager(self, value: Any) -> None:
        with self._lock:
            if isinstance(value, SpanManager):
                self._native_span_manager = value
                self._custom_span_manager = None
            else:
                self._custom_span_manager = value
                self._native_span_manager = None
            self.hook_generation += 1

    @property
    def has_session_lifecycle(self) -> bool:
        """Return True when session or connection lifecycle hooks or telemetry spans are active."""
        return self._has_session_lifecycle_cached or self._spans_enabled()

    @property
    def is_idle(self) -> bool:
        """Return True when no observability features are active.

        A runtime is idle if it has no lifecycle hooks, no statement observers,
        and telemetry spans are disabled. Drivers can use this to skip
        expensive context construction.
        """
        return self._is_idle_cached and not self._spans_enabled()

    @property
    def has_statement_observers(self) -> bool:
        """Return True when any observers are registered."""

        return bool(self._statement_observers)

    @property
    def diagnostics_key(self) -> str:
        """Derive diagnostics key from bind key or configuration name."""

        if self.bind_key:
            return self.bind_key
        return self.config_name

    def base_context(self) -> dict[str, Any]:
        """Return the base payload for lifecycle events."""

        context = {"config": self.config_name}
        if self.bind_key:
            context["bind_key"] = self.bind_key
        correlation_id = CorrelationContext.get()
        if correlation_id:
            context["correlation_id"] = correlation_id
        return context

    def lifecycle_snapshot(self) -> dict[str, int]:
        """Return lifecycle counters keyed under the diagnostics prefix."""

        return self.lifecycle.snapshot(prefix=self.diagnostics_key)

    def metrics_snapshot(self) -> dict[str, float]:
        """Return accumulated custom metrics with diagnostics prefix."""
        with self._lock:
            if not self._metrics:
                return {}
            items = tuple(self._metrics.items())
        prefix = self.diagnostics_key
        return {f"{prefix}.{name}": value for name, value in items}

    def increment_metric(self, name: str, amount: float = 1.0) -> None:
        """Increment a custom metric counter."""
        with self._lock:
            self._metrics[name] = self._metrics.get(name, 0.0) + amount

    def record_metric(self, name: str, value: float) -> None:
        """Set a custom metric to an explicit value."""
        with self._lock:
            self._metrics[name] = value

    def start_migration_span(
        self, event: str, *, version: "str | None" = None, metadata: "dict[str, Any] | None" = None
    ) -> Any:
        """Start a migration span when telemetry is enabled."""

        if not self._spans_enabled():
            return None
        attributes: dict[str, Any] = {"sqlspec.migration.event": event, "sqlspec.config": self.config_name}
        if self.bind_key:
            attributes["sqlspec.bind_key"] = self.bind_key
        correlation_id = CorrelationContext.get()
        if correlation_id:
            attributes["sqlspec.correlation_id"] = correlation_id
        if version:
            attributes["sqlspec.migration.version"] = version
        if metadata:
            for key, value in metadata.items():
                if value is not None:
                    attributes[f"sqlspec.migration.{key}"] = value
        return self.span_manager.start_span(f"sqlspec.migration.{event}", attributes)

    def end_migration_span(
        self, span: Any, *, duration_ms: "int | None" = None, error: "BaseException | None" = None
    ) -> None:
        """Finish a migration span, attaching optional duration metadata."""

        if span is None:
            return
        try:
            if duration_ms is not None and has_span_attribute(span):
                span.set_attribute("sqlspec.migration.duration_ms", duration_ms)
        finally:
            self.span_manager.end_span(span, error=error)

    def emit_pool_create_sync(self, pool: Any) -> None:
        span = self._start_lifecycle_span("pool.create", subject=pool)
        try:
            if self.lifecycle.has_pool_create:
                self.lifecycle.emit_pool_create_sync(self._build_context(pool=pool))
        finally:
            if span is not None:
                self.span_manager.end_span(span)

    async def emit_pool_create_async(self, pool: Any) -> None:
        span = self._start_lifecycle_span("pool.create", subject=pool)
        try:
            if self.lifecycle.has_pool_create:
                await self.lifecycle.emit_pool_create_async(self._build_context(pool=pool))
        finally:
            if span is not None:
                self.span_manager.end_span(span)

    def emit_pool_create(self, pool: Any) -> None:
        self.emit_pool_create_sync(pool)

    def emit_pool_destroying_sync(self, pool: Any) -> None:
        """Fire pre-destruction lifecycle hooks synchronously."""
        span = self._start_lifecycle_span("pool.destroying", subject=pool)
        try:
            if self.lifecycle.has_pool_destroying:
                self.lifecycle.emit_pool_destroying_sync(self._build_context(pool=pool))
        finally:
            if span is not None:
                self.span_manager.end_span(span)

    async def emit_pool_destroying_async(self, pool: Any) -> None:
        """Fire pre-destruction lifecycle hooks, awaiting any awaitables."""
        span = self._start_lifecycle_span("pool.destroying", subject=pool)
        try:
            if self.lifecycle.has_pool_destroying:
                await self.lifecycle.emit_pool_destroying_async(self._build_context(pool=pool))
        finally:
            if span is not None:
                self.span_manager.end_span(span)

    def emit_pool_destroying(self, pool: Any) -> None:
        self.emit_pool_destroying_sync(pool)

    def emit_pool_destroy_sync(self, pool: Any) -> None:
        span = self._start_lifecycle_span("pool.destroy", subject=pool)
        try:
            if self.lifecycle.has_pool_destroy:
                self.lifecycle.emit_pool_destroy_sync(self._build_context(pool=pool))
        finally:
            if span is not None:
                self.span_manager.end_span(span)

    async def emit_pool_destroy_async(self, pool: Any) -> None:
        span = self._start_lifecycle_span("pool.destroy", subject=pool)
        try:
            if self.lifecycle.has_pool_destroy:
                await self.lifecycle.emit_pool_destroy_async(self._build_context(pool=pool))
        finally:
            if span is not None:
                self.span_manager.end_span(span)

    def emit_pool_destroy(self, pool: Any) -> None:
        self.emit_pool_destroy_sync(pool)

    def register_lifecycle_hook(self, event: str, callback: "LifecycleHook") -> None:
        """Append a lifecycle hook at runtime.

        Async SQLSpec paths await awaitable callback return values through the
        matching ``emit_*_async`` methods. Sync paths call hooks through
        ``emit_*_sync`` methods and preserve the unsuffixed ``emit_*`` aliases
        for existing integrations.

        Supported events are ``on_pool_create``, ``on_pool_destroying``,
        ``on_pool_destroy``, ``on_connection_create``,
        ``on_connection_destroy``, ``on_session_start``, ``on_session_end``,
        ``on_query_start``, ``on_query_complete``, and ``on_error``.

        Args:
            event: Lifecycle event name.
            callback: Callable receiving the lifecycle context.
        """
        with self._lock:
            self.lifecycle.register_hook(event, callback)  # type: ignore[arg-type]
            self._refresh_cached_flags()
            self.hook_generation += 1

    def emit_connection_create_sync(self, connection: Any) -> None:
        span = self._start_lifecycle_span("connection.create", subject=connection)
        try:
            if self.lifecycle.has_connection_create:
                self.lifecycle.emit_connection_create_sync(self._build_context(connection=connection))
        finally:
            if span is not None:
                self.span_manager.end_span(span)

    async def emit_connection_create_async(self, connection: Any) -> None:
        span = self._start_lifecycle_span("connection.create", subject=connection)
        try:
            if self.lifecycle.has_connection_create:
                await self.lifecycle.emit_connection_create_async(self._build_context(connection=connection))
        finally:
            if span is not None:
                self.span_manager.end_span(span)

    def emit_connection_create(self, connection: Any) -> None:
        self.emit_connection_create_sync(connection)

    def emit_connection_destroy_sync(self, connection: Any) -> None:
        span = self._start_lifecycle_span("connection.destroy", subject=connection)
        try:
            if self.lifecycle.has_connection_destroy:
                self.lifecycle.emit_connection_destroy_sync(self._build_context(connection=connection))
        finally:
            if span is not None:
                self.span_manager.end_span(span)

    async def emit_connection_destroy_async(self, connection: Any) -> None:
        span = self._start_lifecycle_span("connection.destroy", subject=connection)
        try:
            if self.lifecycle.has_connection_destroy:
                await self.lifecycle.emit_connection_destroy_async(self._build_context(connection=connection))
        finally:
            if span is not None:
                self.span_manager.end_span(span)

    def emit_connection_destroy(self, connection: Any) -> None:
        self.emit_connection_destroy_sync(connection)

    def emit_session_start_sync(self, session: Any) -> None:
        span = self._start_lifecycle_span("session.start", subject=session)
        try:
            if self.lifecycle.has_session_start:
                self.lifecycle.emit_session_start_sync(self._build_context(session=session))
        finally:
            if span is not None:
                self.span_manager.end_span(span)

    async def emit_session_start_async(self, session: Any) -> None:
        span = self._start_lifecycle_span("session.start", subject=session)
        try:
            if self.lifecycle.has_session_start:
                await self.lifecycle.emit_session_start_async(self._build_context(session=session))
        finally:
            if span is not None:
                self.span_manager.end_span(span)

    def emit_session_start(self, session: Any) -> None:
        self.emit_session_start_sync(session)

    def emit_session_end_sync(self, session: Any) -> None:
        span = self._start_lifecycle_span("session.end", subject=session)
        try:
            if self.lifecycle.has_session_end:
                self.lifecycle.emit_session_end_sync(self._build_context(session=session))
        finally:
            if span is not None:
                self.span_manager.end_span(span)

    async def emit_session_end_async(self, session: Any) -> None:
        span = self._start_lifecycle_span("session.end", subject=session)
        try:
            if self.lifecycle.has_session_end:
                await self.lifecycle.emit_session_end_async(self._build_context(session=session))
        finally:
            if span is not None:
                self.span_manager.end_span(span)

    def emit_session_end(self, session: Any) -> None:
        self.emit_session_end_sync(session)

    def emit_query_start_sync(self, **extras: Any) -> None:
        if self.lifecycle.has_query_start:
            self.lifecycle.emit_query_start_sync(self._build_context(**extras))

    async def emit_query_start_async(self, **extras: Any) -> None:
        if self.lifecycle.has_query_start:
            await self.lifecycle.emit_query_start_async(self._build_context(**extras))

    def emit_query_start(self, **extras: Any) -> None:
        self.emit_query_start_sync(**extras)

    def emit_query_complete_sync(self, **extras: Any) -> None:
        if self.lifecycle.has_query_complete:
            self.lifecycle.emit_query_complete_sync(self._build_context(**extras))

    async def emit_query_complete_async(self, **extras: Any) -> None:
        if self.lifecycle.has_query_complete:
            await self.lifecycle.emit_query_complete_async(self._build_context(**extras))

    def emit_query_complete(self, **extras: Any) -> None:
        self.emit_query_complete_sync(**extras)

    def emit_error_sync(self, exception: Exception, **extras: Any) -> None:
        if self.lifecycle.has_error:
            payload = self._build_context(exception=exception, **extras)
            self.lifecycle.emit_error_sync(payload)
        self.increment_metric("errors", 1.0)

    async def emit_error_async(self, exception: Exception, **extras: Any) -> None:
        if self.lifecycle.has_error:
            payload = self._build_context(exception=exception, **extras)
            await self.lifecycle.emit_error_async(payload)
        self.increment_metric("errors", 1.0)

    def emit_error(self, exception: Exception, **extras: Any) -> None:
        self.emit_error_sync(exception, **extras)

    def create_statement_event(
        self,
        *,
        sql: str,
        parameters: Any,
        driver: str,
        operation: str,
        execution_mode: str | None = None,
        is_many: bool = False,
        is_script: bool = False,
        rows_affected: int | None = None,
        duration_s: float = 0.0,
        storage_backend: str | None = None,
        started_at: float | None = None,
        precomputed_sql_hash: str | None = None,
        transaction_state: str | None = None,
        prepared_statement: bool | None = None,
        sampled: bool = True,
        profile: dict[str, Any] | None = None,
        script_ordinal: int | None = None,
        script_statement_index: int | None = None,
        script_statement_count: int | None = None,
        db_system: str | None = None,
        correlation_id: Any = _CORRELATION_UNSET,
    ) -> StatementEvent:
        """Create a redacted and enriched StatementEvent instance."""
        resolved_correlation_id = CorrelationContext.get() if correlation_id is _CORRELATION_UNSET else correlation_id
        resolved_db_system = self._resolve_db_system_cached(driver, db_system)
        mask_literals = bool(self._redaction is not None and self._redaction.mask_literals)
        cached_redaction = _LAST_QUERY_REDACTION.get()
        cached_sql_hash: str | None = None
        if cached_redaction is not None:
            _LAST_QUERY_REDACTION.set(None)
            if (
                cached_redaction[0] == sql
                and cached_redaction[1] == resolved_db_system
                and cached_redaction[2] is mask_literals
            ):
                sanitized_sql = cached_redaction[3]
                cached_sql_hash = cached_redaction[4]
            else:
                sanitized_sql = redact_sql_literals(sql, dialect=resolved_db_system) if mask_literals else sql
        else:
            sanitized_sql = redact_sql_literals(sql, dialect=resolved_db_system) if mask_literals else sql
        sanitized_params = self._redact_parameters(parameters)
        sanitized_profile = self._redact_profile(profile, resolved_db_system)
        logging_config = self.config.logging
        sql_hash = None
        if logging_config and logging_config.include_sql_hash:
            if precomputed_sql_hash is not None and not mask_literals:
                sql_hash = precomputed_sql_hash
            elif cached_sql_hash is not None:
                sql_hash = cached_sql_hash
            else:
                sql_hash = compute_sql_hash(sanitized_sql)
        sql_truncation_length = logging_config.sql_truncation_length if logging_config else 2000
        sql_original_length = len(sanitized_sql)
        sql_truncated = sql_original_length > sql_truncation_length
        trace_id = None
        span_id = None
        if logging_config and logging_config.include_trace_context:
            trace_id, span_id = get_trace_context()
        resolved_started_at = (
            started_at if (started_at is not None and started_at >= _MIN_WALL_CLOCK_EPOCH_S) else (time() - duration_s)
        )
        return create_event(
            sql=sanitized_sql,
            parameters=sanitized_params,
            driver=driver,
            adapter=self.config_name,
            bind_key=self.bind_key,
            db_system=resolved_db_system,
            operation=operation,
            execution_mode=execution_mode,
            is_many=is_many,
            is_script=is_script,
            rows_affected=rows_affected,
            duration_s=duration_s,
            correlation_id=resolved_correlation_id,
            storage_backend=storage_backend,
            started_at=resolved_started_at,
            sql_hash=sql_hash,
            sql_truncated=sql_truncated,
            sql_original_length=sql_original_length,
            transaction_state=transaction_state,
            prepared_statement=prepared_statement,
            trace_id=trace_id,
            span_id=span_id,
            sampled=sampled,
            profile=sanitized_profile,
            script_ordinal=script_ordinal,
            script_statement_index=script_statement_index,
            script_statement_count=script_statement_count,
        )

    def emit_statement_event(
        self,
        *,
        sql: str,
        parameters: Any,
        driver: str,
        operation: str,
        execution_mode: str | None,
        is_many: bool,
        is_script: bool,
        rows_affected: int | None,
        duration_s: float,
        storage_backend: str | None,
        started_at: float | None = None,
        precomputed_sql_hash: str | None = None,
        transaction_state: str | None = None,
        prepared_statement: bool | None = None,
        is_error: bool = False,
        profile: dict[str, Any] | None = None,
        script_ordinal: int | None = None,
        script_statement_index: int | None = None,
        script_statement_count: int | None = None,
        db_system: str | None = None,
    ) -> None:
        """Emit a statement event to all registered observers."""

        if not self._statement_observers:
            return
        correlation_id = CorrelationContext.get()
        sampled = True
        if self.config.sampling is not None:
            sampled = self.config.sampling.should_sample(
                correlation_id=correlation_id, duration_ms=duration_s * 1000, is_error=is_error
            )
            if not sampled:
                return
        event = self.create_statement_event(
            sql=sql,
            parameters=parameters,
            driver=driver,
            operation=operation,
            execution_mode=execution_mode,
            is_many=is_many,
            is_script=is_script,
            rows_affected=rows_affected,
            duration_s=duration_s,
            storage_backend=storage_backend,
            started_at=started_at,
            precomputed_sql_hash=precomputed_sql_hash,
            transaction_state=transaction_state,
            prepared_statement=prepared_statement,
            sampled=sampled,
            profile=profile,
            script_ordinal=script_ordinal,
            script_statement_index=script_statement_index,
            script_statement_count=script_statement_count,
            db_system=db_system,
            correlation_id=correlation_id,
        )
        for observer in self._statement_observers:
            try:
                observer(event)
            except Exception as exc:
                logger.warning("Statement observer failed: %s", exc)

    def start_query_span(
        self, sql: str, operation: str, driver: str, *, sql_hash: str | None = None, db_system: str | None = None
    ) -> Any:
        """Start a query span with runtime metadata."""

        if not self._spans_enabled():
            return None

        correlation_id = CorrelationContext.get()
        if self.config.sampling is not None and not self.config.sampling.should_sample(correlation_id=correlation_id):
            return None

        resolved_db_system = self._resolve_db_system_cached(driver, db_system)
        mask_literals = bool(self._redaction is not None and self._redaction.mask_literals)
        redacted_sql = redact_sql_literals(sql, dialect=resolved_db_system) if mask_literals else sql
        cached_hash: str | None = None
        if sql_hash is None or mask_literals:
            sql_hash = compute_sql_hash(redacted_sql)
            cached_hash = sql_hash
        if self._statement_observers:
            _LAST_QUERY_REDACTION.set((sql, resolved_db_system, mask_literals, redacted_sql, cached_hash))
        connection_info: dict[str, Any] = {"sqlspec.statement.hash": sql_hash, "sqlspec.statement.length": len(sql)}
        sql_payload = ""
        if self.config.print_sql:
            sql_payload = redacted_sql[:_SPAN_SQL_MAX_CHARS]
            if len(redacted_sql) > _SPAN_SQL_MAX_CHARS:
                connection_info["sqlspec.statement.truncated"] = True

        return self.span_manager.start_query_span(
            driver=driver,
            adapter=self.config_name,
            bind_key=self.bind_key,
            sql=sql_payload,
            operation=operation,
            connection_info=connection_info,
            correlation_id=correlation_id,
            db_system=db_system,
        )

    def start_storage_span(
        self, operation: str, *, destination: str | None = None, format_label: str | None = None
    ) -> Any:
        """Start a storage bridge span for read/write operations."""

        if not self._spans_enabled():
            return None
        attributes: dict[str, Any] = {"sqlspec.storage.operation": operation, "sqlspec.config": self.config_name}
        if self.bind_key:
            attributes["sqlspec.bind_key"] = self.bind_key
        correlation_id = CorrelationContext.get()
        if correlation_id:
            attributes["sqlspec.correlation_id"] = correlation_id
        if destination:
            attributes["sqlspec.storage.destination"] = self._sanitize_storage_destination(destination)
        if format_label:
            attributes["sqlspec.storage.format"] = format_label
        return self.span_manager.start_span(f"sqlspec.storage.{operation}", attributes)

    def start_span(self, name: str, *, attributes: dict[str, Any] | None = None) -> Any:
        """Start a custom span enriched with configuration context."""

        if not self._spans_enabled():
            return None
        merged: dict[str, Any] = attributes.copy() if attributes else {}
        merged.setdefault("sqlspec.config", self.config_name)
        if self.bind_key:
            merged.setdefault("sqlspec.bind_key", self.bind_key)
        correlation_id = CorrelationContext.get()
        if correlation_id:
            merged.setdefault("sqlspec.correlation_id", correlation_id)
        return self.span_manager.start_span(name, merged)

    def end_span(self, span: Any, *, error: BaseException | None = None) -> None:
        """Finish a custom span."""

        if span is None:
            return
        self.span_manager.end_span(span, error=error)

    def end_storage_span(
        self, span: Any, *, telemetry: "StorageTelemetry | None" = None, error: BaseException | None = None
    ) -> None:
        """Finish a storage span, attaching telemetry metadata when available."""

        if span is None:
            return
        try:
            if telemetry:
                telemetry = self.annotate_storage_telemetry(telemetry)
                self._attach_storage_telemetry(span, telemetry)
        finally:
            self.span_manager.end_span(span, error=error)

    def annotate_storage_telemetry(self, telemetry: "StorageTelemetry") -> "StorageTelemetry":
        """Add bind key / config / correlation metadata to telemetry payloads."""

        annotated = cast("StorageTelemetry", dict(telemetry))
        base = self.base_context()
        correlation_id = base.get("correlation_id")
        if correlation_id and not annotated.get("correlation_id"):
            annotated["correlation_id"] = correlation_id
        annotated.setdefault("config", self.config_name)
        if self.bind_key and not annotated.get("bind_key"):
            annotated["bind_key"] = self.bind_key
        return annotated

    def _spans_enabled(self) -> bool:
        native = self._native_span_manager
        if native is not None:
            return native._is_enabled
        custom = self._custom_span_manager
        if custom is None:
            return False
        return bool(custom.is_enabled)

    def _refresh_cached_flags(self) -> None:
        """Recompute the cached lifecycle and idle flags from the dispatcher and observers."""
        lifecycle = self.lifecycle
        self._has_session_lifecycle_cached = (
            lifecycle.has_connection_create
            or lifecycle.has_connection_destroy
            or lifecycle.has_session_start
            or lifecycle.has_session_end
        )
        self._is_idle_cached = not lifecycle.is_enabled and not self._statement_observers

    def _resolve_db_system_cached(self, driver: str, db_system: str | None) -> str:
        key = (driver, db_system)
        cached = self._db_system_cache.get(key)
        if cached is not None:
            return cached
        resolved = resolve_effective_db_system(self.config_name, driver, db_system)
        with self._lock:
            cached = self._db_system_cache.get(key)
            if cached is not None:
                return cached
            updated = dict(self._db_system_cache)
            updated[key] = resolved
            self._db_system_cache = updated
        return resolved

    def _build_context(self, **extras: Any) -> dict[str, Any]:
        context = self.base_context()
        for key, value in extras.items():
            if value is None:
                continue
            if key == "sql" and isinstance(value, str):
                context[key] = self._redact_sql(value)
            elif key == "parameters":
                context[key] = self._redact_parameters(value)
            else:
                context[key] = value
        return context

    def _start_lifecycle_span(self, event: str, subject: Any | None = None) -> Any:
        if not self._spans_enabled():
            return None
        attributes: dict[str, Any] = {"sqlspec.lifecycle.event": event, "sqlspec.config": self.config_name}
        if self.bind_key:
            attributes["sqlspec.bind_key"] = self.bind_key
        correlation_id = CorrelationContext.get()
        if correlation_id:
            attributes["sqlspec.correlation_id"] = correlation_id
        if subject is not None:
            attributes["sqlspec.lifecycle.subject_type"] = type(subject).__name__
        return self.span_manager.start_span(f"sqlspec.lifecycle.{event}", attributes)

    def _attach_storage_telemetry(self, span: Any, telemetry: "StorageTelemetry") -> None:
        if not has_span_attribute(span):
            return
        if "backend" in telemetry and telemetry["backend"] is not None:
            span.set_attribute("sqlspec.storage.backend", telemetry["backend"])
        if "bytes_processed" in telemetry and telemetry["bytes_processed"] is not None:
            span.set_attribute("sqlspec.storage.bytes_processed", telemetry["bytes_processed"])
        if "rows_processed" in telemetry and telemetry["rows_processed"] is not None:
            span.set_attribute("sqlspec.storage.rows_processed", telemetry["rows_processed"])
        if "destination" in telemetry and telemetry["destination"] is not None:
            span.set_attribute(
                "sqlspec.storage.destination", self._sanitize_storage_destination(telemetry["destination"])
            )
        if "format" in telemetry and telemetry["format"] is not None:
            span.set_attribute("sqlspec.storage.format", telemetry["format"])
        if "duration_s" in telemetry and telemetry["duration_s"] is not None:
            span.set_attribute("sqlspec.storage.duration_s", telemetry["duration_s"])
        if "correlation_id" in telemetry and telemetry["correlation_id"] is not None:
            span.set_attribute("sqlspec.correlation_id", telemetry["correlation_id"])

    def _redact_sql(self, sql: str, dialect: str | None = None) -> str:
        config = self._redaction
        if config is None or not config.mask_literals:
            return sql
        return redact_sql_literals(sql, dialect=dialect or self.config_name)

    def _redact_parameters(self, parameters: Any) -> Any:
        config = self._redaction
        if config is None or not config.mask_parameters:
            return parameters
        return self._mask_parameters(parameters, config.get_parameter_allow_set())

    def _redact_profile(self, profile: dict[str, Any] | None, dialect: str | None = None) -> dict[str, Any] | None:
        if profile is None:
            return None
        config = self._redaction
        if config is None or (not config.mask_literals and not config.mask_parameters):
            return profile
        return cast("dict[str, Any]", self._redact_profile_value(profile, dialect or self.config_name))

    @staticmethod
    def _redact_profile_value(value: Any, dialect: str | None = None) -> Any:
        """Recursively mask SQL literals inside nested statement profile dictionaries without mutating inputs."""
        if isinstance(value, str):
            return redact_sql_literals(value, dialect=dialect)
        if isinstance(value, Mapping):
            return {key: ObservabilityRuntime._redact_profile_value(item, dialect) for key, item in value.items()}
        if isinstance(value, list):
            return [ObservabilityRuntime._redact_profile_value(item, dialect) for item in value]
        if isinstance(value, tuple):
            return tuple([ObservabilityRuntime._redact_profile_value(item, dialect) for item in value])
        return value

    @staticmethod
    def _mask_parameters(value: Any, allow_list: frozenset[str] | set[str], *, is_allowed: bool = False) -> Any:
        if isinstance(value, Mapping):
            return {
                key: ObservabilityRuntime._mask_parameters(
                    item, allow_list, is_allowed=bool(allow_list and key in allow_list)
                )
                for key, item in value.items()
            }
        if isinstance(value, list):
            return [ObservabilityRuntime._mask_parameters(item, allow_list, is_allowed=is_allowed) for item in value]
        if isinstance(value, tuple):
            return tuple(
                ObservabilityRuntime._mask_parameters(item, allow_list, is_allowed=is_allowed) for item in value
            )
        return value if is_allowed else "***"

    @staticmethod
    def _sanitize_storage_destination(destination: str) -> str:
        if "://" not in destination and "?" not in destination and "#" not in destination:
            return destination
        try:
            parsed = urlsplit(destination)
        except ValueError:
            base, _, _ = destination.partition("?")
            base, _, _ = base.partition("#")
            scheme_part, sep, rest = base.partition("://")
            if not sep:
                return base
            authority, slash, tail = rest.partition("/")
            sanitized_authority = authority.rsplit("@", 1)[-1] if "@" in authority else authority
            return f"{scheme_part}://{sanitized_authority}{slash}{tail}"
        netloc = parsed.netloc
        if "@" in netloc:
            netloc = netloc.rsplit("@", 1)[-1]
        return urlunsplit((parsed.scheme, netloc, parsed.path, "", ""))
