"""CockroachDB AsyncPG driver implementation."""

import asyncio
import sys
from contextlib import suppress
from typing import TYPE_CHECKING, Any, Final, Literal, TypeVar, cast

from mypy_extensions import mypyc_attr

from sqlspec.adapters.asyncpg.driver import AsyncpgDriver, AsyncpgExceptionHandler
from sqlspec.adapters.cockroach_asyncpg._typing import (
    CockroachAsyncpgInterfaceError,
    CockroachAsyncpgPostgresError,
    CockroachAsyncpgSessionContext,
)
from sqlspec.adapters.cockroach_asyncpg.core import (
    DEFAULT_FOLLOWER_READ_STALENESS,
    CockroachAsyncpgRetryConfig,
    build_native_export,
    build_native_import,
    calculate_backoff_seconds,
    create_mapped_exception,
    driver_profile,
    execute_cache_hit,
    is_retryable_error,
    native_export_telemetry,
    native_import_telemetry,
    normalize_native_export_query,
    validate_follower_read_staleness,
)
from sqlspec.adapters.cockroach_asyncpg.data_dictionary import CockroachAsyncpgDataDictionary
from sqlspec.core.parameters._registry import register_driver_profile
from sqlspec.core.statement import SQL
from sqlspec.driver._common import cache_hit_hooks_unchanged, validate_load_from_storage_kwargs
from sqlspec.driver._stream import AsyncRowStream
from sqlspec.exceptions import ReadOnlyTransactionError, with_cause
from sqlspec.utils.logging import get_logger
from sqlspec.utils.type_guards import has_sqlstate

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Mapping, Sequence

    from sqlglot.dialects.dialect import DialectType

    from sqlspec.adapters.cockroach_asyncpg._typing import CockroachAsyncpgConnection
    from sqlspec.core.cache import CachedQuery
    from sqlspec.core.result._base import ArrowResult, SQLResult
    from sqlspec.core.statement import StatementConfig
    from sqlspec.driver._common import ExecutionResult
    from sqlspec.driver._stream import AsyncRowSource
    from sqlspec.storage.pipeline import StorageBridgeJob, StorageDestination, StorageFormat, StorageTelemetry

__all__ = (
    "CockroachAsyncpgDriver",
    "CockroachAsyncpgExceptionHandler",
    "CockroachAsyncpgSessionContext",
    "CockroachAsyncpgStreamSource",
)

logger: Final = get_logger("sqlspec.adapters.cockroach_asyncpg")
_T = TypeVar("_T")


class CockroachAsyncpgStreamSource:
    """Async chunk source for CockroachDB AsyncPG with follower read support."""

    __slots__ = ("_auto_started", "_connection", "_driver", "_statement", "_underlying")

    def __init__(self, driver: "CockroachAsyncpgDriver", statement: "SQL", underlying: "AsyncRowSource") -> None:
        self._driver = driver
        self._statement = statement
        self._underlying = underlying
        self._auto_started = False
        self._connection: Any = None

    async def start(self) -> None:
        self._connection = self._driver.connection
        if self._driver._wants_follower_read(self._statement):
            self._auto_started = await self._driver._begin_follower_read_transaction()
        start_error: BaseException | None = None
        try:
            await self._underlying.start()
        except BaseException as exc:
            start_error = exc
        if start_error is not None:
            if self._auto_started and self._driver._connection_in_transaction():
                with suppress(Exception):
                    await self._driver.rollback()
            raise start_error

    async def fetch_chunk(self) -> "list[dict[str, Any]]":
        return await self._underlying.fetch_chunk()

    async def close(self, error: bool = False) -> None:
        close_error: BaseException | None = None
        try:
            await self._underlying.close(error=error)
        except BaseException as exc:
            close_error = exc
        connection = self._connection
        self._connection = None
        if self._auto_started and self._driver.connection is connection and self._driver._connection_in_transaction():
            if error:
                with suppress(Exception):
                    await self._driver.rollback()
            else:
                await self._driver.commit()
        if close_error is not None:
            raise close_error


@mypyc_attr(allow_interpreted_subclasses=True)
class CockroachAsyncpgExceptionHandler(AsyncpgExceptionHandler):
    """Async context manager for CockroachDB AsyncPG exceptions."""

    __slots__ = ()

    def _handle_exception(self, exc_type: "type[BaseException] | None", exc_val: "BaseException") -> bool:
        _ = exc_type
        if isinstance(
            exc_val, (CockroachAsyncpgPostgresError, CockroachAsyncpgInterfaceError, TimeoutError, OSError)
        ) or has_sqlstate(exc_val):
            self.pending_exception = create_mapped_exception(exc_val)
            return True
        return False


@mypyc_attr(allow_interpreted_subclasses=True)
class CockroachAsyncpgDriver(AsyncpgDriver):
    """CockroachDB AsyncPG driver with retry support."""

    __slots__ = ("_enable_retry", "_follower_staleness", "_retry_config")
    dialect: "DialectType | None" = "postgres"

    def __init__(
        self,
        connection: "CockroachAsyncpgConnection",
        statement_config: "StatementConfig | None" = None,
        driver_features: "dict[str, Any] | None" = None,
    ) -> None:
        super().__init__(connection=connection, statement_config=statement_config, driver_features=driver_features)
        self._retry_config = CockroachAsyncpgRetryConfig.from_features(self.driver_features)
        self._enable_retry = bool(self.driver_features.get("enable_auto_retry", True))
        self._follower_staleness = cast(
            "str | None",
            self.driver_features.get("default_staleness")
            or (DEFAULT_FOLLOWER_READ_STALENESS if self.driver_features.get("enable_follower_reads") else None),
        )
        self._cache_hit_executor = (
            execute_cache_hit if cache_hit_hooks_unchanged(type(self), CockroachAsyncpgDriver) else None
        )
        self._execute_many_hit_executor = None
        self._cache_hit_state = self.driver_features

    @property
    def data_dictionary(self) -> "CockroachAsyncpgDataDictionary":  # type: ignore[override]
        if self._data_dictionary is None:
            self._data_dictionary = CockroachAsyncpgDataDictionary()  # type: ignore[assignment]
        return cast("CockroachAsyncpgDataDictionary", self._data_dictionary)

    async def select_to_storage(
        self,
        statement: "SQL | str",
        destination: "StorageDestination",
        /,
        *parameters: Any,
        statement_config: "StatementConfig | None" = None,
        partitioner: "dict[str, object] | None" = None,
        format_hint: "StorageFormat | None" = None,
        telemetry: "StorageTelemetry | None" = None,
        **kwargs: Any,
    ) -> "StorageBridgeJob":
        """Export native CSV/Parquet to generated files under a remote prefix.

        CSV is headerless. NULL values require an explicit nullas convention;
        server failures propagate without replay through the inherited path.
        """
        file_format = format_hint or "parquet"
        resolved = None
        if self._native_storage_ready() and file_format in {"csv", "parquet"}:
            resolved = self._storage_pipeline().resolve_destination(destination)
        if resolved is not None and resolved.protocol in {"s3", "gs", "gcs", "azure"}:
            prepared = self.prepare_statement(statement, parameters, statement_config=statement_config, kwargs=kwargs)
            prepared.compile()
            compiled_query, values = self._compiled_sql(prepared, prepared.statement_config)
            query = normalize_native_export_query(compiled_query)
            if (
                query is not None
                and not prepared.is_script
                and not prepared.is_many
                and isinstance(values, (list, tuple))
                and self._wants_follower_read(prepared)
                and prepared.operation_type == "SELECT"
            ):
                command, bound = build_native_export(
                    query,
                    list(values),
                    resolved.uri,
                    file_format,
                    self.driver_features.get("native_storage_csv_options", {}),
                )
                rows = await self._execute_native_storage(command, bound)
                produced = native_export_telemetry(rows, resolved.uri, resolved.protocol, file_format)
                self._attach_partition_telemetry(produced, partitioner)
                return self._storage_job(produced, telemetry)
        return await super().select_to_storage(
            statement,
            destination,
            *parameters,
            statement_config=statement_config,
            partitioner=partitioner,
            format_hint=format_hint,
            telemetry=telemetry,
            **kwargs,
        )

    async def load_from_storage(
        self,
        table: str,
        source: "StorageDestination",
        *,
        file_format: "StorageFormat",
        partitioner: "dict[str, object] | None" = None,
        overwrite: bool = False,
        **kwargs: Any,
    ) -> "StorageBridgeJob":
        """Append via native IMPORT when eligible, taking the table offline.

        CockroachDB invalidates foreign keys during IMPORT. Overwrite and active
        transactions use the inherited path. CSV needs explicit skip (0 for no
        header); nullif is never inferred. Native failures are never replayed.
        """
        self._require_writable_session()
        options = self.driver_features.get("native_storage_csv_options", {})
        resolved = None
        if (
            not kwargs
            and self._native_storage_ready()
            and not overwrite
            and (file_format == "parquet" or (file_format == "csv" and "skip" in options))
        ):
            resolved = self._storage_pipeline().resolve_destination(source)
        if resolved is not None and resolved.protocol in {"s3", "gs", "gcs", "azure"}:
            command, bound = build_native_import(table, resolved.uri, file_format, options)
            rows = await self._execute_native_storage(command, bound)
            produced = native_import_telemetry(rows, table, resolved.protocol, file_format)
            self._attach_partition_telemetry(produced, partitioner)
            return self._storage_job(produced)
        validate_load_from_storage_kwargs(kwargs)
        return await super().load_from_storage(
            table,
            source,
            file_format=file_format,
            partitioner=partitioner,
            overwrite=overwrite,
            storage_options=kwargs.get("storage_options"),
            stage_table=kwargs.get("stage_table"),
            conflict_keys=kwargs.get("conflict_keys"),
            on_conflict=kwargs.get("on_conflict", "update"),
            exclude_update_columns=kwargs.get("exclude_update_columns"),
            drop_stage_table=kwargs.get("drop_stage_table", True),
            drop_indexes=kwargs.get("drop_indexes", False),
            concurrent_indexes=kwargs.get("concurrent_indexes", False),
            checkpoint_table=kwargs.get("checkpoint_table"),
            checkpoint_phase=kwargs.get("checkpoint_phase", "default"),
            max_workers=kwargs.get("max_workers", 1),
            executor=kwargs.get("executor", "thread"),
            arrow_schema=kwargs.get("arrow_schema"),
            type_casts=kwargs.get("type_casts"),
        )

    async def load_from_arrow(
        self,
        table: str,
        source: "ArrowResult | Any",
        *,
        partitioner: "dict[str, object] | None" = None,
        overwrite: bool = False,
        telemetry: "StorageTelemetry | None" = None,
        stage_table: "bool | str | None" = None,
        conflict_keys: "Sequence[str] | None" = None,
        on_conflict: Literal["update", "nothing"] = "update",
        exclude_update_columns: "Sequence[str] | None" = None,
        drop_stage_table: bool = True,
        drop_indexes: bool = False,
        concurrent_indexes: bool = False,
        type_casts: "Mapping[str, str] | None" = None,
    ) -> "StorageBridgeJob":
        """Load Arrow data into CockroachDB unless the session is read-only."""
        self._require_writable_session()
        return await super().load_from_arrow(
            table,
            source,
            partitioner=partitioner,
            overwrite=overwrite,
            telemetry=telemetry,
            stage_table=stage_table,
            conflict_keys=conflict_keys,
            on_conflict=on_conflict,
            exclude_update_columns=exclude_update_columns,
            drop_stage_table=drop_stage_table,
            drop_indexes=drop_indexes,
            concurrent_indexes=concurrent_indexes,
            type_casts=type_casts,
        )

    async def load_from_records(
        self,
        table: str,
        records: "Sequence[Mapping[str, Any]] | Sequence[Sequence[Any]]",
        *,
        columns: "list[str] | None" = None,
        overwrite: bool = False,
        stage_table: "bool | str | None" = None,
        conflict_keys: "Sequence[str] | None" = None,
        on_conflict: Literal["update", "nothing"] = "update",
        exclude_update_columns: "Sequence[str] | None" = None,
        drop_stage_table: bool = True,
        drop_indexes: bool = False,
        concurrent_indexes: bool = False,
        type_casts: "Mapping[str, str] | None" = None,
    ) -> "StorageBridgeJob":
        """Load records into CockroachDB unless the session is read-only."""
        self._require_writable_session()
        return await super().load_from_records(
            table,
            records,
            columns=columns,
            overwrite=overwrite,
            stage_table=stage_table,
            conflict_keys=conflict_keys,
            on_conflict=on_conflict,
            exclude_update_columns=exclude_update_columns,
            drop_stage_table=drop_stage_table,
            drop_indexes=drop_indexes,
            concurrent_indexes=concurrent_indexes,
            type_casts=type_casts,
        )

    async def dispatch_execute_many(self, cursor: Any, statement: SQL) -> "ExecutionResult":
        """Execute batch statements with read-only and follower-read guards."""
        auto_started = await self._begin_follower_read_transaction() if self._wants_follower_read(statement) else False
        exec_error: BaseException | None = None
        result: ExecutionResult | None = None
        try:
            result = await super().dispatch_execute_many(cursor, statement)
        except BaseException as exc:
            exec_error = exc
        if exec_error is not None:
            if auto_started and self._connection_in_transaction():
                with suppress(Exception):
                    await self.rollback()
            raise exec_error
        if auto_started and self._connection_in_transaction():
            await self.commit()
        if result is None:
            msg = "CockroachDB dispatch_execute_many completed without returning a result"
            raise RuntimeError(msg)
        return result

    async def dispatch_execute_script(self, cursor: Any, statement: SQL) -> "ExecutionResult":
        """Execute SQL scripts with read-only and follower-read guards."""
        auto_started = await self._begin_follower_read_transaction() if self._wants_follower_read(statement) else False
        exec_error: BaseException | None = None
        result: ExecutionResult | None = None
        try:
            result = await super().dispatch_execute_script(cursor, statement)
        except BaseException as exc:
            exec_error = exc
        if exec_error is not None:
            if auto_started and self._connection_in_transaction():
                with suppress(Exception):
                    await self.rollback()
            raise exec_error
        if auto_started and self._connection_in_transaction():
            await self.commit()
        if result is None:
            msg = "CockroachDB dispatch_execute_script completed without returning a result"
            raise RuntimeError(msg)
        return result

    async def dispatch_special_handling(self, cursor: Any, statement: SQL) -> "SQLResult | None":
        self._wants_follower_read(statement)
        return await super().dispatch_special_handling(cursor, statement)

    async def begin(self) -> None:
        """Begin a transaction and apply follower-read staleness to it.

        The staleness clause must be the transaction's first statement, so it is
        applied only when this call is what opened the transaction. A session
        configured for follower reads is read-only: CockroachDB rejects writes
        against a historical timestamp.
        """
        if self._connection_in_transaction():
            await super().begin()
            return
        await super().begin()
        begin_error: Exception | None = None
        try:
            await self._apply_follower_reads()
        except Exception as exc:
            begin_error = exc
        if begin_error is not None:
            with suppress(Exception):
                await self.rollback()
            raise with_cause(create_mapped_exception(begin_error), begin_error) from begin_error

    async def run_transaction_with_retry(self, operation: "Callable[[], Awaitable[_T]]") -> _T:
        """Execute a full CockroachDB transaction callback with serialization retries.

        A rollback that itself fails leaves the transaction aborted, and every
        statement on it would then fail with a non-retryable error that hides the
        real conflict. The original exception is raised instead of retrying, so
        the rollback failure never replaces the transaction's outcome.
        """
        if not self._enable_retry or self._connection_in_transaction():
            return await operation()

        attempt = 0
        while True:
            tx_error: Exception | None = None
            try:
                await self.begin()
                result = await operation()
                await self.commit()
            except Exception as exc:
                tx_error = exc
            else:
                return result
            try:
                await self.rollback()
            except Exception as rollback_exc:
                tx_error.__context__ = rollback_exc
                raise tx_error
            if not is_retryable_error(tx_error) or attempt >= self._retry_config.max_retries:
                raise tx_error
            delay = calculate_backoff_seconds(attempt, self._retry_config)
            if self._retry_config.enable_logging:
                logger.debug("CockroachDB retry %s/%s after %.3fs", attempt + 1, self._retry_config.max_retries, delay)
            await asyncio.sleep(delay)
            attempt += 1

    async def dispatch_execute(self, cursor: Any, statement: SQL) -> "ExecutionResult":
        auto_started = await self._begin_follower_read_transaction() if self._wants_follower_read(statement) else False
        exec_error: BaseException | None = None
        result: ExecutionResult | None = None
        try:
            result = await super().dispatch_execute(cursor, statement)
        except BaseException as exc:
            exec_error = exc
        if exec_error is not None:
            if auto_started and self._connection_in_transaction():
                with suppress(Exception):
                    await self.rollback()
            raise exec_error
        if auto_started and self._connection_in_transaction():
            await self.commit()
        if result is None:
            msg = "CockroachDB dispatch_execute completed without returning a result"
            raise RuntimeError(msg)
        return result

    def dispatch_select_stream(self, statement: "SQL", chunk_size: int) -> "AsyncRowStream[dict[str, Any]] | None":
        """Return a native asyncpg row stream wrapped for follower reads."""
        stream = super().dispatch_select_stream(statement, chunk_size)
        if stream is None:
            return None
        source = CockroachAsyncpgStreamSource(self, statement, stream._source)
        return AsyncRowStream(source)

    def handle_database_exceptions(self) -> "CockroachAsyncpgExceptionHandler":
        return CockroachAsyncpgExceptionHandler()

    def _require_writable_session(self) -> None:
        if self.driver_features.get("read_only_session"):
            msg = "A read-only CockroachDB session cannot execute a modifying or unsafe statement"
            raise ReadOnlyTransactionError(msg)

    def _wants_follower_read(self, statement: "SQL") -> bool:
        """Return True when a statement may run under a follower-read transaction."""
        safe = statement.is_read_only()
        if not safe:
            self._require_writable_session()
        return safe

    async def _execute_cache_hit(
        self, sql: str, params: "tuple[Any, ...] | list[Any] | dict[str, Any]", cached: "CachedQuery"
    ) -> "SQLResult":
        if self.driver_features.get("read_only_session") and not cached.operation_profile.is_read_only:
            msg = "A read-only CockroachDB session cannot execute a modifying or unsafe statement"
            raise ReadOnlyTransactionError(msg)
        auto_started = (
            await self._begin_follower_read_transaction() if (cached.operation_profile.is_read_only) else False
        )
        exec_error: BaseException | None = None
        result: SQLResult | None = None
        try:
            result = await super()._execute_cache_hit(sql, params, cached)
        except BaseException as exc:
            exec_error = exc
        if exec_error is not None:
            if auto_started and self._connection_in_transaction():
                with suppress(Exception):
                    await self.rollback()
            raise exec_error
        if auto_started and self._connection_in_transaction():
            await self.commit()
        if result is None:
            msg = "CockroachDB cache-hit execution completed without returning a result"
            raise RuntimeError(msg)
        return result

    def _native_storage_ready(self) -> bool:
        return bool(self.driver_features.get("enable_native_storage")) and not self._connection_in_transaction()

    async def _execute_native_storage(self, command: str, parameters: "list[Any]") -> "list[dict[str, Any]]":
        handler = self.handle_database_exceptions()
        rows: list[dict[str, Any]] = []

        async def _fetch() -> list[dict[str, Any]]:
            return [dict(row) for row in await self.connection.fetch(command, *parameters)]

        if sys.exc_info()[1] is None:
            async with handler:
                rows = await _fetch()
        else:
            res = await self._run_with_exception_handler(handler, _fetch)
            rows = res if res is not None else []
        self._check_pending_exception(handler)
        return rows

    async def _apply_follower_reads(self) -> None:
        if self.driver_features.get("enable_follower_reads", False) and self._follower_staleness:
            staleness = validate_follower_read_staleness(self._follower_staleness)
            await self.connection.execute(f"SET TRANSACTION AS OF SYSTEM TIME {staleness}, READ ONLY")
        elif self.driver_features.get("read_only_session"):
            await self.connection.execute("SET TRANSACTION READ ONLY")

    async def _begin_follower_read_transaction(self) -> bool:
        """Open the transaction a follower read needs so the staleness clause can lead it.

        A statement run outside a transaction gets its own implicit one, which
        the clause could not precede, so a read opens a transaction here when the
        caller has not already done so.
        """
        if not (
            self.driver_features.get("enable_follower_reads", False) or self.driver_features.get("read_only_session")
        ):
            return False
        if self._connection_in_transaction():
            return False
        await self.begin()
        return True


register_driver_profile("cockroach_asyncpg", driver_profile)
