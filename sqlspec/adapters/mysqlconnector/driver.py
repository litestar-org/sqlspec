"""MysqlConnector MySQL driver implementation.

Provides MySQL/MariaDB connectivity with parameter style conversion,
type coercion, error handling, and transaction management.
"""

import asyncio
import os
import tempfile
from collections.abc import Callable, Mapping, Sequence, Sized
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final, Literal, cast

from mypy_extensions import mypyc_attr

from sqlspec.adapters.mysqlconnector._typing import (
    MysqlConnectorAsyncCursor,
    MysqlConnectorAsyncSessionContext,
    MysqlConnectorError,
    MysqlConnectorFieldType,
    MysqlConnectorSyncCursor,
    MysqlConnectorSyncSessionContext,
)
from sqlspec.adapters.mysqlconnector.core import (
    MysqlConnectorAsyncStreamSource,
    MysqlConnectorSyncStreamSource,
    _resolve_column_types,
    build_gtid_wait_query,
    build_insert_statement,
    build_load_data_statement,
    can_use_local_infile_records,
    collect_rows,
    create_mapped_exception,
    default_statement_config,
    driver_profile,
    encode_records_for_local_infile,
    execute_cache_hit,
    execute_cache_hit_async,
    execute_many_cache_hit,
    execute_many_cache_hit_async,
    execute_raw_select_hit,
    execute_raw_select_hit_async,
    format_identifier,
    normalize_lastrowid,
    prepare_execute_many_statement,
    prepare_execution_statement,
    resolve_many_rowcount,
    resolve_row_plan,
    resolve_rowcount,
)
from sqlspec.adapters.mysqlconnector.data_dictionary import (
    MysqlConnectorAsyncDataDictionary,
    MysqlConnectorSyncDataDictionary,
)
from sqlspec.core.cache import get_cache_config
from sqlspec.core.parameters._registry import register_driver_profile
from sqlspec.driver._async import AsyncDriverAdapterBase
from sqlspec.driver._common import cache_hit_hooks_unchanged
from sqlspec.driver._exception_handler import BaseAsyncExceptionHandler, BaseSyncExceptionHandler
from sqlspec.driver._stream import AsyncRowStream, SyncRowStream
from sqlspec.driver._sync import SyncDriverAdapterBase
from sqlspec.exceptions import with_cause
from sqlspec.utils.logging import get_logger
from sqlspec.utils.serializers._json import from_json
from sqlspec.utils.sync_tools import exit_async_context
from sqlspec.utils.type_guards import supports_json_type

if TYPE_CHECKING:
    from sqlglot.dialects.dialect import DialectType

    from sqlspec.adapters.mysqlconnector._typing import MysqlConnectorAsyncConnection, MysqlConnectorSyncConnection
    from sqlspec.core.result._base import ArrowResult
    from sqlspec.core.statement import SQL, StatementConfig
    from sqlspec.driver._common import ExecutionResult
    from sqlspec.storage.pipeline import StorageBridgeJob, StorageDestination, StorageFormat, StorageTelemetry

__all__ = (
    "MysqlConnectorAsyncCursor",
    "MysqlConnectorAsyncDriver",
    "MysqlConnectorAsyncExceptionHandler",
    "MysqlConnectorAsyncSessionContext",
    "MysqlConnectorSyncCursor",
    "MysqlConnectorSyncDriver",
    "MysqlConnectorSyncExceptionHandler",
    "MysqlConnectorSyncSessionContext",
)

logger: Final = get_logger("sqlspec.adapters.mysqlconnector")

json_type_value = MysqlConnectorFieldType.JSON if supports_json_type(MysqlConnectorFieldType) else None
MYSQLCONNECTOR_JSON_TYPE_CODES: Final[set[int]] = {json_type_value} if json_type_value is not None else set()


@mypyc_attr(allow_interpreted_subclasses=True)
class MysqlConnectorSyncExceptionHandler(BaseSyncExceptionHandler):
    """Context manager for handling mysql-connector sync exceptions."""

    __slots__ = ()

    def _handle_exception(self, exc_type: "type[BaseException] | None", exc_val: "BaseException") -> bool:
        if exc_type is None:
            return False
        if issubclass(exc_type, MysqlConnectorError):
            self.pending_exception = create_mapped_exception(exc_val)
            return True
        return False


@mypyc_attr(allow_interpreted_subclasses=True)
class MysqlConnectorSyncDriver(SyncDriverAdapterBase):
    """MySQL/MariaDB database driver using mysql-connector sync library."""

    __slots__ = ("_cursor_options", "_data_dictionary", "_json_deserializer")
    dialect: "DialectType | None" = "mysql"

    def __init__(
        self,
        connection: "MysqlConnectorSyncConnection",
        statement_config: "StatementConfig | None" = None,
        driver_features: "dict[str, Any] | None" = None,
    ) -> None:
        if statement_config is None:
            statement_config = default_statement_config.replace(
                enable_caching=get_cache_config().compiled_cache_enabled
            )

        super().__init__(connection=connection, statement_config=statement_config, driver_features=driver_features)
        self._data_dictionary: MysqlConnectorSyncDataDictionary | None = None
        self._json_deserializer: Callable[[Any], Any] = cast(
            "Callable[[Any], Any]", self.driver_features.get("json_deserializer", from_json)
        )
        cursor_options = cast("dict[str, Any] | None", self.driver_features.get("cursor_options"))
        self._cursor_options: dict[str, Any] | None = dict(cursor_options) if cursor_options else None
        if cache_hit_hooks_unchanged(type(self), MysqlConnectorSyncDriver):
            self._cache_hit_executor = execute_cache_hit
            self._raw_select_executor = execute_raw_select_hit
            self._execute_many_hit_executor = execute_many_cache_hit
        else:
            self._cache_hit_executor = None
            self._raw_select_executor = None
            self._execute_many_hit_executor = None
        self._cache_hit_state = (self._json_deserializer, MYSQLCONNECTOR_JSON_TYPE_CODES, self._cursor_options)

    @property
    def data_dictionary(self) -> "MysqlConnectorSyncDataDictionary":
        if self._data_dictionary is None:
            self._data_dictionary = MysqlConnectorSyncDataDictionary()
        return self._data_dictionary

    def wait_for_gtid_set(self, gtid_set: str, *, timeout: float = 2.0, mariadb: bool = False) -> bool:
        """Wait for the server to apply a GTID set within a bounded timeout.

        Args:
            gtid_set: Native GTID position to await.
            timeout: Nonnegative wait duration in seconds.
            mariadb: Use MariaDB's native GTID wait function.

        Returns:
            Whether the server reached the requested position.
        """
        query = build_gtid_wait_query(gtid_set, timeout, mariadb=mariadb)
        result = self.select_value(query, (gtid_set, timeout))
        return bool(result == 0)

    def dispatch_execute(self, cursor: Any, statement: "SQL") -> "ExecutionResult":
        sql, prepared_parameters = self._compiled_sql(statement, statement.statement_config)
        sql, exec_params = prepare_execution_statement(
            sql, prepared_parameters, statement.statement_config.parameter_validator
        )
        cursor.execute(sql, exec_params)

        if statement.returns_rows() or getattr(cursor, "with_rows", False):
            fetched_data = cursor.fetchall()
            description = cursor.description or None
            row_plan = resolve_row_plan(description, MYSQLCONNECTOR_JSON_TYPE_CODES)
            deserializer = self._json_deserializer
            rows, column_names, row_format = collect_rows(fetched_data, row_plan, deserializer, logger=logger)
            column_types = _resolve_column_types(description)

            return self.create_execution_result(
                cursor,
                selected_data=rows,
                column_names=column_names,
                column_types=column_types,
                data_row_count=len(rows),
                is_select_result=True,
                row_format=row_format,
            )

        affected_rows = resolve_rowcount(cursor)
        last_id = normalize_lastrowid(cursor) if statement.operation_type == "INSERT" and affected_rows > 0 else None
        return self.create_execution_result(cursor, rowcount_override=affected_rows, last_inserted_id=last_id)

    def dispatch_execute_many(self, cursor: Any, statement: "SQL") -> "ExecutionResult":
        sql, prepared_parameters = self._compiled_sql(statement, statement.statement_config)

        sql, prepared_parameters = prepare_execute_many_statement(
            sql, prepared_parameters, statement.statement_config.parameter_validator
        )
        parameter_count = len(prepared_parameters) if isinstance(prepared_parameters, Sized) else None
        cursor.executemany(sql, prepared_parameters)

        affected_rows = resolve_many_rowcount(cursor, prepared_parameters, fallback_count=parameter_count)
        return self.create_execution_result(cursor, rowcount_override=affected_rows, is_many_result=True)

    def begin(self) -> None:
        try:
            with MysqlConnectorSyncCursor(self.connection) as cursor:
                cursor.execute("BEGIN")
        except MysqlConnectorError as e:
            raise with_cause(create_mapped_exception(e), e) from e

    def commit(self) -> None:
        try:
            self.connection.commit()
        except MysqlConnectorError as e:
            raise with_cause(create_mapped_exception(e), e) from e

    def rollback(self) -> None:
        try:
            self.connection.rollback()
        except MysqlConnectorError as e:
            raise with_cause(create_mapped_exception(e), e) from e

    def with_cursor(self, connection: "MysqlConnectorSyncConnection") -> "MysqlConnectorSyncCursor":
        return MysqlConnectorSyncCursor(connection, self._cursor_options)

    def dispatch_select_stream(self, statement: "SQL", chunk_size: int) -> "SyncRowStream[dict[str, Any]] | None":
        """Return a native mysql-connector row stream backed by an unbuffered cursor."""
        if not statement.returns_rows():
            return None
        sql, prepared_parameters = self._compiled_sql(statement, statement.statement_config)
        return SyncRowStream(
            MysqlConnectorSyncStreamSource(
                self,
                sql,
                prepared_parameters,
                chunk_size,
                MYSQLCONNECTOR_JSON_TYPE_CODES,
                self._cursor_options,
                statement_config=statement.statement_config,
            )
        )

    def handle_database_exceptions(self) -> "MysqlConnectorSyncExceptionHandler":
        return MysqlConnectorSyncExceptionHandler()

    def select_to_storage(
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
        self._require_capability("arrow_export_enabled")
        arrow_result = self._select_for_storage(statement, *parameters, statement_config=statement_config, **kwargs)
        pipeline = self._storage_pipeline()
        telemetry_payload = self._write_storage_result(
            arrow_result, destination, format_hint=format_hint, pipeline=pipeline
        )
        self._attach_partition_telemetry(telemetry_payload, partitioner)
        return self._storage_job(telemetry_payload, telemetry)

    def load_from_arrow(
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
        self._require_capability("arrow_import_enabled")
        if stage_table or conflict_keys or drop_indexes:
            return self._execute_staged_load_sync(
                table,
                source,
                raw_loader=self.load_from_arrow,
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
        arrow_table = self._coerce_arrow_table(source)
        if overwrite:
            statement = f"TRUNCATE TABLE {format_identifier(table)}"
            exc_handler = self.handle_database_exceptions()
            self._run_with_exception_handler(exc_handler, self._execute_cursor_statement_unprepared, statement)
            self._check_pending_exception(exc_handler)

        columns, records = self._arrow_table_to_rows(arrow_table)
        if records:
            needs_preparation = self._arrow_rows_need_preparation(arrow_table)
            use_infile = (
                bool(self.driver_features.get("enable_local_infile_bulk_load"))
                and not needs_preparation
                and can_use_local_infile_records(arrow_table, records)
            )
            if use_infile:
                payload = encode_records_for_local_infile(records)
                infile_dir = _resolve_local_infile_dir(self.driver_features, self.connection)
                fd, tmp_name = tempfile.mkstemp(suffix=".tsv", dir=infile_dir)
                try:
                    with os.fdopen(fd, "wb") as tmp:
                        tmp.write(payload)
                    load_sql = build_load_data_statement(table, columns)
                    exc_handler = self.handle_database_exceptions()
                    self._run_with_exception_handler(
                        exc_handler, self._execute_cursor_statement_unprepared, load_sql, (tmp_name,)
                    )
                    self._check_pending_exception(exc_handler)
                finally:
                    Path(tmp_name).unlink(missing_ok=True)
            else:
                prepared_records = (
                    self.prepare_driver_parameters(records, self.statement_config, is_many=True)
                    if needs_preparation
                    else records
                )
                insert_sql, prepared_records = prepare_execute_many_statement(
                    build_insert_statement(table, columns), prepared_records, self.statement_config.parameter_validator
                )
                exc_handler = self.handle_database_exceptions()
                self._run_with_exception_handler(
                    exc_handler, self._executemany_cursor_statement, insert_sql, prepared_records
                )
                self._check_pending_exception(exc_handler)

        telemetry_payload = self._ingest_telemetry(arrow_table)
        telemetry_payload["destination"] = table
        self._attach_partition_telemetry(telemetry_payload, partitioner)
        return self._storage_job(telemetry_payload, telemetry)

    def collect_rows(self, cursor: Any, fetched: "list[Any]") -> "tuple[list[Any], list[str], int]":
        """Collect mysql-connector sync rows for the direct execution path."""
        description = cursor.description or None
        row_plan = resolve_row_plan(description, MYSQLCONNECTOR_JSON_TYPE_CODES)
        deserializer = self._json_deserializer
        rows, column_names, _row_format = collect_rows(fetched, row_plan, deserializer, logger=logger)
        return rows, column_names, len(rows)

    def resolve_rowcount(self, cursor: Any) -> int:
        """Resolve rowcount from mysql-connector cursor for the direct execution path."""
        return resolve_rowcount(cursor)

    def _execute_cursor_statement(self, statement: str, parameters: Any = None) -> None:
        with self.with_cursor(self.connection) as cursor:
            if parameters is None:
                cursor.execute(statement)
            else:
                cursor.execute(statement, parameters)

    def _execute_cursor_statement_unprepared(self, statement: str, parameters: Any = None) -> None:
        options = self._cursor_options
        if options and options.get("prepared"):
            options = {k: v for k, v in options.items() if k != "prepared"}
        with MysqlConnectorSyncCursor(self.connection, options or None) as cursor:
            if parameters is None:
                cursor.execute(statement)
            else:
                cursor.execute(statement, parameters)

    def _executemany_cursor_statement(self, statement: str, parameters: Any) -> None:
        with self.with_cursor(self.connection) as cursor:
            cursor.executemany(statement, parameters)

    def _connection_in_transaction(self) -> bool:
        """Report whether the connector has an open transaction."""
        return bool(self.connection.in_transaction)


@mypyc_attr(allow_interpreted_subclasses=True)
class MysqlConnectorAsyncExceptionHandler(BaseAsyncExceptionHandler):
    """Async context manager for handling mysql-connector exceptions."""

    __slots__ = ()

    def _handle_exception(self, exc_type: "type[BaseException] | None", exc_val: "BaseException") -> bool:
        if exc_type is None:
            return False
        if issubclass(exc_type, MysqlConnectorError):
            self.pending_exception = create_mapped_exception(exc_val)
            return True
        return False


@mypyc_attr(allow_interpreted_subclasses=True)
class MysqlConnectorAsyncDriver(AsyncDriverAdapterBase):
    """MySQL/MariaDB database driver using mysql-connector async library."""

    __slots__ = ("_cursor_options", "_data_dictionary", "_json_deserializer")
    dialect: "DialectType | None" = "mysql"

    def __init__(
        self,
        connection: "MysqlConnectorAsyncConnection",
        statement_config: "StatementConfig | None" = None,
        driver_features: "dict[str, Any] | None" = None,
    ) -> None:
        if statement_config is None:
            statement_config = default_statement_config.replace(
                enable_caching=get_cache_config().compiled_cache_enabled
            )

        super().__init__(connection=connection, statement_config=statement_config, driver_features=driver_features)
        self._data_dictionary: MysqlConnectorAsyncDataDictionary | None = None
        self._json_deserializer: Callable[[Any], Any] = cast(
            "Callable[[Any], Any]", self.driver_features.get("json_deserializer", from_json)
        )
        cursor_options = cast("dict[str, Any] | None", self.driver_features.get("cursor_options"))
        self._cursor_options: dict[str, Any] | None = dict(cursor_options) if cursor_options else None
        if cache_hit_hooks_unchanged(type(self), MysqlConnectorAsyncDriver):
            self._cache_hit_executor = execute_cache_hit_async
            self._raw_select_executor = execute_raw_select_hit_async
            self._execute_many_hit_executor = execute_many_cache_hit_async
        else:
            self._cache_hit_executor = None
            self._raw_select_executor = None
            self._execute_many_hit_executor = None
        self._cache_hit_state = (self._json_deserializer, MYSQLCONNECTOR_JSON_TYPE_CODES, self._cursor_options)

    @property
    def data_dictionary(self) -> "MysqlConnectorAsyncDataDictionary":
        if self._data_dictionary is None:
            self._data_dictionary = MysqlConnectorAsyncDataDictionary()
        return self._data_dictionary

    async def wait_for_gtid_set(self, gtid_set: str, *, timeout: float = 2.0, mariadb: bool = False) -> bool:
        """Wait for the server to apply a GTID set within a bounded timeout.

        Args:
            gtid_set: Native GTID position to await.
            timeout: Nonnegative wait duration in seconds.
            mariadb: Use MariaDB's native GTID wait function.

        Returns:
            Whether the server reached the requested position.
        """
        query = build_gtid_wait_query(gtid_set, timeout, mariadb=mariadb)
        result = await self.select_value(query, (gtid_set, timeout))
        return bool(result == 0)

    async def dispatch_execute(self, cursor: Any, statement: "SQL") -> "ExecutionResult":
        sql, prepared_parameters = self._compiled_sql(statement, statement.statement_config)
        sql, exec_params = prepare_execution_statement(
            sql, prepared_parameters, statement.statement_config.parameter_validator
        )
        await cursor.execute(sql, exec_params)

        if statement.returns_rows() or getattr(cursor, "with_rows", False):
            fetched_data = await cursor.fetchall()
            description = cursor.description or None
            row_plan = resolve_row_plan(description, MYSQLCONNECTOR_JSON_TYPE_CODES)
            deserializer = self._json_deserializer
            rows, column_names, row_format = collect_rows(fetched_data, row_plan, deserializer, logger=logger)
            column_types = _resolve_column_types(description)

            return self.create_execution_result(
                cursor,
                selected_data=rows,
                column_names=column_names,
                column_types=column_types,
                data_row_count=len(rows),
                is_select_result=True,
                row_format=row_format,
            )

        affected_rows = resolve_rowcount(cursor)
        last_id = normalize_lastrowid(cursor) if statement.operation_type == "INSERT" and affected_rows > 0 else None
        return self.create_execution_result(cursor, rowcount_override=affected_rows, last_inserted_id=last_id)

    async def dispatch_execute_many(self, cursor: Any, statement: "SQL") -> "ExecutionResult":
        sql, prepared_parameters = self._compiled_sql(statement, statement.statement_config)

        sql, prepared_parameters = prepare_execute_many_statement(
            sql, prepared_parameters, statement.statement_config.parameter_validator
        )
        parameter_count = len(prepared_parameters) if isinstance(prepared_parameters, Sized) else None
        await cursor.executemany(sql, prepared_parameters)

        affected_rows = resolve_many_rowcount(cursor, prepared_parameters, fallback_count=parameter_count)
        return self.create_execution_result(cursor, rowcount_override=affected_rows, is_many_result=True)

    async def begin(self) -> None:
        try:
            cursor_context = MysqlConnectorAsyncCursor(self.connection)
            cursor = await cursor_context.__aenter__()
            cursor_error: BaseException | None = None
            try:
                await cursor.execute("BEGIN")
            except BaseException as exc:
                cursor_error = exc
            await exit_async_context(cursor_context, cursor_error)
        except MysqlConnectorError as e:
            raise with_cause(create_mapped_exception(e), e) from e

    async def commit(self) -> None:
        try:
            await self.connection.commit()
        except MysqlConnectorError as e:
            raise with_cause(create_mapped_exception(e), e) from e

    async def rollback(self) -> None:
        try:
            await self.connection.rollback()
        except MysqlConnectorError as e:
            raise with_cause(create_mapped_exception(e), e) from e

    def with_cursor(self, connection: "MysqlConnectorAsyncConnection") -> "MysqlConnectorAsyncCursor":
        return MysqlConnectorAsyncCursor(connection, self._cursor_options)

    def dispatch_select_stream(self, statement: "SQL", chunk_size: int) -> "AsyncRowStream[dict[str, Any]] | None":
        """Return a native mysql-connector row stream backed by an unbuffered cursor."""
        if not statement.returns_rows():
            return None
        sql, prepared_parameters = self._compiled_sql(statement, statement.statement_config)
        return AsyncRowStream(
            MysqlConnectorAsyncStreamSource(
                self,
                sql,
                prepared_parameters,
                chunk_size,
                MYSQLCONNECTOR_JSON_TYPE_CODES,
                self._cursor_options,
                statement_config=statement.statement_config,
            )
        )

    def handle_database_exceptions(self) -> "MysqlConnectorAsyncExceptionHandler":
        return MysqlConnectorAsyncExceptionHandler()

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
        self._require_capability("arrow_export_enabled")
        arrow_result = await self._select_for_storage(
            statement, *parameters, statement_config=statement_config, **kwargs
        )
        async_pipeline = self._storage_pipeline()
        telemetry_payload = await self._write_storage_result(
            arrow_result, destination, format_hint=format_hint, pipeline=async_pipeline
        )
        self._attach_partition_telemetry(telemetry_payload, partitioner)
        return self._storage_job(telemetry_payload, telemetry)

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
        self._require_capability("arrow_import_enabled")
        if stage_table or conflict_keys or drop_indexes:
            return await self._execute_staged_load_async(
                table,
                source,
                raw_loader=self.load_from_arrow,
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
        arrow_table = self._coerce_arrow_table(source)
        if overwrite:
            statement = f"TRUNCATE TABLE {format_identifier(table)}"
            exc_handler = self.handle_database_exceptions()
            await self._run_with_exception_handler(exc_handler, self._execute_cursor_statement_unprepared, statement)
            self._check_pending_exception(exc_handler)

        columns, records = self._arrow_table_to_rows(arrow_table)
        if records:
            needs_preparation = self._arrow_rows_need_preparation(arrow_table)
            use_infile = (
                bool(self.driver_features.get("enable_local_infile_bulk_load"))
                and not needs_preparation
                and can_use_local_infile_records(arrow_table, records)
            )
            if use_infile:
                await self._load_from_arrow_via_local_infile(table, columns, records)
            else:
                prepared_records = (
                    self.prepare_driver_parameters(records, self.statement_config, is_many=True)
                    if needs_preparation
                    else records
                )
                insert_sql, prepared_records = prepare_execute_many_statement(
                    build_insert_statement(table, columns), prepared_records, self.statement_config.parameter_validator
                )
                exc_handler = self.handle_database_exceptions()
                await self._run_with_exception_handler(
                    exc_handler, self._executemany_cursor_statement, insert_sql, prepared_records
                )
                self._check_pending_exception(exc_handler)

        telemetry_payload = self._ingest_telemetry(arrow_table)
        telemetry_payload["destination"] = table
        self._attach_partition_telemetry(telemetry_payload, partitioner)
        return self._storage_job(telemetry_payload, telemetry)

    def collect_rows(self, cursor: Any, fetched: "list[Any]") -> "tuple[list[Any], list[str], int]":
        """Collect mysql-connector async rows for the direct execution path."""
        description = cursor.description or None
        row_plan = resolve_row_plan(description, MYSQLCONNECTOR_JSON_TYPE_CODES)
        deserializer = self._json_deserializer
        rows, column_names, _row_format = collect_rows(fetched, row_plan, deserializer, logger=logger)
        return rows, column_names, len(rows)

    def resolve_rowcount(self, cursor: Any) -> int:
        """Resolve rowcount from mysql-connector cursor for the direct execution path."""
        return resolve_rowcount(cursor)

    async def _execute_cursor_statement(self, statement: str, parameters: Any = None) -> None:
        cursor_context = self.with_cursor(self.connection)
        cursor = await cursor_context.__aenter__()
        cursor_error: BaseException | None = None
        try:
            if parameters is None:
                await cursor.execute(statement)
            else:
                await cursor.execute(statement, parameters)
        except BaseException as exc:
            cursor_error = exc
        await exit_async_context(cursor_context, cursor_error)

    async def _execute_cursor_statement_unprepared(self, statement: str, parameters: Any = None) -> None:
        options = self._cursor_options
        if options and options.get("prepared"):
            options = {k: v for k, v in options.items() if k != "prepared"}
        cursor_context = MysqlConnectorAsyncCursor(self.connection, options or None)
        cursor = await cursor_context.__aenter__()
        cursor_error: BaseException | None = None
        try:
            if parameters is None:
                await cursor.execute(statement)
            else:
                await cursor.execute(statement, parameters)
        except BaseException as exc:
            cursor_error = exc
        await exit_async_context(cursor_context, cursor_error)

    async def _executemany_cursor_statement(self, statement: str, parameters: Any) -> None:
        cursor_context = self.with_cursor(self.connection)
        cursor = await cursor_context.__aenter__()
        cursor_error: BaseException | None = None
        try:
            await cursor.executemany(statement, parameters)
        except BaseException as exc:
            cursor_error = exc
        await exit_async_context(cursor_context, cursor_error)

    async def _load_from_arrow_via_local_infile(
        self, table: str, columns: "list[str]", records: "list[tuple[Any, ...]]"
    ) -> None:
        """Encode, write, and upload a LOCAL INFILE payload off the event loop with cancel-safe cleanup."""
        infile_dir = _resolve_local_infile_dir(self.driver_features, self.connection)
        writer = asyncio.create_task(asyncio.to_thread(_write_local_infile_tempfile, records, infile_dir))
        pending_cancellation: asyncio.CancelledError | None = None
        while not writer.done():
            try:
                await asyncio.shield(writer)
            except asyncio.CancelledError as exc:
                pending_cancellation = exc
            except BaseException:
                break
        try:
            tmp_name = writer.result()
        except BaseException:
            if pending_cancellation is not None:
                raise pending_cancellation
            raise
        load_error: BaseException | None = None
        if pending_cancellation is None:
            try:
                load_sql = build_load_data_statement(table, columns)
                exc_handler = self.handle_database_exceptions()
                await self._run_with_exception_handler(
                    exc_handler, self._execute_cursor_statement_unprepared, load_sql, (tmp_name,)
                )
                self._check_pending_exception(exc_handler)
            except BaseException as exc:
                load_error = exc
        cleanup = asyncio.create_task(asyncio.to_thread(_unlink_local_infile_tempfile, tmp_name))
        while not cleanup.done():
            try:
                await asyncio.shield(cleanup)
            except asyncio.CancelledError as exc:
                pending_cancellation = exc
        cleanup.result()
        if pending_cancellation is not None:
            raise pending_cancellation
        if load_error is not None:
            raise load_error

    def _connection_in_transaction(self) -> bool:
        """Report whether the connector has an open transaction."""
        return bool(self.connection.in_transaction)


def _resolve_local_infile_dir(driver_features: "Mapping[str, Any]", connection: Any) -> "str | None":
    """Resolve the allowed LOCAL INFILE temp directory from driver features or connection metadata."""
    configured = driver_features.get("_local_infile_in_path")
    if isinstance(configured, str) and configured:
        return configured
    conn_path = getattr(connection, "_allow_local_infile_in_path", None)
    if isinstance(conn_path, str) and conn_path:
        return conn_path
    return None


def _write_local_infile_tempfile(records: "list[tuple[Any, ...]]", directory: "str | None") -> str:
    """Encode and write a LOCAL INFILE payload into ``directory`` or the default temp directory."""
    fd, tmp_name = tempfile.mkstemp(suffix=".tsv", dir=directory)
    try:
        with os.fdopen(fd, "wb") as tmp:
            tmp.write(encode_records_for_local_infile(records))
    except BaseException:
        Path(tmp_name).unlink(missing_ok=True)
        raise
    return tmp_name


def _unlink_local_infile_tempfile(tmp_name: str) -> None:
    """Remove a temporary LOCAL INFILE payload file if it exists."""
    Path(tmp_name).unlink(missing_ok=True)


register_driver_profile("mysql-connector", driver_profile)
