"""Service base classes for SQLSpec application services."""

from contextlib import AbstractAsyncContextManager, AbstractContextManager, nullcontext
from typing import TYPE_CHECKING, Any, Generic, cast, overload

from typing_extensions import TypeVar

from sqlspec.core import CursorFilter, CursorPagination, LimitOffsetFilter, OffsetPagination
from sqlspec.driver import AsyncDriverAdapterBase, SyncDriverAdapterBase
from sqlspec.exceptions import ImproperConfigurationError
from sqlspec.service._core import (
    _async_exists,
    _async_get_one,
    _async_paginate,
    _AsyncBeginTransactionContext,
    _session_bind_key,
    _session_in_transaction,
    _sync_exists,
    _sync_get_one,
    _sync_paginate,
    _SyncBeginTransactionContext,
    _transaction_session,
    _TransactionState,
)
from sqlspec.typing import SchemaT
from sqlspec.utils.routing import RoutingContext

if TYPE_CHECKING:
    from sqlspec.builder import QueryBuilder
    from sqlspec.config import AsyncDatabaseConfig, NoPoolAsyncConfig, NoPoolSyncConfig, SyncDatabaseConfig
    from sqlspec.core.filters import StatementFilter
    from sqlspec.core.statement import Statement
    from sqlspec.loader import SQLFileLoader
    from sqlspec.typing import StatementParameters


__all__ = ("SQLSpecAsyncService", "SQLSpecSyncService")

AsyncDriverT = TypeVar("AsyncDriverT", bound=AsyncDriverAdapterBase, default=AsyncDriverAdapterBase)
SyncDriverT = TypeVar("SyncDriverT", bound=SyncDriverAdapterBase, default=SyncDriverAdapterBase)


class SQLSpecAsyncService(Generic[AsyncDriverT]):
    """Base class for asynchronous SQLSpec services.

    Config-built services acquire and release a short session for each query helper.
    Session-built services borrow the caller's session without closing it.

    Args:
        session: The caller-owned driver session, mutually exclusive with config.
        config: Database configuration used to acquire sessions per helper call.
        read_config: Optional dedicated reader configuration with the same execution mode.
        default_replica_group: Preferred replica group for read helpers.
        loader: Optional SQL file loader to expose without resolving named queries.
    """

    __slots__ = (
        "_config",
        "_default_replica_group",
        "_loader",
        "_read_config",
        "_session",
        "_transaction_key",
        "_transaction_state",
    )

    def __init__(
        self,
        session: AsyncDriverT | None = None,
        *,
        config: "AsyncDatabaseConfig[Any, Any, AsyncDriverT] | NoPoolAsyncConfig[Any, AsyncDriverT] | None" = None,
        read_config: "AsyncDatabaseConfig[Any, Any, AsyncDriverT] | NoPoolAsyncConfig[Any, AsyncDriverT] | None" = None,
        default_replica_group: str | None = None,
        loader: "SQLFileLoader | None" = None,
    ) -> None:
        _validate_service_configs(type(self).__name__, session, config, read_config, expect_async=True)
        self._read_config = read_config
        self._default_replica_group = default_replica_group
        self._session = session
        self._config = config
        self._loader = loader
        self._transaction_key = object()
        self._transaction_state: _TransactionState | None = None

    @property
    def session(self) -> AsyncDriverT:
        """Return the active transaction driver or the constructor session.

        Raises:
            ImproperConfigurationError: If a config-built service has no active transaction.
        """
        return cast("AsyncDriverT", _get_active_service_session(self._session, self._transaction_key))

    @property
    def driver(self) -> AsyncDriverT:
        """Alias for :attr:`session` matching the recipe-doc terminology."""
        return self.session

    @property
    def config(self) -> "AsyncDatabaseConfig[Any, Any, AsyncDriverT] | NoPoolAsyncConfig[Any, AsyncDriverT] | None":
        """Return the database configuration this service was built from, or None for session-bound services."""
        return self._config

    @property
    def loader(self) -> "SQLFileLoader | None":
        """Return the optional SQL file loader."""
        return self._loader

    @property
    def read_config(
        self,
    ) -> "AsyncDatabaseConfig[Any, Any, AsyncDriverT] | NoPoolAsyncConfig[Any, AsyncDriverT] | None":
        """Return the optional dedicated read configuration."""
        return self._read_config

    @property
    def default_replica_group(self) -> str | None:
        """Return the preferred replica group."""
        return self._default_replica_group

    def provide_session(
        self, session: AsyncDriverT | None = None, *, read_only: bool = False
    ) -> AbstractAsyncContextManager[AsyncDriverT]:
        """Borrow an available session or acquire a short config-owned session.

        Args:
            session: Caller-owned override, which this context does not close.
            read_only: Route pure-read helpers through a reader session.

        Returns:
            A context yielding the driver and releasing only an acquired session.
        """
        if read_only:
            return self.provide_replica_session(session)
        return cast(
            "AbstractAsyncContextManager[AsyncDriverT]",
            _provide_service_session(self._session, self._config, self._transaction_key, session),
        )

    def provide_replica_session(
        self, session: AsyncDriverT | None = None, *, replica_group: str | None = None
    ) -> AbstractAsyncContextManager[AsyncDriverT]:
        """Borrow an active writer transaction or acquire a reader session."""
        return cast(
            "AbstractAsyncContextManager[AsyncDriverT]",
            _provide_service_replica_session(self, session, replica_group=replica_group),
        )

    @overload
    async def paginate(
        self,
        statement: "Statement | QueryBuilder",
        cursor_filter: CursorFilter,
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT]",
        count_with_window: bool = False,
        session: AsyncDriverT | None = None,
        **kwargs: Any,
    ) -> CursorPagination[SchemaT]: ...

    @overload
    async def paginate(
        self,
        statement: "Statement | QueryBuilder",
        cursor_filter: CursorFilter,
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: None = None,
        count_with_window: bool = False,
        session: AsyncDriverT | None = None,
        **kwargs: Any,
    ) -> CursorPagination[dict[str, Any]]: ...

    @overload
    async def paginate(
        self,
        statement: "Statement | QueryBuilder",
        limit_offset_filter: LimitOffsetFilter,
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT]",
        count_with_window: bool = False,
        session: AsyncDriverT | None = None,
        **kwargs: Any,
    ) -> OffsetPagination[SchemaT]: ...

    @overload
    async def paginate(
        self,
        statement: "Statement | QueryBuilder",
        limit_offset_filter: LimitOffsetFilter,
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: None = None,
        count_with_window: bool = False,
        session: AsyncDriverT | None = None,
        **kwargs: Any,
    ) -> OffsetPagination[dict[str, Any]]: ...

    @overload
    async def paginate(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT]",
        count_with_window: bool = False,
        session: AsyncDriverT | None = None,
        **kwargs: Any,
    ) -> OffsetPagination[SchemaT] | CursorPagination[SchemaT]: ...

    @overload
    async def paginate(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: None = None,
        count_with_window: bool = False,
        session: AsyncDriverT | None = None,
        **kwargs: Any,
    ) -> OffsetPagination[dict[str, Any]] | CursorPagination[dict[str, Any]]: ...

    async def paginate(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT] | None" = None,
        count_with_window: bool = False,
        session: AsyncDriverT | None = None,
        **kwargs: Any,
    ) -> "OffsetPagination[SchemaT] | OffsetPagination[dict[str, Any]] | CursorPagination[SchemaT] | CursorPagination[dict[str, Any]]":
        """Execute offset or cursor pagination according to the supplied filter.

        Args:
            statement: The SQL statement or QueryBuilder instance.
            *parameters: Statement parameters or filters.
            schema_type: The schema type to map results to.
            count_with_window: Whether to use COUNT(*) OVER() for offset totals; incompatible with cursor pagination.
            session: Caller-owned driver override; no new session is acquired.
            **kwargs: Additional keyword arguments for the driver.

        Returns:
            An OffsetPagination with a total, or CursorPagination with page tokens.
        """
        borrowed = self._borrowed_read_session(session)
        return await _async_paginate(
            None if borrowed is not None else self.provide_session(session, read_only=True),
            statement,
            parameters,
            schema_type,
            count_with_window,
            kwargs,
            driver=borrowed,
        )

    @overload
    async def paginate_limit_offset(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT]",
        count_with_window: bool = False,
        session: AsyncDriverT | None = None,
        **kwargs: Any,
    ) -> OffsetPagination[SchemaT]: ...

    @overload
    async def paginate_limit_offset(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: None = None,
        count_with_window: bool = False,
        session: AsyncDriverT | None = None,
        **kwargs: Any,
    ) -> OffsetPagination[dict[str, Any]]: ...

    async def paginate_limit_offset(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT] | None" = None,
        count_with_window: bool = False,
        session: AsyncDriverT | None = None,
        **kwargs: Any,
    ) -> "OffsetPagination[SchemaT] | OffsetPagination[dict[str, Any]]":
        """Execute limit/offset pagination with an explicit result type.

        Args:
            statement: SQL statement or query builder.
            *parameters: Statement parameters and pagination filters.
            schema_type: Schema type for result conversion.
            count_with_window: Use a window function to calculate the total.
            session: Caller-owned driver override.
            **kwargs: Additional driver arguments.

        Returns:
            The limit/offset pagination result.

        Raises:
            ImproperConfigurationError: Filters conflict with the requested pagination mode.
        """
        borrowed = self._borrowed_read_session(session)
        return cast(
            "OffsetPagination[SchemaT] | OffsetPagination[dict[str, Any]]",
            await _async_paginate(
                None if borrowed is not None else self.provide_session(session, read_only=True),
                statement,
                parameters,
                schema_type,
                count_with_window,
                kwargs,
                mode="limit_offset",
                driver=borrowed,
            ),
        )

    @overload
    async def paginate_cursor(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT]",
        session: AsyncDriverT | None = None,
        **kwargs: Any,
    ) -> CursorPagination[SchemaT]: ...

    @overload
    async def paginate_cursor(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: None = None,
        session: AsyncDriverT | None = None,
        **kwargs: Any,
    ) -> CursorPagination[dict[str, Any]]: ...

    async def paginate_cursor(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT] | None" = None,
        session: AsyncDriverT | None = None,
        **kwargs: Any,
    ) -> "CursorPagination[SchemaT] | CursorPagination[dict[str, Any]]":
        """Execute cursor pagination with an explicit result type.

        Args:
            statement: SQL statement or query builder.
            *parameters: Statement parameters and pagination filters.
            schema_type: Schema type for result conversion.
            session: Caller-owned driver override.
            **kwargs: Additional driver arguments.

        Returns:
            The cursor pagination result.

        Raises:
            ImproperConfigurationError: Filters conflict with the requested pagination mode.
        """
        if "count_with_window" in kwargs:
            msg = "count_with_window is incompatible with cursor pagination"
            raise ImproperConfigurationError(msg)
        borrowed = self._borrowed_read_session(session)
        return cast(
            "CursorPagination[SchemaT] | CursorPagination[dict[str, Any]]",
            await _async_paginate(
                None if borrowed is not None else self.provide_session(session, read_only=True),
                statement,
                parameters,
                schema_type,
                False,
                kwargs,
                mode="cursor",
                driver=borrowed,
            ),
        )

    @overload
    async def get_one(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT]",
        error_message: str | None = None,
        session: AsyncDriverT | None = None,
        **kwargs: Any,
    ) -> SchemaT: ...

    @overload
    async def get_one(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: None = None,
        error_message: str | None = None,
        session: AsyncDriverT | None = None,
        **kwargs: Any,
    ) -> dict[str, Any]: ...

    @overload
    async def get_one(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT] | None" = None,
        error_message: str | None = None,
        session: AsyncDriverT | None = None,
        **kwargs: Any,
    ) -> "SchemaT | dict[str, Any]": ...

    async def get_one(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT] | None" = None,
        error_message: str | None = None,
        session: AsyncDriverT | None = None,
        **kwargs: Any,
    ) -> "SchemaT | dict[str, Any]":
        """Fetch one row or raise :class:`~sqlspec.exceptions.NotFoundError`.

        HTTP status mapping
        is the responsibility of the calling framework integration. The Litestar
        extension registers a default mapping; other framework integrations do
        not.

        Args:
            statement: The SQL statement or QueryBuilder instance.
            *parameters: Statement parameters or filters.
            schema_type: The schema type to map the row to.
            error_message: Optional message for the raised :class:`NotFoundError`.
            session: Caller-owned driver override; no new session is acquired.
            **kwargs: Additional keyword arguments for the driver.

        Returns:
            The single matched row, mapped to ``schema_type`` when provided.

        Raises:
            NotFoundError: If the query returns zero rows.
        """
        borrowed = self._borrowed_read_session(session)
        return await _async_get_one(
            None if borrowed is not None else self.provide_session(session, read_only=True),
            statement,
            parameters,
            schema_type,
            error_message,
            kwargs,
            driver=borrowed,
        )

    async def exists(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        session: AsyncDriverT | None = None,
        **kwargs: Any,
    ) -> bool:
        """Check if any rows exist for the given query.

        Args:
            statement: The SQL statement or QueryBuilder instance.
            *parameters: Statement parameters or filters.
            session: Caller-owned driver override; no new session is acquired.
            **kwargs: Additional keyword arguments for the driver.

        Returns:
            True if at least one row exists, False otherwise.
        """
        borrowed = self._borrowed_read_session(session)
        return await _async_exists(
            None if borrowed is not None else self.provide_session(session, read_only=True),
            statement,
            parameters,
            kwargs,
            driver=borrowed,
        )

    async def begin(self, *, session: AsyncDriverT | None = None) -> None:
        """Begin a database transaction on the underlying session.

        Args:
            session: Caller-owned driver override for manual transaction control.
        """
        await (session if session is not None else self.session).begin()

    async def commit(self, *, session: AsyncDriverT | None = None) -> None:
        """Commit the current database transaction.

        Args:
            session: Caller-owned driver override for manual transaction control.
        """
        await (session if session is not None else self.session).commit()

    async def rollback(self, *, session: AsyncDriverT | None = None) -> None:
        """Roll back the current database transaction.

        Args:
            session: Caller-owned driver override for manual transaction control.
        """
        await (session if session is not None else self.session).rollback()

    def begin_transaction(self) -> "_AsyncBeginTransactionContext[AsyncDriverT]":
        """Context manager that commits on success and rolls back on error.

        Nested blocks run in a savepoint on the outer session.

        Returns:
            The underlying driver session bound to the active transaction.
        """
        return _AsyncBeginTransactionContext(self)

    def _borrowed_read_session(self, session: AsyncDriverT | None) -> AsyncDriverT | None:
        return cast("AsyncDriverT | None", _get_borrowed_read_session(self, SQLSpecAsyncService, session))


class SQLSpecSyncService(Generic[SyncDriverT]):
    """Base class for synchronous SQLSpec services.

    Config-built services acquire and release a short session for each query helper.
    Session-built services borrow the caller's session without closing it.

    Args:
        session: The caller-owned driver session, mutually exclusive with config.
        config: Database configuration used to acquire sessions per helper call.
        read_config: Optional dedicated reader configuration with the same execution mode.
        default_replica_group: Preferred replica group for read helpers.
        loader: Optional SQL file loader to expose without resolving named queries.
    """

    __slots__ = (
        "_config",
        "_default_replica_group",
        "_loader",
        "_read_config",
        "_session",
        "_transaction_key",
        "_transaction_state",
    )

    def __init__(
        self,
        session: SyncDriverT | None = None,
        *,
        config: "SyncDatabaseConfig[Any, Any, SyncDriverT] | NoPoolSyncConfig[Any, SyncDriverT] | None" = None,
        read_config: "SyncDatabaseConfig[Any, Any, SyncDriverT] | NoPoolSyncConfig[Any, SyncDriverT] | None" = None,
        default_replica_group: str | None = None,
        loader: "SQLFileLoader | None" = None,
    ) -> None:
        _validate_service_configs(type(self).__name__, session, config, read_config, expect_async=False)
        self._read_config = read_config
        self._default_replica_group = default_replica_group
        self._session = session
        self._config = config
        self._loader = loader
        self._transaction_key = object()
        self._transaction_state: _TransactionState | None = None

    @property
    def session(self) -> SyncDriverT:
        """Return the active transaction driver or the constructor session.

        Raises:
            ImproperConfigurationError: If a config-built service has no active transaction.
        """
        return cast("SyncDriverT", _get_active_service_session(self._session, self._transaction_key))

    @property
    def driver(self) -> SyncDriverT:
        """Alias for :attr:`session` matching the recipe-doc terminology."""
        return self.session

    @property
    def config(self) -> "SyncDatabaseConfig[Any, Any, SyncDriverT] | NoPoolSyncConfig[Any, SyncDriverT] | None":
        """Return the database configuration this service was built from, or None for session-bound services."""
        return self._config

    @property
    def loader(self) -> "SQLFileLoader | None":
        """Return the optional SQL file loader."""
        return self._loader

    @property
    def read_config(self) -> "SyncDatabaseConfig[Any, Any, SyncDriverT] | NoPoolSyncConfig[Any, SyncDriverT] | None":
        """Return the optional dedicated read configuration."""
        return self._read_config

    @property
    def default_replica_group(self) -> str | None:
        """Return the preferred replica group."""
        return self._default_replica_group

    def provide_session(
        self, session: SyncDriverT | None = None, *, read_only: bool = False
    ) -> AbstractContextManager[SyncDriverT]:
        """Borrow an available session or acquire a short config-owned session.

        Args:
            session: Caller-owned override, which this context does not close.
            read_only: Route pure-read helpers through a reader session.

        Returns:
            A context yielding the driver and releasing only an acquired session.
        """
        if read_only:
            return self.provide_replica_session(session)
        return cast(
            "AbstractContextManager[SyncDriverT]",
            _provide_service_session(self._session, self._config, self._transaction_key, session),
        )

    def provide_replica_session(
        self, session: SyncDriverT | None = None, *, replica_group: str | None = None
    ) -> AbstractContextManager[SyncDriverT]:
        """Borrow an active writer transaction or acquire a reader session."""
        return cast(
            "AbstractContextManager[SyncDriverT]",
            _provide_service_replica_session(self, session, replica_group=replica_group),
        )

    @overload
    def paginate(
        self,
        statement: "Statement | QueryBuilder",
        cursor_filter: CursorFilter,
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT]",
        count_with_window: bool = False,
        session: SyncDriverT | None = None,
        **kwargs: Any,
    ) -> CursorPagination[SchemaT]: ...

    @overload
    def paginate(
        self,
        statement: "Statement | QueryBuilder",
        cursor_filter: CursorFilter,
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: None = None,
        count_with_window: bool = False,
        session: SyncDriverT | None = None,
        **kwargs: Any,
    ) -> CursorPagination[dict[str, Any]]: ...

    @overload
    def paginate(
        self,
        statement: "Statement | QueryBuilder",
        limit_offset_filter: LimitOffsetFilter,
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT]",
        count_with_window: bool = False,
        session: SyncDriverT | None = None,
        **kwargs: Any,
    ) -> OffsetPagination[SchemaT]: ...

    @overload
    def paginate(
        self,
        statement: "Statement | QueryBuilder",
        limit_offset_filter: LimitOffsetFilter,
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: None = None,
        count_with_window: bool = False,
        session: SyncDriverT | None = None,
        **kwargs: Any,
    ) -> OffsetPagination[dict[str, Any]]: ...

    @overload
    def paginate(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT]",
        count_with_window: bool = False,
        session: SyncDriverT | None = None,
        **kwargs: Any,
    ) -> OffsetPagination[SchemaT] | CursorPagination[SchemaT]: ...

    @overload
    def paginate(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: None = None,
        count_with_window: bool = False,
        session: SyncDriverT | None = None,
        **kwargs: Any,
    ) -> OffsetPagination[dict[str, Any]] | CursorPagination[dict[str, Any]]: ...

    def paginate(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT] | None" = None,
        count_with_window: bool = False,
        session: SyncDriverT | None = None,
        **kwargs: Any,
    ) -> "OffsetPagination[SchemaT] | OffsetPagination[dict[str, Any]] | CursorPagination[SchemaT] | CursorPagination[dict[str, Any]]":
        """Execute offset or cursor pagination according to the supplied filter.

        Args:
            statement: The SQL statement or QueryBuilder instance.
            *parameters: Statement parameters or filters.
            schema_type: The schema type to map results to.
            count_with_window: Whether to use COUNT(*) OVER() for offset totals; incompatible with cursor pagination.
            session: Caller-owned driver override; no new session is acquired.
            **kwargs: Additional keyword arguments for the driver.

        Returns:
            An OffsetPagination with a total, or CursorPagination with page tokens.
        """
        borrowed = self._borrowed_read_session(session)
        return _sync_paginate(
            None if borrowed is not None else self.provide_session(session, read_only=True),
            statement,
            parameters,
            schema_type,
            count_with_window,
            kwargs,
            driver=borrowed,
        )

    @overload
    def paginate_limit_offset(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT]",
        count_with_window: bool = False,
        session: SyncDriverT | None = None,
        **kwargs: Any,
    ) -> OffsetPagination[SchemaT]: ...

    @overload
    def paginate_limit_offset(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: None = None,
        count_with_window: bool = False,
        session: SyncDriverT | None = None,
        **kwargs: Any,
    ) -> OffsetPagination[dict[str, Any]]: ...

    def paginate_limit_offset(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT] | None" = None,
        count_with_window: bool = False,
        session: SyncDriverT | None = None,
        **kwargs: Any,
    ) -> "OffsetPagination[SchemaT] | OffsetPagination[dict[str, Any]]":
        """Execute limit/offset pagination with an explicit result type.

        Args:
            statement: SQL statement or query builder.
            *parameters: Statement parameters and pagination filters.
            schema_type: Schema type for result conversion.
            count_with_window: Use a window function to calculate the total.
            session: Caller-owned driver override.
            **kwargs: Additional driver arguments.

        Returns:
            The limit/offset pagination result.

        Raises:
            ImproperConfigurationError: Filters conflict with the requested pagination mode.
        """
        borrowed = self._borrowed_read_session(session)
        return cast(
            "OffsetPagination[SchemaT] | OffsetPagination[dict[str, Any]]",
            _sync_paginate(
                None if borrowed is not None else self.provide_session(session, read_only=True),
                statement,
                parameters,
                schema_type,
                count_with_window,
                kwargs,
                mode="limit_offset",
                driver=borrowed,
            ),
        )

    @overload
    def paginate_cursor(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT]",
        session: SyncDriverT | None = None,
        **kwargs: Any,
    ) -> CursorPagination[SchemaT]: ...

    @overload
    def paginate_cursor(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: None = None,
        session: SyncDriverT | None = None,
        **kwargs: Any,
    ) -> CursorPagination[dict[str, Any]]: ...

    def paginate_cursor(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT] | None" = None,
        session: SyncDriverT | None = None,
        **kwargs: Any,
    ) -> "CursorPagination[SchemaT] | CursorPagination[dict[str, Any]]":
        """Execute cursor pagination with an explicit result type.

        Args:
            statement: SQL statement or query builder.
            *parameters: Statement parameters and pagination filters.
            schema_type: Schema type for result conversion.
            session: Caller-owned driver override.
            **kwargs: Additional driver arguments.

        Returns:
            The cursor pagination result.

        Raises:
            ImproperConfigurationError: Filters conflict with the requested pagination mode.
        """
        if "count_with_window" in kwargs:
            msg = "count_with_window is incompatible with cursor pagination"
            raise ImproperConfigurationError(msg)
        borrowed = self._borrowed_read_session(session)
        return cast(
            "CursorPagination[SchemaT] | CursorPagination[dict[str, Any]]",
            _sync_paginate(
                None if borrowed is not None else self.provide_session(session, read_only=True),
                statement,
                parameters,
                schema_type,
                False,
                kwargs,
                mode="cursor",
                driver=borrowed,
            ),
        )

    @overload
    def get_one(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT]",
        error_message: str | None = None,
        session: SyncDriverT | None = None,
        **kwargs: Any,
    ) -> SchemaT: ...

    @overload
    def get_one(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: None = None,
        error_message: str | None = None,
        session: SyncDriverT | None = None,
        **kwargs: Any,
    ) -> dict[str, Any]: ...

    @overload
    def get_one(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT] | None" = None,
        error_message: str | None = None,
        session: SyncDriverT | None = None,
        **kwargs: Any,
    ) -> "SchemaT | dict[str, Any]": ...

    def get_one(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT] | None" = None,
        error_message: str | None = None,
        session: SyncDriverT | None = None,
        **kwargs: Any,
    ) -> "SchemaT | dict[str, Any]":
        """Fetch one row or raise :class:`~sqlspec.exceptions.NotFoundError`.

        HTTP status mapping
        is the responsibility of the calling framework integration. The Litestar
        extension registers a default mapping; other framework integrations do
        not.

        Args:
            statement: The SQL statement or QueryBuilder instance.
            *parameters: Statement parameters or filters.
            schema_type: The schema type to map the row to.
            error_message: Optional message for the raised :class:`NotFoundError`.
            session: Caller-owned driver override; no new session is acquired.
            **kwargs: Additional keyword arguments for the driver.

        Returns:
            The single matched row, mapped to ``schema_type`` when provided.

        Raises:
            NotFoundError: If the query returns zero rows.
        """
        borrowed = self._borrowed_read_session(session)
        return _sync_get_one(
            None if borrowed is not None else self.provide_session(session, read_only=True),
            statement,
            parameters,
            schema_type,
            error_message,
            kwargs,
            driver=borrowed,
        )

    def exists(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        session: SyncDriverT | None = None,
        **kwargs: Any,
    ) -> bool:
        """Check if any rows exist for the given query.

        Args:
            statement: The SQL statement or QueryBuilder instance.
            *parameters: Statement parameters or filters.
            session: Caller-owned driver override; no new session is acquired.
            **kwargs: Additional keyword arguments for the driver.

        Returns:
            True if at least one row exists, False otherwise.
        """
        borrowed = self._borrowed_read_session(session)
        return _sync_exists(
            None if borrowed is not None else self.provide_session(session, read_only=True),
            statement,
            parameters,
            kwargs,
            driver=borrowed,
        )

    def begin(self, *, session: SyncDriverT | None = None) -> None:
        """Begin a database transaction on the underlying session.

        Args:
            session: Caller-owned driver override for manual transaction control.
        """
        (session if session is not None else self.session).begin()

    def commit(self, *, session: SyncDriverT | None = None) -> None:
        """Commit the current database transaction.

        Args:
            session: Caller-owned driver override for manual transaction control.
        """
        (session if session is not None else self.session).commit()

    def rollback(self, *, session: SyncDriverT | None = None) -> None:
        """Roll back the current database transaction.

        Args:
            session: Caller-owned driver override for manual transaction control.
        """
        (session if session is not None else self.session).rollback()

    def begin_transaction(self) -> "_SyncBeginTransactionContext[SyncDriverT]":
        """Context manager that commits on success and rolls back on error.

        Nested blocks run in a savepoint on the outer session.

        Returns:
            The underlying driver session bound to the active transaction.
        """
        return _SyncBeginTransactionContext(self)

    def _borrowed_read_session(self, session: SyncDriverT | None) -> SyncDriverT | None:
        return cast("SyncDriverT | None", _get_borrowed_read_session(self, SQLSpecSyncService, session))


def _validate_service_configs(
    service_name: str, session: Any, config: Any, read_config: Any, *, expect_async: bool
) -> None:
    if (session is None) == (config is None):
        msg = "Provide exactly one of session or config."
        raise ImproperConfigurationError(msg)
    if config is not None and bool(config.is_async) is not expect_async:
        mode = "an async" if expect_async else "a sync"
        msg = f"{service_name} requires {mode} database config."
        raise ImproperConfigurationError(msg)
    if read_config is not None and bool(read_config.is_async) is not expect_async:
        msg = "Reader configuration must match the service execution mode"
        raise ImproperConfigurationError(msg)


def _get_active_service_session(bound_session: Any, transaction_key: object) -> Any:
    if bound_session is not None:
        return bound_session
    active = _transaction_session(transaction_key)
    if active is None:
        msg = "No session is available; use begin_transaction() or pass session=."
        raise ImproperConfigurationError(msg)
    return active


def _provide_service_session(bound_session: Any, config: Any, transaction_key: object, session: Any) -> Any:
    if session is not None:
        return nullcontext(session)
    if bound_session is not None:
        return nullcontext(bound_session)
    active = _transaction_session(transaction_key)
    if active is not None:
        return nullcontext(active)
    if config is not None:
        return config.provide_session()
    msg = "No session or config is available to provide a session."
    raise ImproperConfigurationError(msg)


def _provide_service_replica_session(service: Any, session: Any, *, replica_group: str | None = None) -> Any:
    if session is not None:
        return nullcontext(session)
    active = _transaction_session(service._transaction_key)
    if active is not None:
        return nullcontext(active)
    if service._session is not None and service._config is None and service._read_config is None:
        return nullcontext(service._session)
    if service._session is not None and _session_in_transaction(service._session):
        return nullcontext(service._session)
    group = replica_group if replica_group is not None else service._default_replica_group
    writer_bind = (
        service._config.bind_key
        if service._config is not None
        else (_session_bind_key(service._session) if service._session is not None else None)
    )
    entry = RoutingContext.get_entry(writer_bind)
    if replica_group is None and entry is not None and (entry.mode == "primary" or entry.pinned_by_write):
        return service.provide_session()
    target = service._read_config if service._read_config is not None else service._config
    if target is not None:
        if service._read_config is not None and not target.supports_read_routing and group is None:
            return target.provide_session()
        return target.provide_replica_session(replica_group=group)
    msg = "No session or config is available to provide a read session"
    raise ImproperConfigurationError(msg)


def _get_borrowed_read_session(service: Any, base_service_type: type[Any], session: Any) -> Any:
    service_type = type(service)
    if (
        service_type.provide_session is not base_service_type.provide_session
        or service_type.provide_replica_session is not base_service_type.provide_replica_session
    ):
        return None
    if session is not None:
        return session
    active = _transaction_session(service._transaction_key)
    if active is not None:
        return active
    if service._session is not None:
        if service._config is None and service._read_config is None:
            return service._session
        if _session_in_transaction(service._session):
            return service._session
    return None
