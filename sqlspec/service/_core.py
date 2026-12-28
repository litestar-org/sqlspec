"""Compiled query and transaction runtime for the Python service bases."""

import asyncio
from contextlib import AbstractAsyncContextManager, AbstractContextManager, AsyncExitStack, ExitStack
from contextvars import ContextVar, Token
from threading import get_ident
from typing import TYPE_CHECKING, Any, Final, Generic, Literal, TypeAlias, cast, final

from typing_extensions import TypeVar

from sqlspec.core._pagination import CursorPagination, OffsetPagination
from sqlspec.core.filters import CursorFilter, LimitOffsetFilter, OrderByFilter, find_filter
from sqlspec.core.statement import SQL
from sqlspec.driver._async import AsyncDriverAdapterBase
from sqlspec.driver._deferred import DeferredAsyncSession
from sqlspec.driver._routing import AsyncRoutingSession, SyncRoutingSession
from sqlspec.driver._sync import SyncDriverAdapterBase
from sqlspec.exceptions import DataError, ImproperConfigurationError, InvalidCursorError, NotFoundError, with_cause
from sqlspec.utils.logging import get_logger
from sqlspec.utils.routing import RoutingContext
from sqlspec.utils.sync_tools import exit_async_context

if TYPE_CHECKING:
    from types import TracebackType

    from sqlspec.builder._base import QueryBuilder
    from sqlspec.core.filters import StatementFilter
    from sqlspec.core.statement import Statement
    from sqlspec.service._base import SQLSpecAsyncService, SQLSpecSyncService
    from sqlspec.typing import SchemaT, StatementParameters

__all__ = (
    "_AsyncBeginTransactionContext",
    "_SyncBeginTransactionContext",
    "_TransactionState",
    "_async_exists",
    "_async_get_one",
    "_async_paginate",
    "_async_paginate_cursor",
    "_cursor_pagination_parameters",
    "_session_bind_key",
    "_session_in_transaction",
    "_session_in_transaction_async",
    "_sync_exists",
    "_sync_get_one",
    "_sync_paginate",
    "_sync_paginate_cursor",
    "_transaction_session",
)

_AsyncSessionDriver: TypeAlias = AsyncDriverAdapterBase | AsyncRoutingSession[Any] | DeferredAsyncSession
_SyncSessionDriver: TypeAlias = SyncDriverAdapterBase | SyncRoutingSession[Any]
_TransactionDriver: TypeAlias = (
    AsyncDriverAdapterBase | SyncDriverAdapterBase | AsyncRoutingSession[Any] | SyncRoutingSession[Any]
)

AsyncDriverT = TypeVar("AsyncDriverT", bound=_AsyncSessionDriver, default=AsyncDriverAdapterBase)
SyncDriverT = TypeVar("SyncDriverT", bound=_SyncSessionDriver, default=SyncDriverAdapterBase)

_INVALID_CURSOR_VALUE_MESSAGE: Final[str] = "Invalid pagination cursor: value does not match the ordering column"
_EXISTS_LIMIT_FILTER: Final[LimitOffsetFilter] = LimitOffsetFilter(limit=1, offset=0)
_MISSING_SESSION_MESSAGE: Final[str] = "No session context or driver was provided."

logger: Final = get_logger("sqlspec.service")


@final
class _TransactionState:
    __slots__ = ("driver", "origin", "owner")

    def __init__(self, driver: _TransactionDriver) -> None:
        self.driver: _TransactionDriver | None = driver
        self.owner = _execution_owner()
        self.origin = _owner_identity(self.owner)


_TRANSACTIONS: Final[ContextVar[dict[object, _TransactionState] | None]] = ContextVar(
    "sqlspec_service_transactions", default=None
)


@final
class _AsyncBeginTransactionContext(Generic[AsyncDriverT]):
    __slots__ = ("_nested", "_service", "_stack", "_state")

    def __init__(self, service: "SQLSpecAsyncService[Any]") -> None:
        self._service = service
        self._stack: AsyncExitStack | None = None
        self._state: _TransactionState | None = None
        self._nested: Any = None

    async def __aenter__(self) -> AsyncDriverT:
        service = self._service
        if service._config is None:
            active = _session_transaction(service._transaction_state)
            raw_session: Any = service._session if service._session is not None else service.session
            session: Any = await raw_session.resolve() if isinstance(raw_session, DeferredAsyncSession) else raw_session
            if isinstance(session, AsyncRoutingSession):
                nested: Any = session.transaction()
                await nested.__aenter__()
                self._nested = nested
                if active is None:
                    state = _TransactionState(session)
                    service._transaction_state = state
                    self._state = state
                return cast("AsyncDriverT", session)
            if active is not None or session._transaction_depth > 0:
                nested = session.transaction()
                await nested.__aenter__()
                self._nested = nested
                if active is None:
                    state = _TransactionState(session)
                    service._transaction_state = state
                    self._state = state
                return cast("AsyncDriverT", session)
            if not await _session_in_transaction_async(session):
                await service.begin()
            session._transaction_depth += 1
            state = _TransactionState(session)
            service._transaction_state = state
            self._state = state
            return cast("AsyncDriverT", session)
        key = service._transaction_key
        live = _live_transaction(key)
        if live is not None:
            driver = cast("AsyncDriverT", live.driver)
            nested = driver.transaction()
            await nested.__aenter__()
            self._nested = nested
            return driver
        stack = AsyncExitStack()
        enter_error: BaseException | None = None
        entered: Any = None
        bound_state: _TransactionState | None = None
        try:
            raw_entered: Any = await stack.enter_async_context(service.provide_session())
            session = await raw_entered.resolve() if isinstance(raw_entered, DeferredAsyncSession) else raw_entered
            entered = session
            await stack.enter_async_context(session.transaction())
            bound_state, token = _bind_transaction(key, session)
            stack.callback(_release_transaction, bound_state, token)
        except BaseException as exc:
            enter_error = exc
        if enter_error is not None or entered is None or bound_state is None:
            if enter_error is None:
                msg = "Service transaction did not open a session"
                enter_error = RuntimeError(msg)
            await stack.__aexit__(type(enter_error), enter_error, enter_error.__traceback__)
            raise enter_error
        self._stack = stack
        self._state = bound_state
        return cast("AsyncDriverT", entered)

    async def __aexit__(
        self, exc_type: "type[BaseException] | None", exc: "BaseException | None", traceback: "TracebackType | None"
    ) -> "Literal[False]":
        service = self._service
        nested = self._nested
        state = self._state
        stack = self._stack
        self._nested = None
        self._state = None
        self._stack = None
        if nested is not None:
            try:
                await nested.__aexit__(exc_type, exc, traceback)
                return False
            finally:
                if state is not None:
                    state.driver = None
                    if service._transaction_state is state:
                        service._transaction_state = None
        if stack is not None:
            await stack.__aexit__(exc_type, exc, traceback)
            if exc_type is None:
                RoutingContext.mark_write(service._config.bind_key if service._config is not None else None)
            return False
        if state is None:
            return False
        session = cast("AsyncDriverAdapterBase", state.driver)
        try:
            if exc_type is not None:
                await service.rollback()
                return False
            commit_error: BaseException | None = None
            try:
                await service.commit()
                RoutingContext.mark_write(_session_bind_key(session))
            except BaseException as error:
                commit_error = error
            if commit_error is not None:
                try:
                    await service.rollback()
                except Exception:
                    logger.debug("Rollback after a failed commit also failed", exc_info=True)
                raise commit_error
            return False
        finally:
            if session._transaction_depth > 0:
                session._transaction_depth -= 1
            state.driver = None
            if service._transaction_state is state:
                service._transaction_state = None


@final
class _SyncBeginTransactionContext(Generic[SyncDriverT]):
    __slots__ = ("_nested", "_service", "_stack", "_state")

    def __init__(self, service: "SQLSpecSyncService[Any]") -> None:
        self._service = service
        self._stack: ExitStack | None = None
        self._state: _TransactionState | None = None
        self._nested: Any = None

    def __enter__(self) -> SyncDriverT:
        service = self._service
        if service._config is None:
            active = _session_transaction(service._transaction_state)
            session: Any = service._session if service._session is not None else service.session
            if isinstance(session, SyncRoutingSession):
                nested: Any = session.transaction()
                nested.__enter__()
                self._nested = nested
                if active is None:
                    state = _TransactionState(session)
                    service._transaction_state = state
                    self._state = state
                return cast("SyncDriverT", session)
            if active is not None or session._transaction_depth > 0:
                nested = session.transaction()
                nested.__enter__()
                self._nested = nested
                if active is None:
                    state = _TransactionState(session)
                    service._transaction_state = state
                    self._state = state
                return cast("SyncDriverT", session)
            if not _connection_in_transaction(session):
                service.begin()
            session._transaction_depth += 1
            state = _TransactionState(session)
            service._transaction_state = state
            self._state = state
            return cast("SyncDriverT", session)
        key = service._transaction_key
        live = _live_transaction(key)
        if live is not None:
            driver = cast("SyncDriverT", live.driver)
            nested = driver.transaction()
            nested.__enter__()
            self._nested = nested
            return driver
        stack = ExitStack()
        enter_error: BaseException | None = None
        entered: Any = None
        bound_state: _TransactionState | None = None
        try:
            driver = stack.enter_context(service.provide_session())
            entered = driver
            stack.enter_context(driver.transaction())
            bound_state, token = _bind_transaction(key, driver)
            stack.callback(_release_transaction, bound_state, token)
        except BaseException as exc:
            enter_error = exc
        if enter_error is not None or entered is None or bound_state is None:
            if enter_error is None:
                msg = "Service transaction did not open a session"
                enter_error = RuntimeError(msg)
            stack.__exit__(type(enter_error), enter_error, enter_error.__traceback__)
            raise enter_error
        self._stack = stack
        self._state = bound_state
        return cast("SyncDriverT", entered)

    def __exit__(
        self, exc_type: "type[BaseException] | None", exc: "BaseException | None", traceback: "TracebackType | None"
    ) -> "Literal[False]":
        service = self._service
        nested = self._nested
        state = self._state
        stack = self._stack
        self._nested = None
        self._state = None
        self._stack = None
        if nested is not None:
            try:
                nested.__exit__(exc_type, exc, traceback)
                return False
            finally:
                if state is not None:
                    state.driver = None
                    if service._transaction_state is state:
                        service._transaction_state = None
        if stack is not None:
            stack.__exit__(exc_type, exc, traceback)
            if exc_type is None:
                RoutingContext.mark_write(service._config.bind_key if service._config is not None else None)
            return False
        if state is None:
            return False
        session = cast("SyncDriverAdapterBase", state.driver)
        try:
            if exc_type is not None:
                service.rollback()
                return False
            commit_error: BaseException | None = None
            try:
                service.commit()
                RoutingContext.mark_write(_session_bind_key(session))
            except BaseException as error:
                commit_error = error
            if commit_error is not None:
                try:
                    service.rollback()
                except Exception:
                    logger.debug("Rollback after a failed commit also failed", exc_info=True)
                raise commit_error
            return False
        finally:
            if session._transaction_depth > 0:
                session._transaction_depth -= 1
            state.driver = None
            if service._transaction_state is state:
                service._transaction_state = None


def _session_bind_key(session: Any) -> str | None:
    """Resolve the session bind key without lazily instantiating observability."""
    if isinstance(session, DeferredAsyncSession):
        resolved = session._current()
        if resolved is not None:
            session = resolved
        else:
            config = getattr(session, "_config", None)
            return cast("str | None", config.bind_key) if config is not None else None
    runtime = getattr(session, "_observability", None)
    if runtime is not None:
        return cast("str | None", runtime.bind_key)
    config = getattr(session, "_config", None)
    if config is not None:
        return cast("str | None", config.bind_key)
    return None


def _session_in_transaction(session: Any) -> bool:
    """Return whether a driver, deferred, or routing session is currently inside a transaction."""
    if isinstance(session, DeferredAsyncSession):
        resolved = session._current()
        if resolved is None:
            return False
        session = resolved
    if isinstance(session, (AsyncDriverAdapterBase, SyncDriverAdapterBase)):
        return session._transaction_depth > 0 or _connection_in_transaction(session)
    in_transaction = getattr(session, "in_transaction", None)
    if callable(in_transaction):
        return bool(in_transaction())
    if getattr(session, "_transaction_depth", 0) > 0:
        return True
    conn_in_tx = getattr(session, "_connection_in_transaction", None)
    if callable(conn_in_tx):
        try:
            return bool(conn_in_tx())
        except NotImplementedError:
            return False
    return False


async def _session_in_transaction_async(session: Any) -> bool:
    """Return whether an async driver, deferred, or routing session is inside a transaction."""
    if isinstance(session, DeferredAsyncSession):
        resolved = session._current()
        if resolved is None:
            return False
        session = resolved
    if isinstance(session, (AsyncDriverAdapterBase, SyncDriverAdapterBase)):
        if session._transaction_depth > 0 or _connection_in_transaction(session):
            return True
        if isinstance(session, AsyncDriverAdapterBase):
            return await _connection_in_transaction_async(session)
        return False
    if isinstance(session, AsyncRoutingSession):
        primary = session._primary_driver
        if primary is None:
            return False
        return await _session_in_transaction_async(primary)
    in_transaction = getattr(session, "in_transaction", None)
    if callable(in_transaction):
        return bool(in_transaction())
    if getattr(session, "_transaction_depth", 0) > 0:
        return True
    conn_in_tx = getattr(session, "_connection_in_transaction", None)
    if callable(conn_in_tx):
        try:
            if bool(conn_in_tx()):
                return True
        except NotImplementedError:
            pass
    conn_in_tx_async = getattr(session, "_connection_in_transaction_async", None)
    if callable(conn_in_tx_async):
        try:
            async_result: Any = conn_in_tx_async()
            return bool(await async_result)
        except NotImplementedError:
            return False
    return False


def _transaction_session(key: object) -> _TransactionDriver | None:
    state = _active_transaction(key)
    return None if state is None else state.driver


def _cursor_pagination_parameters(
    statement: "Statement | QueryBuilder", parameters: "tuple[StatementParameters | StatementFilter, ...]"
) -> "tuple[Statement | QueryBuilder, tuple[StatementParameters | StatementFilter, ...]] | None":
    pending = statement.filters if isinstance(statement, SQL) else []
    filters = (*pending, *parameters)
    cursor_filter = find_filter(CursorFilter, filters)
    if cursor_filter is None:
        return None
    if any(isinstance(value, (LimitOffsetFilter, OrderByFilter)) for value in filters):
        msg = "CursorFilter owns ordering and limits; remove OrderByFilter/LimitOffsetFilter"
        raise ImproperConfigurationError(msg)
    if sum(isinstance(value, CursorFilter) for value in filters) != 1:
        msg = "paginate() requires exactly one CursorFilter"
        raise ImproperConfigurationError(msg)
    if pending and isinstance(statement, SQL):
        statement, _ = statement._take_pending_filters()
    return statement, (*(value for value in filters if not isinstance(value, CursorFilter)), cursor_filter)


async def _async_paginate(
    context: AbstractAsyncContextManager[Any] | None,
    statement: "Statement | QueryBuilder",
    parameters: "tuple[StatementParameters | StatementFilter, ...]",
    schema_type: "type[SchemaT] | None",
    count_with_window: bool,
    kwargs: dict[str, Any],
    mode: Literal["limit_offset", "cursor"] | None = None,
    *,
    driver: _AsyncSessionDriver | None = None,
) -> "OffsetPagination[SchemaT] | OffsetPagination[dict[str, Any]] | CursorPagination[SchemaT] | CursorPagination[dict[str, Any]]":
    """Execute the async service paginate operation in the supplied session context."""
    cursor_parameters = _cursor_pagination_parameters(statement, parameters)
    if mode == "cursor" and cursor_parameters is None:
        msg = "paginate_cursor() requires a CursorFilter"
        raise ImproperConfigurationError(msg)
    if mode == "limit_offset" and cursor_parameters is not None:
        msg = "paginate_limit_offset() does not accept CursorFilter"
        raise ImproperConfigurationError(msg)
    if cursor_parameters is not None:
        if count_with_window:
            msg = "count_with_window is incompatible with cursor pagination"
            raise ImproperConfigurationError(msg)
        statement, parameters = cursor_parameters
        return await _async_paginate_cursor(context, statement, parameters, schema_type, kwargs, driver=driver)
    items: Any = None
    total = 0
    if driver is not None:
        resolved_driver = await driver.resolve() if isinstance(driver, DeferredAsyncSession) else driver
        items, total = await resolved_driver.select_with_total(
            statement, *parameters, schema_type=schema_type, count_with_window=count_with_window, **kwargs
        )
    else:
        if context is None:
            raise ImproperConfigurationError(_MISSING_SESSION_MESSAGE)
        entered = await context.__aenter__()
        page_error: BaseException | None = None
        try:
            resolved_driver = await entered.resolve() if isinstance(entered, DeferredAsyncSession) else entered
            items, total = await resolved_driver.select_with_total(
                statement, *parameters, schema_type=schema_type, count_with_window=count_with_window, **kwargs
            )
        except BaseException as caught:
            page_error = caught
        await exit_async_context(context, page_error)
    pending = statement.filters if isinstance(statement, SQL) else []
    limit_offset: LimitOffsetFilter | None = find_filter(LimitOffsetFilter, (*pending, *parameters))

    return OffsetPagination(
        items=cast("list[Any]", items),
        limit=limit_offset.limit if limit_offset is not None else len(items),
        offset=limit_offset.offset if limit_offset is not None else 0,
        total=total,
    )


async def _async_paginate_cursor(
    context: AbstractAsyncContextManager[Any] | None,
    statement: "Statement | QueryBuilder",
    parameters: "tuple[StatementParameters | StatementFilter, ...]",
    schema_type: "type[SchemaT] | None",
    kwargs: dict[str, Any],
    *,
    driver: _AsyncSessionDriver | None = None,
) -> "CursorPagination[SchemaT] | CursorPagination[dict[str, Any]]":
    """Execute cursor pagination inside the supplied service session context."""
    cursor_filter = cast("CursorFilter", parameters[-1])
    if driver is not None:
        resolved_driver = await driver.resolve() if isinstance(driver, DeferredAsyncSession) else driver
        try:
            items = await resolved_driver.select(statement, *parameters, **kwargs)
        except DataError as exc:
            if cursor_filter.values is None:
                raise
            raise with_cause(InvalidCursorError(_INVALID_CURSOR_VALUE_MESSAGE), exc) from exc
        return _build_cursor_page(resolved_driver, cursor_filter, items, schema_type)
    if context is None:
        raise ImproperConfigurationError(_MISSING_SESSION_MESSAGE)
    entered = await context.__aenter__()
    page_error: BaseException | None = None
    result: Any = None
    try:
        resolved_driver = await entered.resolve() if isinstance(entered, DeferredAsyncSession) else entered
        items = await resolved_driver.select(statement, *parameters, **kwargs)
        result = _build_cursor_page(resolved_driver, cursor_filter, items, schema_type)
    except DataError as exc:
        if cursor_filter.values is None:
            page_error = exc
        else:
            invalid_cursor = InvalidCursorError(_INVALID_CURSOR_VALUE_MESSAGE)
            invalid_cursor.__cause__ = exc
            page_error = invalid_cursor
    except BaseException as caught:
        page_error = caught
    await exit_async_context(context, page_error)
    return cast("CursorPagination[SchemaT] | CursorPagination[dict[str, Any]]", result)


async def _async_get_one(
    context: AbstractAsyncContextManager[Any] | None,
    statement: "Statement | QueryBuilder",
    parameters: "tuple[StatementParameters | StatementFilter, ...]",
    schema_type: "type[SchemaT] | None",
    error_message: str | None,
    kwargs: dict[str, Any],
    *,
    driver: _AsyncSessionDriver | None = None,
) -> "SchemaT | dict[str, Any]":
    """Execute the async service get_one operation in the supplied session context."""
    if driver is not None:
        resolved_driver = await driver.resolve() if isinstance(driver, DeferredAsyncSession) else driver
        direct_result = await resolved_driver.select_one_or_none(
            statement, *parameters, schema_type=schema_type, **kwargs
        )
        if direct_result is None:
            raise NotFoundError(error_message or "Record not found")
        return cast("SchemaT | dict[str, Any]", direct_result)
    if context is None:
        raise ImproperConfigurationError(_MISSING_SESSION_MESSAGE)
    entered = await context.__aenter__()
    get_error: BaseException | None = None
    result: Any = None
    try:
        resolved_driver = await entered.resolve() if isinstance(entered, DeferredAsyncSession) else entered
        result = await resolved_driver.select_one_or_none(statement, *parameters, schema_type=schema_type, **kwargs)
        if result is None:
            get_error = NotFoundError(error_message or "Record not found")
    except BaseException as caught:
        get_error = caught
    await exit_async_context(context, get_error)
    return cast("SchemaT | dict[str, Any]", result)


async def _async_exists(
    context: AbstractAsyncContextManager[Any] | None,
    statement: "Statement | QueryBuilder",
    parameters: "tuple[StatementParameters | StatementFilter, ...]",
    kwargs: dict[str, Any],
    *,
    driver: _AsyncSessionDriver | None = None,
) -> bool:
    """Execute the async service exists operation in the supplied session context."""
    limit_filter = _last_limit_offset_filter(statement, parameters)
    if limit_filter is not None and limit_filter.limit <= 0:
        return False
    has_limit = limit_filter is not None
    if driver is not None:
        resolved_driver = await driver.resolve() if isinstance(driver, DeferredAsyncSession) else driver
        stmt, bound_params = _exists_statement_and_params(resolved_driver, statement, parameters, has_limit, kwargs)
        return (await resolved_driver.execute(stmt, *bound_params, **kwargs)).get_first() is not None
    if context is None:
        raise ImproperConfigurationError(_MISSING_SESSION_MESSAGE)
    entered = await context.__aenter__()
    exists_error: BaseException | None = None
    found = False
    try:
        resolved_driver = await entered.resolve() if isinstance(entered, DeferredAsyncSession) else entered
        stmt, bound_params = _exists_statement_and_params(resolved_driver, statement, parameters, has_limit, kwargs)
        found = (await resolved_driver.execute(stmt, *bound_params, **kwargs)).get_first() is not None
    except BaseException as caught:
        exists_error = caught
    await exit_async_context(context, exists_error)
    return found


def _sync_paginate(
    context: AbstractContextManager[Any] | None,
    statement: "Statement | QueryBuilder",
    parameters: "tuple[StatementParameters | StatementFilter, ...]",
    schema_type: "type[SchemaT] | None",
    count_with_window: bool,
    kwargs: dict[str, Any],
    mode: Literal["limit_offset", "cursor"] | None = None,
    *,
    driver: _SyncSessionDriver | None = None,
) -> "OffsetPagination[SchemaT] | OffsetPagination[dict[str, Any]] | CursorPagination[SchemaT] | CursorPagination[dict[str, Any]]":
    """Execute the sync service paginate operation in the supplied session context."""
    cursor_parameters = _cursor_pagination_parameters(statement, parameters)
    if mode == "cursor" and cursor_parameters is None:
        msg = "paginate_cursor() requires a CursorFilter"
        raise ImproperConfigurationError(msg)
    if mode == "limit_offset" and cursor_parameters is not None:
        msg = "paginate_limit_offset() does not accept CursorFilter"
        raise ImproperConfigurationError(msg)
    if cursor_parameters is not None:
        if count_with_window:
            msg = "count_with_window is incompatible with cursor pagination"
            raise ImproperConfigurationError(msg)
        statement, parameters = cursor_parameters
        return _sync_paginate_cursor(context, statement, parameters, schema_type, kwargs, driver=driver)
    if driver is not None:
        items, total = driver.select_with_total(
            statement, *parameters, schema_type=schema_type, count_with_window=count_with_window, **kwargs
        )
    else:
        if context is None:
            raise ImproperConfigurationError(_MISSING_SESSION_MESSAGE)
        with context as entered:
            items, total = entered.select_with_total(
                statement, *parameters, schema_type=schema_type, count_with_window=count_with_window, **kwargs
            )
    pending = statement.filters if isinstance(statement, SQL) else []
    limit_offset: LimitOffsetFilter | None = find_filter(LimitOffsetFilter, (*pending, *parameters))

    return OffsetPagination(
        items=cast("list[Any]", items),
        limit=limit_offset.limit if limit_offset is not None else len(items),
        offset=limit_offset.offset if limit_offset is not None else 0,
        total=total,
    )


def _sync_paginate_cursor(
    context: AbstractContextManager[Any] | None,
    statement: "Statement | QueryBuilder",
    parameters: "tuple[StatementParameters | StatementFilter, ...]",
    schema_type: "type[SchemaT] | None",
    kwargs: dict[str, Any],
    *,
    driver: _SyncSessionDriver | None = None,
) -> "CursorPagination[SchemaT] | CursorPagination[dict[str, Any]]":
    """Execute cursor pagination inside the supplied service session context."""
    cursor_filter = cast("CursorFilter", parameters[-1])
    if driver is not None:
        try:
            items = driver.select(statement, *parameters, **kwargs)
        except DataError as exc:
            if cursor_filter.values is None:
                raise
            raise with_cause(InvalidCursorError(_INVALID_CURSOR_VALUE_MESSAGE), exc) from exc
        return _build_cursor_page(driver, cursor_filter, items, schema_type)
    if context is None:
        raise ImproperConfigurationError(_MISSING_SESSION_MESSAGE)
    with context as entered:
        try:
            items = entered.select(statement, *parameters, **kwargs)
        except DataError as exc:
            if cursor_filter.values is None:
                raise
            raise with_cause(InvalidCursorError(_INVALID_CURSOR_VALUE_MESSAGE), exc) from exc
        return _build_cursor_page(entered, cursor_filter, items, schema_type)


def _sync_get_one(
    context: AbstractContextManager[Any] | None,
    statement: "Statement | QueryBuilder",
    parameters: "tuple[StatementParameters | StatementFilter, ...]",
    schema_type: "type[SchemaT] | None",
    error_message: str | None,
    kwargs: dict[str, Any],
    *,
    driver: _SyncSessionDriver | None = None,
) -> "SchemaT | dict[str, Any]":
    """Execute the sync service get_one operation in the supplied session context."""
    if driver is not None:
        direct_result = driver.select_one_or_none(statement, *parameters, schema_type=schema_type, **kwargs)
        if direct_result is None:
            raise NotFoundError(error_message or "Record not found")
        return direct_result
    if context is None:
        raise ImproperConfigurationError(_MISSING_SESSION_MESSAGE)
    with context as entered:
        result = entered.select_one_or_none(statement, *parameters, schema_type=schema_type, **kwargs)
        if result is None:
            raise NotFoundError(error_message or "Record not found")
        return cast("SchemaT | dict[str, Any]", result)


def _sync_exists(
    context: AbstractContextManager[Any] | None,
    statement: "Statement | QueryBuilder",
    parameters: "tuple[StatementParameters | StatementFilter, ...]",
    kwargs: dict[str, Any],
    *,
    driver: _SyncSessionDriver | None = None,
) -> bool:
    """Execute the sync service exists operation in the supplied session context."""
    limit_filter = _last_limit_offset_filter(statement, parameters)
    if limit_filter is not None and limit_filter.limit <= 0:
        return False
    has_limit = limit_filter is not None
    if driver is not None:
        stmt, bound_params = _exists_statement_and_params(driver, statement, parameters, has_limit, kwargs)
        return driver.execute(stmt, *bound_params, **kwargs).get_first() is not None
    if context is None:
        raise ImproperConfigurationError(_MISSING_SESSION_MESSAGE)
    with context as entered:
        stmt, bound_params = _exists_statement_and_params(entered, statement, parameters, has_limit, kwargs)
        return entered.execute(stmt, *bound_params, **kwargs).get_first() is not None


def _last_limit_offset_filter(
    statement: "Statement | QueryBuilder", parameters: "tuple[StatementParameters | StatementFilter, ...]"
) -> LimitOffsetFilter | None:
    pending = statement.filters if isinstance(statement, SQL) else []
    for candidate in reversed((*pending, *parameters)):
        if isinstance(candidate, LimitOffsetFilter):
            return candidate
    return None


def _has_row_bounds(expression: Any) -> bool:
    if expression is None:
        return False
    return bool(
        expression.args.get("limit") is not None
        or expression.args.get("offset") is not None
        or expression.args.get("fetch") is not None
    )


def _exists_statement_and_params(
    driver: Any,
    statement: "Statement | QueryBuilder",
    parameters: "tuple[StatementParameters | StatementFilter, ...]",
    has_limit: bool,
    kwargs: dict[str, Any],
) -> "tuple[Statement | QueryBuilder, tuple[StatementParameters | StatementFilter, ...]]":
    if has_limit:
        clamped = tuple(
            LimitOffsetFilter(limit=1, offset=param.offset)
            if isinstance(param, LimitOffsetFilter) and param.limit > 1
            else param
            for param in parameters
        )
        return statement, clamped
    stmt_config = kwargs.get("statement_config")
    prep_kwargs = (
        {key: value for key, value in kwargs.items() if key != "statement_config"}
        if "statement_config" in kwargs
        else kwargs
    )
    prepared = driver.prepare_statement(statement, parameters, statement_config=stmt_config, kwargs=prep_kwargs)
    if not prepared.statement_config.enable_parsing:
        return prepared, ()
    expression = prepared.expression
    if expression is None:
        try:
            expression = prepared._filter_expression()
        except Exception:
            return prepared, ()
    if _has_row_bounds(expression):
        return prepared, ()
    return prepared, (_EXISTS_LIMIT_FILTER,)


def _build_cursor_page(
    driver: _TransactionDriver,
    cursor_filter: CursorFilter,
    items: list[dict[str, Any]],
    schema_type: "type[SchemaT] | None",
) -> "CursorPagination[SchemaT] | CursorPagination[dict[str, Any]]":
    page = cursor_filter.build_page(items)
    if schema_type is None:
        return page
    return CursorPagination(
        items=cast("list[SchemaT]", driver.to_schema(page.items, schema_type=schema_type)),
        limit=page.limit,
        next_cursor=page.next_cursor,
        previous_cursor=page.previous_cursor,
        has_next=page.has_next,
        has_previous=page.has_previous,
    )


def _active_transaction(key: object) -> _TransactionState | None:
    current = _TRANSACTIONS.get()
    if current is None:
        return None
    state = current.get(key)
    if state is None:
        return None
    if state.driver is None:
        if state.origin == _owner_identity(_execution_owner()):
            _discard_transaction(state)
            return None
        msg = "The inherited service transaction is no longer active."
        raise ImproperConfigurationError(msg)
    if state.owner != _execution_owner():
        msg = "A service transaction cannot be implicitly reused by another task or thread; pass session= explicitly."
        raise ImproperConfigurationError(msg)
    return state


def _live_transaction(key: object) -> _TransactionState | None:
    current = _TRANSACTIONS.get()
    state = None if current is None else current.get(key)
    if state is None:
        return None
    if state.driver is None:
        _discard_transaction(state)
        return None
    return _active_transaction(key)


def _discard_transaction(state: _TransactionState) -> None:
    current = _TRANSACTIONS.get()
    if current is not None and any(value is state for value in current.values()):
        _TRANSACTIONS.set({key: value for key, value in current.items() if value is not state} or None)


def _session_transaction(state: _TransactionState | None) -> _TransactionState | None:
    if state is None or state.driver is None:
        return None
    if state.owner != _execution_owner():
        msg = (
            "A service transaction is active in another task or thread; nested begin_transaction() blocks must "
            "run in the task or thread that entered the outer block."
        )
        raise ImproperConfigurationError(msg)
    return state


def _connection_in_transaction(driver: AsyncDriverAdapterBase | SyncDriverAdapterBase) -> bool:
    try:
        return driver._connection_in_transaction()
    except NotImplementedError:
        return False


async def _connection_in_transaction_async(driver: AsyncDriverAdapterBase) -> bool:
    try:
        return bool(await driver._connection_in_transaction_async())
    except NotImplementedError:
        return False


def _bind_transaction(
    key: object, driver: _TransactionDriver
) -> tuple[_TransactionState, Token[dict[object, _TransactionState] | None]]:
    state = _TransactionState(driver)
    current = _TRANSACTIONS.get()
    updated = {**current, key: state} if current is not None else {key: state}
    token = _TRANSACTIONS.set(updated)
    return state, token


def _release_transaction(state: _TransactionState, token: Token[dict[object, _TransactionState] | None]) -> None:
    state.driver = None
    state.owner = (0, None)
    try:
        _TRANSACTIONS.reset(token)
    except ValueError:
        _discard_transaction(state)


def _execution_owner() -> tuple[int, object]:
    try:
        task = asyncio.current_task()
    except RuntimeError:
        task = None
    return get_ident(), task


def _owner_identity(owner: tuple[int, object]) -> tuple[int, int]:
    return owner[0], id(owner[1])
