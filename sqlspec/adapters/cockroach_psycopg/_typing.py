"""CockroachDB psycopg adapter type definitions.

This module contains type aliases and classes that are excluded from mypyc
compilation to avoid ABI boundary issues.
"""

from typing import TYPE_CHECKING, Any, cast

import psycopg as cockroach_psycopg_module
from psycopg import AsyncCursor, Cursor
from psycopg import crdb as cockroach_psycopg_crdb
from psycopg import errors as cockroach_psycopg_errors
from psycopg import pq as cockroach_psycopg_pq
from psycopg import sql as cockroach_psycopg_sql
from psycopg.adapt import AdaptersMap as CockroachPsycopgAdaptersMap
from psycopg.rows import DictRow as PsycopgDictRow
from psycopg.rows import dict_row as cockroach_psycopg_dict_row
from psycopg.rows import tuple_row as cockroach_psycopg_tuple_row
from psycopg.sql import SQL as CockroachPsycopgSQL  # noqa: N811
from psycopg.sql import Composed as CockroachPsycopgComposed
from psycopg.sql import Identifier as CockroachPsycopgIdentifier
from psycopg.types.json import Json as CockroachPsycopgJson
from psycopg.types.json import Jsonb as CockroachPsycopgJsonb
from psycopg.types.json import set_json_dumps as cockroach_psycopg_set_json_dumps
from psycopg.types.json import set_json_loads as cockroach_psycopg_set_json_loads
from psycopg_pool import AsyncConnectionPool as CockroachPsycopgAsyncConnectionPool
from psycopg_pool import ConnectionPool as CockroachPsycopgConnectionPool

from sqlspec.driver._session import AsyncDriverSessionContext, SyncDriverSessionContext
from sqlspec.typing import import_optional_attr

if TYPE_CHECKING:
    from typing import TypeAlias

    from psycopg.crdb import AsyncCrdbConnection, CrdbConnection

    from sqlspec.adapters.cockroach_psycopg.driver import CockroachPsycopgAsyncDriver, CockroachPsycopgSyncDriver

    CockroachSyncConnection: TypeAlias = CrdbConnection[Any]
    CockroachAsyncConnection: TypeAlias = AsyncCrdbConnection[Any]
    CockroachSyncCursor: TypeAlias = Cursor[Any]
    CockroachAsyncCursor: TypeAlias = AsyncCursor[Any]
else:
    CockroachSyncConnection = cockroach_psycopg_crdb.CrdbConnection
    CockroachAsyncConnection = cockroach_psycopg_crdb.AsyncCrdbConnection
    CockroachSyncCursor = Cursor
    CockroachAsyncCursor = AsyncCursor

__all__ = (
    "CockroachAsyncConnection",
    "CockroachAsyncCursor",
    "CockroachPsycopgAdaptersMap",
    "CockroachPsycopgAsyncConnectionPool",
    "CockroachPsycopgAsyncSessionContext",
    "CockroachPsycopgComposed",
    "CockroachPsycopgConnectionPool",
    "CockroachPsycopgIdentifier",
    "CockroachPsycopgJson",
    "CockroachPsycopgJsonb",
    "CockroachPsycopgSQL",
    "CockroachPsycopgSyncSessionContext",
    "CockroachSyncConnection",
    "CockroachSyncCursor",
    "PsycopgDictRow",
    "cockroach_psycopg_crdb",
    "cockroach_psycopg_dict_row",
    "cockroach_psycopg_errors",
    "cockroach_psycopg_module",
    "cockroach_psycopg_pq",
    "cockroach_psycopg_set_json_dumps",
    "cockroach_psycopg_set_json_loads",
    "cockroach_psycopg_sql",
    "cockroach_psycopg_tuple_row",
)

_COCKROACH_PSYCOPG_SYNC_DRIVER_CLS: "type[CockroachPsycopgSyncDriver] | None" = None
_COCKROACH_PSYCOPG_ASYNC_DRIVER_CLS: "type[CockroachPsycopgAsyncDriver] | None" = None


class CockroachPsycopgSyncSessionContext(SyncDriverSessionContext):
    """Sync context manager for CockroachDB psycopg sessions."""

    __slots__ = ()

    if TYPE_CHECKING:

        def __enter__(self) -> "CockroachPsycopgSyncDriver": ...

    def _resolve_driver_class(self) -> "type[CockroachPsycopgSyncDriver]":
        return _resolve_cockroach_psycopg_sync_driver()

    def _cleanup_driver(self, driver: Any, *, error: bool) -> None:
        driver._close_open_streams(error=error)
        if (
            getattr(driver, "_transaction_active", False)
            or getattr(driver, "_connection_in_transaction", lambda: False)()
        ):
            try:
                driver.rollback()
            except BaseException:
                if not error:
                    raise


class CockroachPsycopgAsyncSessionContext(AsyncDriverSessionContext):
    """Async context manager for CockroachDB psycopg sessions."""

    __slots__ = ()

    if TYPE_CHECKING:

        async def __aenter__(self) -> "CockroachPsycopgAsyncDriver": ...

    def _resolve_driver_class(self) -> "type[CockroachPsycopgAsyncDriver]":
        return _resolve_cockroach_psycopg_async_driver()

    async def _cleanup_driver(self, driver: Any, *, error: bool) -> None:
        await driver._close_open_streams(error=error)
        if (
            getattr(driver, "_transaction_active", False)
            or getattr(driver, "_connection_in_transaction", lambda: False)()
        ):
            try:
                await driver.rollback()
            except BaseException:
                if not error:
                    raise


def _resolve_cockroach_psycopg_sync_driver() -> "type[CockroachPsycopgSyncDriver]":
    global _COCKROACH_PSYCOPG_SYNC_DRIVER_CLS
    driver_cls = _COCKROACH_PSYCOPG_SYNC_DRIVER_CLS
    if driver_cls is None:
        resolved = import_optional_attr("sqlspec.adapters.cockroach_psycopg.driver", "CockroachPsycopgSyncDriver")
        if resolved is None:
            msg = "Cannot import 'CockroachPsycopgSyncDriver' from 'sqlspec.adapters.cockroach_psycopg.driver'"
            raise ImportError(msg)
        driver_cls = cast("type[CockroachPsycopgSyncDriver]", resolved)
        _COCKROACH_PSYCOPG_SYNC_DRIVER_CLS = driver_cls
    return driver_cls


def _resolve_cockroach_psycopg_async_driver() -> "type[CockroachPsycopgAsyncDriver]":
    global _COCKROACH_PSYCOPG_ASYNC_DRIVER_CLS
    driver_cls = _COCKROACH_PSYCOPG_ASYNC_DRIVER_CLS
    if driver_cls is None:
        resolved = import_optional_attr("sqlspec.adapters.cockroach_psycopg.driver", "CockroachPsycopgAsyncDriver")
        if resolved is None:
            msg = "Cannot import 'CockroachPsycopgAsyncDriver' from 'sqlspec.adapters.cockroach_psycopg.driver'"
            raise ImportError(msg)
        driver_cls = cast("type[CockroachPsycopgAsyncDriver]", resolved)
        _COCKROACH_PSYCOPG_ASYNC_DRIVER_CLS = driver_cls
    return driver_cls
