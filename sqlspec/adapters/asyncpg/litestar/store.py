"""AsyncPG session store for Litestar integration."""

from typing import TYPE_CHECKING, Any, ClassVar, NotRequired

from sqlspec.adapters.asyncpg._typing import asyncpg_module as asyncpg
from sqlspec.adapters.asyncpg.core import build_postgres_storage_params_sql, parse_status
from sqlspec.config import LitestarConfig
from sqlspec.extensions.litestar.store import PostgresAsyncStoreBase

if TYPE_CHECKING:
    from sqlspec.adapters.asyncpg.config import AsyncpgConfig

__all__ = ("AsyncpgLitestarConfig", "AsyncpgStore")


class AsyncpgLitestarConfig(LitestarConfig):
    """Asyncpg-specific Litestar settings.

    Use inside ``extension_config["litestar"]`` with this adapter's session store.
    """

    fillfactor: NotRequired[int]
    """Table fillfactor. Default: 80."""

    autovacuum_vacuum_scale_factor: NotRequired[float]
    """Table autovacuum vacuum scale factor."""

    autovacuum_analyze_scale_factor: NotRequired[float]
    """Table autovacuum analyze scale factor."""


class AsyncpgStore(PostgresAsyncStoreBase["AsyncpgConfig"]):
    """PostgreSQL session store using AsyncPG driver."""

    __slots__ = ()

    _create_table_commits: ClassVar[bool] = False
    _use_dollar_params: ClassVar[bool] = True
    _renew_returning_sql_template: ClassVar[str | None] = PostgresAsyncStoreBase._ATOMIC_RENEW_RETURNING_SQL

    def __init__(self, config: "AsyncpgConfig") -> None:
        super().__init__(config)

    def _postgres_tuning_clause(self) -> str:
        return build_postgres_storage_params_sql(
            self._config.extension_config.get("litestar", {}),
            default_fillfactor=80,
            default_vacuum_scale=0.05,
            default_analyze_scale=0.02,
            include_autovacuum=True,
            section="litestar",
        )

    def _is_missing_table_error(self, exc: BaseException) -> bool:
        return isinstance(exc, asyncpg.exceptions.UndefinedTableError)

    async def _fetch_one_async(
        self, conn: Any, sql: Any, params: tuple[Any, ...] = (), *, dict_cursor: bool = False
    ) -> Any:
        _ = dict_cursor
        return await conn.fetchrow(sql, *params)

    async def _execute_async(self, conn: Any, sql: Any, params: tuple[Any, ...] | None = None, *, owned: bool) -> None:
        _ = owned
        if params:
            await conn.execute(sql, *params)
        else:
            await conn.execute(sql)

    async def _delete_expired_async(self, conn: Any, sql: Any, *, owned: bool) -> int:
        _ = owned
        return parse_status(await conn.execute(sql))
