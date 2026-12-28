"""Psqlpy session store for Litestar integration."""

from typing import TYPE_CHECKING, Any, ClassVar, Final, NotRequired

from sqlspec.adapters.psqlpy._typing import PsqlpyError
from sqlspec.adapters.psqlpy.core import build_postgres_storage_params_sql
from sqlspec.config import LitestarConfig
from sqlspec.extensions.litestar.store import PostgresAsyncStoreBase

if TYPE_CHECKING:
    from sqlspec.adapters.psqlpy.config import PsqlpyConfig

__all__ = ("PsqlpyLitestarConfig", "PsqlpyStore")

_UNDEFINED_TABLE_SQLSTATE: Final[str] = "42P01"


class PsqlpyLitestarConfig(LitestarConfig):
    """Psqlpy-specific Litestar settings.

    Use inside ``extension_config["litestar"]`` with this adapter's session store.
    """

    fillfactor: NotRequired[int]
    """Table fillfactor. Default: 80."""

    autovacuum_vacuum_scale_factor: NotRequired[float]
    """Table autovacuum vacuum scale factor."""

    autovacuum_analyze_scale_factor: NotRequired[float]
    """Table autovacuum analyze scale factor."""


class PsqlpyStore(PostgresAsyncStoreBase["PsqlpyConfig"]):
    """PostgreSQL session store using Psqlpy driver."""

    __slots__ = ()

    _create_table_commits: ClassVar[bool] = False
    _use_dollar_params: ClassVar[bool] = True
    _renew_returning_sql_template: ClassVar[str | None] = PostgresAsyncStoreBase._ATOMIC_RENEW_RETURNING_SQL
    _delete_expired_sql_template: ClassVar[str] = (
        "DELETE FROM {table} WHERE expires_at <= CURRENT_TIMESTAMP RETURNING session_id"
    )

    def __init__(self, config: "PsqlpyConfig") -> None:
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
        if not isinstance(exc, PsqlpyError):
            return False
        if getattr(exc, "sqlstate", None) == _UNDEFINED_TABLE_SQLSTATE:
            return True
        lowered = str(exc).lower()
        return "undefinedtable" in lowered or ("relation " in lowered and "does not exist" in lowered)

    async def _fetch_one_async(
        self, conn: Any, sql: Any, params: tuple[Any, ...] = (), *, dict_cursor: bool = False
    ) -> Any:
        _ = dict_cursor
        query_result = await conn.fetch(sql, list(params))
        rows = query_result.result() if query_result else []
        return rows[0] if rows else None

    async def _execute_async(self, conn: Any, sql: Any, params: tuple[Any, ...] | None = None, *, owned: bool) -> None:
        _ = owned
        if params is None:
            await conn.execute(sql)
        else:
            await conn.execute(sql, list(params))

    async def _delete_expired_async(self, conn: Any, sql: Any, *, owned: bool) -> int:
        _ = owned
        query_result = await conn.fetch(sql, [])
        rows = query_result.result() if query_result else []
        return len(rows)
