"""CockroachDB session store for Litestar integration using asyncpg."""

from typing import TYPE_CHECKING, Any, ClassVar, Final, Literal, NotRequired

from sqlspec.adapters.cockroach_asyncpg._typing import cockroach_asyncpg_module as asyncpg
from sqlspec.config import LitestarConfig
from sqlspec.extensions.litestar.store import CockroachAsyncStoreBase

if TYPE_CHECKING:
    from sqlspec.adapters.cockroach_asyncpg.config import CockroachAsyncpgConfig

__all__ = ("CockroachAsyncpgLitestarConfig", "CockroachAsyncpgStore")

_UNDEFINED_TABLE_SQLSTATE: Final[str] = "42P01"


class CockroachAsyncpgLitestarConfig(LitestarConfig):
    """CockroachAsyncpg-specific Litestar settings.

    Use inside ``extension_config["litestar"]`` with this adapter's session store.
    """

    enable_hash_sharded_indexes: NotRequired[bool]
    """Enable hash-sharded session indexes."""

    hash_shard_bucket_count: NotRequired[int]
    """Number of hash index buckets."""

    ttl_expiration_expression: NotRequired[Literal[False, "expires_at"]]
    """Enable row-level TTL using expires_at, or disable it with False."""


class CockroachAsyncpgStore(CockroachAsyncStoreBase["CockroachAsyncpgConfig"]):
    """CockroachDB session store using asyncpg driver."""

    __slots__ = ()

    _create_table_commits: ClassVar[bool] = False
    _use_dollar_params: ClassVar[bool] = True

    def __init__(self, config: "CockroachAsyncpgConfig") -> None:
        super().__init__(config)

    def _is_missing_table_error(self, exc: BaseException) -> bool:
        return (
            isinstance(exc, asyncpg.exceptions.UndefinedTableError)
            or getattr(exc, "sqlstate", None) == _UNDEFINED_TABLE_SQLSTATE
        )

    async def _fetch_one_async(
        self, conn: Any, sql: Any, params: tuple[Any, ...] = (), *, dict_cursor: bool = False
    ) -> Any:
        _ = dict_cursor
        rows = await conn.fetch(sql, *params)
        if not hasattr(rows, "__getitem__") and callable(getattr(rows, "result", None)):
            rows = rows.result()
        return rows[0] if rows else None

    async def _execute_async(self, conn: Any, sql: Any, params: tuple[Any, ...] | None = None, *, owned: bool) -> None:
        _ = owned
        if params:
            await conn.execute(sql, *params)
        else:
            await conn.execute(sql)

    async def _delete_expired_async(self, conn: Any, sql: Any, *, owned: bool) -> int:
        _ = owned
        result = await conn.execute(sql)
        return int(result.split()[-1]) if result else 0
