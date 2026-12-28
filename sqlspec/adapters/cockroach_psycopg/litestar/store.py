"""CockroachDB session stores for Litestar integration using psycopg."""

from typing import TYPE_CHECKING, Any, Final, Literal, NotRequired, cast

from sqlspec.adapters.cockroach_psycopg._typing import cockroach_psycopg_dict_row as dict_row
from sqlspec.adapters.cockroach_psycopg._typing import cockroach_psycopg_errors as errors
from sqlspec.config import LitestarConfig
from sqlspec.extensions.litestar.store import CockroachAsyncStoreBase, CockroachSyncStoreBase

if TYPE_CHECKING:
    from contextlib import AbstractAsyncContextManager, AbstractContextManager

    from sqlspec.adapters.cockroach_psycopg.config import CockroachPsycopgAsyncConfig, CockroachPsycopgSyncConfig

__all__ = ("CockroachPsycopgAsyncStore", "CockroachPsycopgLitestarConfig", "CockroachPsycopgSyncStore")

_UNDEFINED_TABLE_SQLSTATE: Final[str] = "42P01"


class CockroachPsycopgLitestarConfig(LitestarConfig):
    """CockroachPsycopg-specific Litestar settings.

    Use inside ``extension_config["litestar"]`` with this adapter's session store.
    """

    enable_hash_sharded_indexes: NotRequired[bool]
    """Enable hash-sharded session indexes."""

    hash_shard_bucket_count: NotRequired[int]
    """Number of hash index buckets."""

    ttl_expiration_expression: NotRequired[Literal[False, "expires_at"]]
    """Enable row-level TTL using expires_at, or disable it with False."""


class CockroachPsycopgAsyncStore(CockroachAsyncStoreBase["CockroachPsycopgAsyncConfig"]):
    """CockroachDB session store using psycopg async driver."""

    __slots__ = ()

    def __init__(self, config: "CockroachPsycopgAsyncConfig") -> None:
        super().__init__(config)

    def _format_sql(self, template: str) -> bytes:
        return cast("str", super()._format_sql(template)).encode()

    def _is_missing_table_error(self, exc: BaseException) -> bool:
        return isinstance(exc, errors.UndefinedTable) or getattr(exc, "sqlstate", None) == _UNDEFINED_TABLE_SQLSTATE

    def _open_cursor_async(self, conn: Any, *, dict_cursor: bool = False) -> "AbstractAsyncContextManager[Any]":
        return cast(
            "AbstractAsyncContextManager[Any]", conn.cursor(row_factory=dict_row) if dict_cursor else conn.cursor()
        )


class CockroachPsycopgSyncStore(CockroachSyncStoreBase["CockroachPsycopgSyncConfig"]):
    """CockroachDB session store using psycopg sync driver."""

    __slots__ = ()

    def __init__(self, config: "CockroachPsycopgSyncConfig") -> None:
        super().__init__(config)

    def _format_sql(self, template: str) -> bytes:
        return cast("str", super()._format_sql(template)).encode()

    def _is_missing_table_error(self, exc: BaseException) -> bool:
        return isinstance(exc, errors.UndefinedTable) or getattr(exc, "sqlstate", None) == _UNDEFINED_TABLE_SQLSTATE

    def _open_cursor_sync(self, conn: Any, *, dict_cursor: bool = False) -> "AbstractContextManager[Any]":
        return cast("AbstractContextManager[Any]", conn.cursor(row_factory=dict_row) if dict_cursor else conn.cursor())
