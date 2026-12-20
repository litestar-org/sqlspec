"""Psycopg session stores for Litestar integration.

Provides both async and sync PostgreSQL session stores using psycopg3.
"""

from typing import TYPE_CHECKING, Any, NotRequired, cast

from sqlspec.adapters.psycopg._typing import psycopg_dict_row as dict_row
from sqlspec.adapters.psycopg._typing import psycopg_errors as errors
from sqlspec.adapters.psycopg.core import build_postgres_storage_params_sql
from sqlspec.config import LitestarConfig
from sqlspec.extensions.litestar.store import PostgresAsyncStoreBase, PostgresSyncStoreBase

if TYPE_CHECKING:
    from contextlib import AbstractAsyncContextManager, AbstractContextManager

    from sqlspec.adapters.psycopg.config import PsycopgAsyncConfig, PsycopgSyncConfig

__all__ = ("PsycopgAsyncStore", "PsycopgLitestarConfig", "PsycopgSyncStore")


class PsycopgLitestarConfig(LitestarConfig):
    """Psycopg-specific Litestar settings.

    Use inside ``extension_config["litestar"]`` with this adapter's session store.
    """

    fillfactor: NotRequired[int]
    """Table fillfactor. Default: 80."""

    autovacuum_vacuum_scale_factor: NotRequired[float]
    """Table autovacuum vacuum scale factor."""

    autovacuum_analyze_scale_factor: NotRequired[float]
    """Table autovacuum analyze scale factor."""


def _psycopg_tuning_clause(config: Any) -> str:
    return build_postgres_storage_params_sql(
        config.extension_config.get("litestar", {}),
        default_fillfactor=80,
        default_vacuum_scale=0.05,
        default_analyze_scale=0.02,
        include_autovacuum=True,
        section="litestar",
    )


class PsycopgAsyncStore(PostgresAsyncStoreBase["PsycopgAsyncConfig"]):
    """PostgreSQL session store using Psycopg async driver."""

    __slots__ = ()

    def __init__(self, config: "PsycopgAsyncConfig") -> None:
        super().__init__(config)

    def _postgres_tuning_clause(self) -> str:
        return _psycopg_tuning_clause(self._config)

    def _is_missing_table_error(self, exc: BaseException) -> bool:
        return isinstance(exc, errors.UndefinedTable)

    def _open_cursor_async(self, conn: Any, *, dict_cursor: bool = False) -> "AbstractAsyncContextManager[Any]":
        return cast(
            "AbstractAsyncContextManager[Any]", conn.cursor(row_factory=dict_row) if dict_cursor else conn.cursor()
        )


class PsycopgSyncStore(PostgresSyncStoreBase["PsycopgSyncConfig"]):
    """PostgreSQL session store using Psycopg sync driver."""

    __slots__ = ()

    def __init__(self, config: "PsycopgSyncConfig") -> None:
        super().__init__(config)

    def _postgres_tuning_clause(self) -> str:
        return _psycopg_tuning_clause(self._config)

    def _is_missing_table_error(self, exc: BaseException) -> bool:
        return isinstance(exc, errors.UndefinedTable)

    def _open_cursor_sync(self, conn: Any, *, dict_cursor: bool = False) -> "AbstractContextManager[Any]":
        return cast("AbstractContextManager[Any]", conn.cursor(row_factory=dict_row) if dict_cursor else conn.cursor())
