"""Pg8000 session store for Litestar integration."""

import contextlib
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, ClassVar, Final, NotRequired

from sqlspec.adapters.pg8000._typing import Pg8000Error
from sqlspec.adapters.pg8000.core import build_postgres_storage_params_sql
from sqlspec.config import LitestarConfig
from sqlspec.extensions.litestar.store import PostgresSyncStoreBase

if TYPE_CHECKING:
    from collections.abc import Iterator
    from contextlib import AbstractContextManager

    from sqlspec.adapters.pg8000.config import Pg8000Config

__all__ = ("Pg8000LitestarConfig", "Pg8000Store")

_UNDEFINED_TABLE_SQLSTATE: Final[str] = "42P01"
_LITESTAR_SAVEPOINT_NAME: Final[str] = "sqlspec_litestar_store"


class Pg8000LitestarConfig(LitestarConfig):
    """Pg8000-specific Litestar settings.

    Use inside ``extension_config["litestar"]`` with this adapter's session store.
    """

    fillfactor: NotRequired[int]
    """Table fillfactor. Default: 80."""

    autovacuum_vacuum_scale_factor: NotRequired[float]
    """Table autovacuum vacuum scale factor."""

    autovacuum_analyze_scale_factor: NotRequired[float]
    """Table autovacuum analyze scale factor."""


class Pg8000Store(PostgresSyncStoreBase["Pg8000Config"]):
    """PostgreSQL session store using the synchronous pg8000 driver."""

    __slots__ = ()
    adapter_name: ClassVar[str | None] = "pg8000"

    def __init__(self, config: "Pg8000Config") -> None:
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

    def _open_cursor_sync(self, conn: Any, *, dict_cursor: bool = False) -> "AbstractContextManager[Any]":
        _ = dict_cursor
        return contextlib.closing(conn.cursor())

    def _commit_if_owned_sync(self, conn: Any, owned: bool) -> None:
        if owned and not getattr(conn, "autocommit", False):
            conn.commit()

    def _is_missing_table_error(self, exc: BaseException) -> bool:
        return isinstance(exc, Pg8000Error) and _is_undefined_table_error(exc)

    def _guard_missing_table_sync(self, cursor: Any, conn: Any, *, owned: bool) -> "AbstractContextManager[None]":
        return _undefined_table_savepoint(cursor, conn, owned=owned)


def _is_undefined_table_error(exc: BaseException) -> bool:
    """Return whether an exception represents PostgreSQL SQLSTATE 42P01 (undefined_table)."""
    args = getattr(exc, "args", ())
    if args and isinstance(args[0], Mapping) and args[0].get("C") == _UNDEFINED_TABLE_SQLSTATE:
        return True
    if getattr(exc, "sqlstate", None) == _UNDEFINED_TABLE_SQLSTATE:
        return True
    message = str(exc)
    lowered = message.lower()
    return _UNDEFINED_TABLE_SQLSTATE in message and "relation " in lowered and "does not exist" in lowered


@contextlib.contextmanager
def _undefined_table_savepoint(cur: Any, conn: Any, *, owned: bool) -> "Iterator[None]":
    """Guard 42P01-handled statements with a savepoint on borrowed active transactions.

    Yields:
        Control to the 42P01-guarded database operation.
    """
    use_savepoint = (
        not owned and not getattr(conn, "autocommit", False) and bool(getattr(conn, "_in_transaction", False))
    )
    if use_savepoint:
        cur.execute(f"SAVEPOINT {_LITESTAR_SAVEPOINT_NAME}")
    try:
        yield
    except Pg8000Error as exc:
        if _is_undefined_table_error(exc):
            if use_savepoint:
                cur.execute(f"ROLLBACK TO SAVEPOINT {_LITESTAR_SAVEPOINT_NAME}")
                cur.execute(f"RELEASE SAVEPOINT {_LITESTAR_SAVEPOINT_NAME}")
            elif owned and not getattr(conn, "autocommit", False):
                conn.rollback()
        raise
    else:
        if use_savepoint:
            cur.execute(f"RELEASE SAVEPOINT {_LITESTAR_SAVEPOINT_NAME}")
