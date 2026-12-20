"""mssql-python Litestar Store implementation."""

from typing import TYPE_CHECKING, Any, ClassVar

from sqlspec.adapters.mssql_python._typing import MssqlPythonCursor
from sqlspec.adapters.mssql_python.core import quote_bracket_identifier, resolve_rowcount, split_schema_and_table
from sqlspec.extensions.litestar.store import TsqlSyncStoreBase

if TYPE_CHECKING:
    from contextlib import AbstractContextManager

    from sqlspec.adapters.mssql_python.config import MssqlPythonConfig

__all__ = ("MssqlPythonStore",)


class MssqlPythonStore(TsqlSyncStoreBase["MssqlPythonConfig"]):
    """SQL Server-backed session store using mssql-python sync sessions."""

    __slots__ = ()
    _param_placeholder: ClassVar[str] = "?"

    def __init__(self, config: "MssqlPythonConfig") -> None:
        super().__init__(config)

    def _split_schema_and_table(self, table_name: str) -> "tuple[str, str]":
        return split_schema_and_table(table_name)

    def _quote_bracket_identifier(self, identifier: str) -> str:
        return quote_bracket_identifier(identifier)

    def _open_cursor_sync(self, conn: Any, *, dict_cursor: bool = False) -> "AbstractContextManager[Any]":
        _ = dict_cursor
        return MssqlPythonCursor(conn)

    def _resolve_rowcount(self, cursor: Any) -> int:
        return resolve_rowcount(cursor)
