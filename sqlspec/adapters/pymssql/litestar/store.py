"""pymssql Litestar Store implementation."""

from typing import TYPE_CHECKING, Any, ClassVar

from sqlspec.adapters.pymssql._typing import PymssqlCursor
from sqlspec.adapters.pymssql.core import quote_bracket_identifier, split_schema_and_table
from sqlspec.extensions.litestar.store import TsqlSyncStoreBase

if TYPE_CHECKING:
    from contextlib import AbstractContextManager

    from sqlspec.adapters.pymssql.config import PymssqlConfig

__all__ = ("PymssqlStore",)


class PymssqlStore(TsqlSyncStoreBase["PymssqlConfig"]):
    """SQL Server-backed session store using pymssql sync sessions."""

    __slots__ = ()
    _param_placeholder: ClassVar[str] = "%s"

    def __init__(self, config: "PymssqlConfig") -> None:
        super().__init__(config)

    def _split_schema_and_table(self, table_name: str) -> "tuple[str, str]":
        return split_schema_and_table(table_name)

    def _quote_bracket_identifier(self, identifier: str) -> str:
        return quote_bracket_identifier(identifier)

    def _open_cursor_sync(self, conn: Any, *, dict_cursor: bool = False) -> "AbstractContextManager[Any]":
        _ = dict_cursor
        return PymssqlCursor(conn)
