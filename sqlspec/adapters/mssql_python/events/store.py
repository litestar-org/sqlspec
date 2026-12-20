"""mssql-python event queue store with T-SQL-specific DDL."""

from sqlspec.adapters.mssql_python.config import MssqlPythonConfig
from sqlspec.adapters.mssql_python.core import format_identifier
from sqlspec.extensions.events._store import TsqlEventQueueStoreBase

__all__ = ("MssqlPythonEventQueueStore",)


class MssqlPythonEventQueueStore(TsqlEventQueueStoreBase[MssqlPythonConfig]):
    """T-SQL DDL hooks for the event queue store."""

    __slots__ = ()

    def _format_object_name(self) -> str:
        return format_identifier(self.table_name)
