"""pymssql event queue store with T-SQL-specific DDL."""

from sqlspec.adapters.pymssql.config import PymssqlConfig
from sqlspec.adapters.pymssql.core import format_identifier
from sqlspec.extensions.events._store import TsqlEventQueueStoreBase

__all__ = ("PymssqlEventQueueStore",)


class PymssqlEventQueueStore(TsqlEventQueueStoreBase[PymssqlConfig]):
    """T-SQL DDL hooks for the event queue store."""

    __slots__ = ()

    def _format_object_name(self) -> str:
        return format_identifier(self.table_name)
