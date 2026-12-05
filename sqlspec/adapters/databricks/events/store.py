"""Databricks table-backed event queue schema."""

from typing import ClassVar

from sqlspec.adapters.databricks.config import DatabricksConfig
from sqlspec.extensions.events import BaseEventQueueStore

__all__ = ("DatabricksEventQueueStore",)


class DatabricksEventQueueStore(BaseEventQueueStore[DatabricksConfig]):
    """Store queue payloads in Delta Lake STRING columns without secondary indexes."""

    __slots__ = ()
    adapter_name: ClassVar[str | None] = "databricks"
    dialect: ClassVar[str] = "databricks"

    def drop_statements(self) -> list[str]:
        """Return the queue table drop statement."""
        return [f"DROP TABLE IF EXISTS {self.table_name}"]

    def _column_types(self) -> tuple[str, str, str]:
        return "STRING", "STRING", "TIMESTAMP"

    def _table_ddl(self) -> str:
        return (
            f"CREATE TABLE {self.table_name} ("
            "event_id STRING NOT NULL PRIMARY KEY, "
            "channel STRING NOT NULL, "
            "payload_json STRING NOT NULL, "
            "metadata_json STRING, "
            "status STRING NOT NULL, "
            "available_at TIMESTAMP NOT NULL, "
            "lease_expires_at TIMESTAMP, "
            "attempts INT NOT NULL, "
            "created_at TIMESTAMP NOT NULL, "
            "acknowledged_at TIMESTAMP)"
        )

    def _index_ddl(self) -> None:
        return None
