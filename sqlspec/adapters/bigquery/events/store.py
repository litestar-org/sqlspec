"""BigQuery event queue store with clustering optimization."""

from typing import ClassVar, NotRequired

from sqlspec.adapters.bigquery.config import BigQueryConfig
from sqlspec.adapters.bigquery.core import _bigquery_partition_clauses, _positive_int_or_none, resolve_dataset_id
from sqlspec.config import EventsConfig
from sqlspec.extensions.events import BaseEventQueueStore
from sqlspec.migrations.schema import SchemaTarget

__all__ = ("BigQueryEventQueueStore", "BigQueryEventsConfig")


def _bigquery_additive_target(target: SchemaTarget) -> SchemaTarget:
    """Mark NOT NULL and defaulted columns as unsafe, because ALTER TABLE ADD COLUMN cannot add them."""
    unsafe = {c.name.casefold() for c in target.create_table.columns if c.not_null or c.default is not None}
    return SchemaTarget(
        target.table_name,
        target.create_table,
        schema=target.schema,
        create_statement=target.create_statement,
        constraint_columns=target.constraint_columns,
        unsafe_add_columns=target.unsafe_add_columns | unsafe,
    )


class BigQueryEventsConfig(EventsConfig):
    """BigQuery events settings for queue storage and supported native transports."""

    partitioning: NotRequired[bool]
    """Enable BigQuery DATE(available_at) partitioning. Default: False."""

    partition_expiration_days: NotRequired[int]
    """BigQuery partition retention in days; setting it also enables partitioning."""

    require_partition_filter: NotRequired[bool]
    """Require a BigQuery partition filter; also enables partitioning. Default: False."""


class BigQueryEventQueueStore(BaseEventQueueStore[BigQueryConfig]):
    """BigQuery-specific event queue store with clustering optimization."""

    __slots__ = ("_partition_expiration_days", "_partitioning", "_require_partition_filter")
    dialect: ClassVar[str] = "bigquery"
    column_types = ("JSON", "JSON", "TIMESTAMP")
    string_type_template = "STRING"
    integer_type = "INT64"
    timestamp_default = "CURRENT_TIMESTAMP()"
    create_index = False
    extension_config_options = BaseEventQueueStore.extension_config_options | frozenset({
        "partition_expiration_days",
        "partitioning",
        "require_partition_filter",
    })

    def __init__(self, config: BigQueryConfig) -> None:
        super().__init__(config)
        self._partitioning = bool(self.settings.get("partitioning", False))
        self._partition_expiration_days = _positive_int_or_none(
            self.settings.get("partition_expiration_days"), "partition_expiration_days"
        )
        self._require_partition_filter = bool(self.settings.get("require_partition_filter", False))
        dataset_id = resolve_dataset_id(config)
        if dataset_id and "." not in self._table_name:
            self._table_name = f"{dataset_id}.{self._table_name}"

    def create_statements(self) -> "list[str]":
        """Return DDL statement for table creation."""
        return [self._table_ddl()]

    def _table_clause(self) -> str:
        """Return BigQuery CLUSTER BY clause for query optimization."""
        partition_clause, options_clause = _bigquery_partition_clauses(
            "available_at",
            enabled=self._partitioning or self._partition_expiration_days is not None or self._require_partition_filter,
            expiration_days=self._partition_expiration_days,
            require_filter=self._require_partition_filter,
        )
        return f"{partition_clause} CLUSTER BY channel, status, available_at{options_clause}"

    def _table_ddl(self) -> str:
        """Build BigQuery CREATE TABLE with CLUSTER BY optimization."""
        payload_type, metadata_type, timestamp_type = self._column_types()
        string_type = self._string_type(0)
        integer_type = self._integer_type()
        ts_default = self._timestamp_default()
        table_clause = self._table_clause()
        return f"CREATE TABLE IF NOT EXISTS {self.table_name} (event_id {string_type} NOT NULL, channel {string_type} NOT NULL, payload_json {payload_type} NOT NULL, metadata_json {metadata_type}, status {string_type} NOT NULL DEFAULT 'pending', available_at {timestamp_type} NOT NULL DEFAULT {ts_default}, lease_expires_at {timestamp_type}, attempts {integer_type} NOT NULL DEFAULT 0, created_at {timestamp_type} NOT NULL DEFAULT {ts_default}, acknowledged_at {timestamp_type}){table_clause}"

    def _schema_target(self) -> SchemaTarget:
        return _bigquery_additive_target(super()._schema_target())
