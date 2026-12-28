"""BigQuery session store for Litestar integration.

BigQuery statements run as independent jobs without a request-scoped transaction, so this store
always uses its own client connection instead of the request session.
"""

from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, ClassVar, NotRequired, cast

from sqlspec.adapters.bigquery.core import _bigquery_partition_clauses, _positive_int_or_none, resolve_dataset_id
from sqlspec.adapters.bigquery.events.store import _bigquery_additive_target
from sqlspec.config import LitestarConfig
from sqlspec.extensions.litestar.store import BaseSQLSpecStore, BaseSyncSQLSpecStore

if TYPE_CHECKING:
    from sqlspec.adapters.bigquery.config import BigQueryConfig
    from sqlspec.migrations.schema import SchemaTarget

__all__ = ("BigQueryLitestarConfig", "BigQueryStore")


class BigQueryLitestarConfig(LitestarConfig):
    """BigQuery-specific Litestar settings.

    Use inside ``extension_config["litestar"]`` with this adapter's session store.
    """

    partitioning: NotRequired[bool]
    """Partition sessions by expiration date. Default: False."""

    partition_expiration_days: NotRequired[int]
    """Partition expiration in days."""

    require_partition_filter: NotRequired[bool]
    """Require a partition filter for session queries."""


class BigQueryStore(BaseSyncSQLSpecStore["BigQueryConfig"]):
    """BigQuery session store using synchronous BigQuery driver."""

    __slots__ = ("_partition_expiration_days", "_partitioning", "_require_partition_filter")
    _use_lease_runner: ClassVar[bool] = False
    _create_table_commits: ClassVar[bool] = False
    _dialect: ClassVar[str] = "bigquery"
    extension_config_options: ClassVar[frozenset[str]] = BaseSQLSpecStore.extension_config_options | frozenset({
        "partition_expiration_days",
        "partitioning",
        "require_partition_filter",
    })

    def __init__(self, config: "BigQueryConfig") -> None:
        super().__init__(config)
        settings = cast("dict[str, Any]", config.extension_config.get("litestar", {}))
        self._partitioning = bool(settings.get("partitioning", False))
        self._partition_expiration_days = _positive_int_or_none(
            settings.get("partition_expiration_days"), "partition_expiration_days"
        )
        self._require_partition_filter = bool(settings.get("require_partition_filter", False))
        dataset_id = resolve_dataset_id(config)
        if dataset_id and "." not in self._table_name:
            self._table_name = f"{dataset_id}.{self._table_name}"

    def _table_ddl(self) -> str:
        """Get BigQuery CREATE TABLE SQL with optimized schema."""
        partition_clause, options_clause = _bigquery_partition_clauses(
            "expires_at",
            enabled=self._partitioning or self._partition_expiration_days is not None or self._require_partition_filter,
            expiration_days=self._partition_expiration_days,
            require_filter=self._require_partition_filter,
        )
        return f"""
        CREATE TABLE IF NOT EXISTS {self._table_name} (
            session_id STRING NOT NULL,
            data BYTES NOT NULL,
            expires_at TIMESTAMP,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
        )
        {partition_clause}CLUSTER BY session_id{options_clause}
        """

    def _drop_table_sql(self) -> "list[str]":
        return [f"DROP TABLE IF EXISTS {self._table_name}"]

    def _schema_target(self) -> "SchemaTarget":
        return _bigquery_additive_target(super()._schema_target())

    def _partition_filter(self, qualifier: str = "") -> str:
        if not self._require_partition_filter:
            return ""
        prefix = f"{qualifier}." if qualifier else ""
        return f" AND ({prefix}expires_at IS NULL OR {prefix}expires_at >= TIMESTAMP('1970-01-01 00:00:00+00'))"

    def _ensure_utc(self, dt: "datetime | None") -> "datetime | None":
        if dt is None:
            return None
        return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt

    def _get(self, key: str, renew_for: "int | timedelta | None" = None) -> "bytes | None":
        sql = f"""
        SELECT data, expires_at FROM {self._table_name}
        WHERE session_id = @session_id
        AND (expires_at IS NULL OR expires_at > CURRENT_TIMESTAMP())
        """
        with self._config.provide_session() as driver:
            result = driver.select_one_or_none(sql, session_id=key)
            if result is None:
                return None
            data = result.get("data")
            expires_at = result.get("expires_at")
            if self._is_renewal_requested(renew_for) and expires_at is not None:
                new_expires_at_ts = self._ensure_utc(self._calculate_expires_at(renew_for))
                if new_expires_at_ts is not None:
                    update_sql = f"""
                    UPDATE {self._table_name}
                    SET expires_at = @expires_at
                    WHERE session_id = @session_id{self._partition_filter()}
                    """
                    driver.execute(update_sql, expires_at=new_expires_at_ts, session_id=key)
            return bytes(data) if data is not None else None

    def _set(self, key: str, value: "str | bytes", expires_in: "int | timedelta | None" = None) -> None:
        data = self._value_to_bytes(value)
        expires_at_ts = self._ensure_utc(self._calculate_expires_at(expires_in))
        sql = f"""
        MERGE {self._table_name} AS target
        USING (SELECT @session_id AS session_id, @data AS data, @expires_at AS expires_at) AS source
        ON target.session_id = source.session_id{self._partition_filter("target")}
        WHEN MATCHED THEN
            UPDATE SET data = source.data, expires_at = source.expires_at
        WHEN NOT MATCHED THEN
            INSERT (session_id, data, expires_at, created_at)
            VALUES (source.session_id, source.data, source.expires_at, CURRENT_TIMESTAMP())
        """
        with self._config.provide_session() as driver:
            driver.execute(sql, session_id=key, data=data, expires_at=expires_at_ts)

    def _delete(self, key: str) -> None:
        sql = f"DELETE FROM {self._table_name} WHERE session_id = @session_id{self._partition_filter()}"
        with self._config.provide_session() as driver:
            driver.execute(sql, session_id=key)

    def _delete_all(self) -> None:
        sql = f"DELETE FROM {self._table_name} WHERE TRUE{self._partition_filter()}"
        with self._config.provide_session() as driver:
            driver.execute(sql)
        self._log_delete_all()

    def _exists(self, key: str) -> bool:
        sql = f"""
        SELECT 1 FROM {self._table_name}
        WHERE session_id = @session_id
        AND (expires_at IS NULL OR expires_at > CURRENT_TIMESTAMP())
        LIMIT 1
        """
        with self._config.provide_session() as driver:
            return driver.select_one_or_none(sql, session_id=key) is not None

    def _expires_in(self, key: str) -> "int | None":
        sql = f"""
        SELECT expires_at FROM {self._table_name}
        WHERE session_id = @session_id{self._partition_filter()}
        """
        with self._config.provide_session() as driver:
            result = driver.select_one_or_none(sql, session_id=key)
            if result is None:
                return None
            return self._seconds_until_expiry(self._ensure_utc(result.get("expires_at")))

    def _delete_expired(self) -> int:
        sql = f"DELETE FROM {self._table_name} WHERE expires_at <= CURRENT_TIMESTAMP(){self._partition_filter()}"
        with self._config.provide_session() as driver:
            result = driver.execute(sql)
            count = result.get_affected_count()
            if count > 0:
                self._log_delete_expired(count)
            return count
