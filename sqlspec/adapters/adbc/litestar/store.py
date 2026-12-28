"""ADBC session store for Litestar integration with multi-dialect support."""

import contextlib
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, Final

from sqlspec.adapters.adbc.core import (
    _DB2_INDEX_EXISTS_SQL,
    _DB2_TABLE_EXISTS_SQL,
    _TERADATA_TABLE_EXISTS_SQL,
    is_postgres_dialect,
    resolve_dialect_name,
    resolve_reconcile_adbc_dialect,
    split_teradata_table_name,
)
from sqlspec.adapters.adbc.core import split_db2_table_name as _split_db2_table_name
from sqlspec.exceptions import IntegrityError
from sqlspec.extensions.litestar.store import BaseSQLSpecStore, BaseSyncSQLSpecStore, CompanionIndex
from sqlspec.migrations.schema import DropStatement, SchemaTarget
from sqlspec.utils.text import normalize_identifier

if TYPE_CHECKING:
    from collections.abc import Callable
    from datetime import timedelta

    from sqlspec.adapters.adbc.config import AdbcConfig

__all__ = ("AdbcStore",)

_CURRENT_TIMESTAMP_EXPRS: Final[dict[str, str]] = {
    "oracle": "SYSTIMESTAMP AT TIME ZONE 'UTC'",
    "db2": "CURRENT TIMESTAMP",
    "mssql": "SYSUTCDATETIME()",
    "mysql": "UTC_TIMESTAMP()",
    "mariadb": "UTC_TIMESTAMP()",
    "bigquery": "CURRENT_TIMESTAMP()",
    "snowflake": "CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP())",
    "sqlite": "strftime('%Y-%m-%dT%H:%M:%f', 'now')",
}

_TABLE_DDL_TEMPLATES: Final[dict[str, str]] = {
    "teradata": (
        "CREATE MULTISET TABLE {table} ("
        "session_id VARCHAR(255) NOT NULL PRIMARY KEY, data BLOB NOT NULL, "
        "expires_at TIMESTAMP(6) WITH TIME ZONE)"
    ),
    "postgres": """
            CREATE TABLE IF NOT EXISTS {table} (
                session_id TEXT PRIMARY KEY,
                data BYTEA NOT NULL,
                expires_at TIMESTAMPTZ
            );
            CREATE INDEX IF NOT EXISTS idx_{table}_expires_at
            ON {table}(expires_at) WHERE expires_at IS NOT NULL;
            """,
    "sqlite": """
            CREATE TABLE IF NOT EXISTS {table} (
                session_id TEXT PRIMARY KEY,
                data BLOB NOT NULL,
                expires_at DATETIME
            );
            CREATE INDEX IF NOT EXISTS idx_{table}_expires_at
            ON {table}(expires_at);
            """,
    "duckdb": """
            CREATE TABLE IF NOT EXISTS {table} (
                session_id VARCHAR PRIMARY KEY,
                data BLOB NOT NULL,
                expires_at TIMESTAMP
            );
            CREATE INDEX IF NOT EXISTS idx_{table}_expires_at
            ON {table}(expires_at);
            """,
    "mysql": """
            CREATE TABLE IF NOT EXISTS {table} (
                session_id VARCHAR(255) PRIMARY KEY,
                data BLOB NOT NULL,
                expires_at DATETIME
            );
            CREATE INDEX idx_{table}_expires_at
            ON {table}(expires_at);
            """,
    "mariadb": """
            CREATE TABLE IF NOT EXISTS {table} (
                session_id VARCHAR(255) PRIMARY KEY,
                data BLOB NOT NULL,
                expires_at DATETIME
            );
            CREATE INDEX idx_{table}_expires_at
            ON {table}(expires_at);
            """,
    "bigquery": """
            CREATE TABLE IF NOT EXISTS {table} (
                session_id STRING NOT NULL,
                data BYTES NOT NULL,
                expires_at TIMESTAMP
            )
            """,
    "snowflake": """
            CREATE TABLE IF NOT EXISTS {table} (
                session_id VARCHAR(255) PRIMARY KEY,
                data BINARY NOT NULL,
                expires_at TIMESTAMP WITH TIME ZONE
            )
            """,
    "oracle": """
            BEGIN
                EXECUTE IMMEDIATE 'CREATE TABLE {table} (
                    session_id VARCHAR2(255) PRIMARY KEY,
                    data BLOB NOT NULL,
                    expires_at TIMESTAMP WITH TIME ZONE
                )';
            EXCEPTION
                WHEN OTHERS THEN
                    IF SQLCODE != -955 THEN
                        RAISE;
                    END IF;
            END;
            """,
    "db2": """
            CREATE TABLE {table} (
                session_id VARCHAR(255) NOT NULL PRIMARY KEY,
                data BLOB NOT NULL,
                expires_at TIMESTAMP
            )
            """,
    "mssql": """
            IF OBJECT_ID(N'{table}', N'U') IS NULL
            CREATE TABLE {table} (
                session_id NVARCHAR(255) PRIMARY KEY,
                data VARBINARY(MAX) NOT NULL,
                expires_at DATETIME2
            );
            IF NOT EXISTS (
                SELECT 1 FROM sys.indexes
                WHERE name = N'idx_{table}_expires_at'
                AND object_id = OBJECT_ID(N'{table}')
            )
            CREATE INDEX idx_{table}_expires_at
            ON {table}(expires_at) WHERE expires_at IS NOT NULL;
            """,
}

_DEFAULT_TABLE_DDL_TEMPLATE: Final = """
        CREATE TABLE IF NOT EXISTS {table} (
            session_id TEXT PRIMARY KEY,
            data BYTEA NOT NULL,
            expires_at TIMESTAMPTZ
        );
        CREATE INDEX IF NOT EXISTS idx_{table}_expires_at
        ON {table}(expires_at);
        """


class AdbcStore(BaseSyncSQLSpecStore["AdbcConfig"]):
    """ADBC session store using synchronous ADBC driver."""

    __slots__ = ("_dialect",)

    def __init__(self, config: "AdbcConfig") -> None:
        super().__init__(config)
        self._dialect: str | None = None

    def prepare_schema_sync(self, driver: Any) -> None:
        """Cache dialect from explicit FlightSQL/GizmoSQL config hints or the active driver."""
        if self._dialect is not None:
            return
        connection_config = getattr(self._config, "connection_config", None)
        explicit_dialect = getattr(self._config, "explicit_statement_dialect", None)
        if isinstance(connection_config, Mapping) and (
            connection_config.get("gizmosql_backend") or connection_config.get("adbc_dialect") or explicit_dialect
        ):
            resolved = resolve_reconcile_adbc_dialect(connection_config, explicit_dialect)
            if resolved is not None:
                self._dialect = resolved
                return
        dialect_value = getattr(driver, "dialect", None)
        raw_dialect = resolve_dialect_name(dialect_value) if dialect_value else "postgres"
        if raw_dialect in {"tsql", "sqlserver"}:
            self._dialect = "mssql"
        elif raw_dialect == "postgresql":
            self._dialect = "postgres"
        else:
            self._dialect = raw_dialect

    def get_companion_indexes(self) -> list[CompanionIndex]:
        """Return dialect-specific companion index definitions for ADBC session storage."""
        dialect = self._resolve_schema_dialect()
        if dialect in {"bigquery", "snowflake"}:
            return []

        if dialect == "oracle":
            raw_schema, dot, raw_table = self._table_name.partition(".")
            schema_name = raw_schema.strip('"') or None if dot else None
            bare_table = raw_table.strip('"') if dot else self._table_name.strip('"')
            index_name = f"idx_{self._table_name.replace('.', '_')}_expires_at"
            ddl = f"""
            BEGIN
                EXECUTE IMMEDIATE 'CREATE INDEX {index_name} ON {self._table_name}(expires_at)';
            EXCEPTION
                WHEN OTHERS THEN
                    IF SQLCODE NOT IN (-955, -1408) THEN
                        RAISE;
                    END IF;
            END;
            """.strip()
            return [CompanionIndex(name=index_name, table=bare_table, schema=schema_name, ddl=ddl)]

        if dialect == "teradata":
            schema, table = split_teradata_table_name(self._table_name)
            slug = self._table_name.replace(".", "_").replace('"', "")
            name = f"idx_{slug}_expires_at"
            return [
                CompanionIndex(
                    name=name, table=table, schema=schema, ddl=f"CREATE INDEX {name} (expires_at) ON {self._table_name}"
                )
            ]

        if dialect == "db2":
            schema_name, catalog_table = _split_db2_table_name(self._table_name)
            raw_index_name = f"idx_{self._table_name.replace('.', '_')}_expires_at"
            index_name = normalize_identifier(raw_index_name, "db2")
            ddl = f"CREATE INDEX {raw_index_name} ON {self._table_name}(expires_at)"
            return [CompanionIndex(name=index_name, table=catalog_table, schema=schema_name, ddl=ddl)]

        if dialect == "mssql":
            raw_schema, dot, raw_table = self._table_name.partition(".")
            schema_name = raw_schema.strip('[]"') or None if dot else None
            bare_table = raw_table.strip('[]"') if dot else self._table_name.strip('[]"')
            index_name = f"idx_{self._table_name.replace('.', '_')}_expires_at"
            ddl = f"""
            IF NOT EXISTS (
                SELECT 1 FROM sys.indexes
                WHERE name = N'{index_name}'
                AND object_id = OBJECT_ID(N'{self._table_name}')
            )
            CREATE INDEX {index_name}
            ON {self._table_name}(expires_at) WHERE expires_at IS NOT NULL;
            """.strip()
            return [CompanionIndex(name=index_name, table=bare_table, schema=schema_name, ddl=ddl)]

        return super().get_companion_indexes()

    def downgrade_drops(self) -> "list[DropStatement]":
        """Return the extension-downgrade drops, catalog-probed on Teradata."""
        if self._get_dialect() != "teradata":
            return super().downgrade_drops()
        return [
            DropStatement(
                statement,
                exists_sql=_TERADATA_TABLE_EXISTS_SQL,
                exists_parameters=split_teradata_table_name(self._table_name),
            )
            for statement in self._drop_table_sql()
        ]

    def _validate_table_name(self, table_name: str) -> None:
        if "." in table_name and self._configured_dialect() == "teradata":
            schema_part, _, table_part = table_name.partition(".")
            if schema_part and table_part and "." not in table_part:
                BaseSQLSpecStore._ensure_table_name(schema_part)
                BaseSQLSpecStore._ensure_table_name(table_part)
                return
        BaseSQLSpecStore._ensure_table_name(table_name)

    def _configured_dialect(self) -> "str | None":
        connection_config = getattr(self._config, "connection_config", None)
        if not isinstance(connection_config, Mapping):
            return None
        return resolve_reconcile_adbc_dialect(
            connection_config, getattr(self._config, "explicit_statement_dialect", None)
        )

    def _resolve_schema_dialect(self) -> str:
        if self._dialect is not None:
            return self._dialect
        resolved = self._configured_dialect()
        if resolved is not None:
            self._dialect = resolved
            return resolved
        return self._get_dialect()

    def _schema_target(self) -> SchemaTarget:
        dialect = self._resolve_schema_dialect()
        parse_dialect = "postgres" if is_postgres_dialect(dialect) else ("tsql" if dialect == "mssql" else dialect)
        if dialect == "teradata":
            schema_name, catalog_table = split_teradata_table_name(self._table_name)
            return SchemaTarget.from_ddl(catalog_table, self._table_ddl(), schema=schema_name, dialect=parse_dialect)
        if dialect == "db2":
            schema_name, catalog_table = _split_db2_table_name(self._table_name)
            return SchemaTarget.from_ddl(catalog_table, self._table_ddl(), schema=schema_name, dialect=parse_dialect)
        raw_schema, dot, raw_table = self._table_name.partition(".")
        schema_name = raw_schema.strip('"`[]') or None if dot else None
        bare_table = raw_table.strip('"`[]') if dot else self._table_name.strip('"`[]')
        return SchemaTarget.from_ddl(bare_table, self._table_ddl(), schema=schema_name, dialect=parse_dialect)

    def _get_dialect(self) -> str:
        if self._dialect is not None:
            return self._dialect
        with self._config.provide_session() as driver:
            dialect_value = driver.dialect
            raw_dialect = resolve_dialect_name(dialect_value) if dialect_value else "postgres"
            self._dialect = "mssql" if raw_dialect in {"tsql", "sqlserver"} else raw_dialect
        return self._dialect

    def _table_ddl(self) -> str:
        dialect = self._get_dialect()
        key = "postgres" if is_postgres_dialect(dialect) else dialect
        return _TABLE_DDL_TEMPLATES.get(key, _DEFAULT_TABLE_DDL_TEMPLATE).format(table=self._table_name)

    def _get_param_placeholder(self, position: int) -> str:
        dialect = self._get_dialect()
        if is_postgres_dialect(dialect):
            return f"${position}"
        if dialect == "oracle":
            return f":{position}"
        if dialect in {"mysql", "mariadb"}:
            return "%s"
        if dialect == "bigquery":
            return f"@param{position}"
        return "?"

    def _get_current_timestamp_expr(self) -> str:
        dialect = self._get_dialect()
        if is_postgres_dialect(dialect):
            return "CURRENT_TIMESTAMP AT TIME ZONE 'UTC'"
        return _CURRENT_TIMESTAMP_EXPRS.get(dialect, "CURRENT_TIMESTAMP")

    def _run_session_write(self, action: "Callable[[Any, bool], Any]") -> Any:
        with self._store_session_sync() as store_session:
            driver = store_session.session
            try:
                result = action(driver, store_session.owned)
                if store_session.owned:
                    driver.commit()
            except Exception:
                with contextlib.suppress(Exception):
                    if store_session.owned:
                        driver.rollback()
                raise
            return result

    def _create_table(self) -> None:
        dialect = self._get_dialect()
        with self._config.provide_session() as driver:
            try:
                if dialect == "teradata":
                    schema, table = split_teradata_table_name(self._table_name)
                    if driver.select_one_or_none(_TERADATA_TABLE_EXISTS_SQL, (schema, table)) is None:
                        driver.execute(self._table_ddl())
                        driver.commit()
                    self.reconcile_companion_objects_sync(driver)
                elif dialect == "oracle":
                    index_block = f"""
                    BEGIN
                        EXECUTE IMMEDIATE 'CREATE INDEX idx_{self._table_name}_expires_at ON {self._table_name}(expires_at)';
                    EXCEPTION
                        WHEN OTHERS THEN
                            IF SQLCODE NOT IN (-955, -1408) THEN
                                RAISE;
                            END IF;
                    END;
                    """.strip()
                    driver.execute(self._table_ddl().strip())
                    driver.execute(index_block)
                elif dialect == "db2":
                    schema_name, catalog_table = _split_db2_table_name(self._table_name)
                    index_name = normalize_identifier(f"idx_{self._table_name}_expires_at", "db2")
                    if driver.select_one_or_none(_DB2_TABLE_EXISTS_SQL, (schema_name, catalog_table)) is None:
                        driver.execute(self._table_ddl().strip())
                    if driver.select_one_or_none(_DB2_INDEX_EXISTS_SQL, (schema_name, index_name)) is None:
                        driver.execute(
                            f"CREATE INDEX idx_{self._table_name}_expires_at ON {self._table_name}(expires_at)"
                        )
                else:
                    driver.execute_script(self._table_ddl())
                driver.commit()
            except Exception:
                with contextlib.suppress(Exception):
                    driver.rollback()
                raise
        self._log_table_created()

    def _drop_table_sql(self) -> "list[str]":
        dialect = self._get_dialect()
        if dialect == "teradata":
            return [f"DROP TABLE {self._table_name}"]
        if dialect in {"bigquery", "snowflake"}:
            return [f"DROP TABLE IF EXISTS {self._table_name}"]
        if dialect == "oracle":
            return [
                f"BEGIN EXECUTE IMMEDIATE 'DROP INDEX idx_{self._table_name}_expires_at'; EXCEPTION WHEN OTHERS THEN IF SQLCODE != -1418 THEN RAISE; END IF; END;",
                f"BEGIN EXECUTE IMMEDIATE 'DROP TABLE {self._table_name}'; EXCEPTION WHEN OTHERS THEN IF SQLCODE != -942 THEN RAISE; END IF; END;",
            ]
        if dialect == "db2":
            schema_name, catalog_table = _split_db2_table_name(self._table_name)
            schema_filter = f"TABSCHEMA = '{schema_name}'" if schema_name is not None else "TABSCHEMA = CURRENT SCHEMA"
            return [
                f"BEGIN IF EXISTS (SELECT 1 FROM SYSCAT.TABLES WHERE {schema_filter} AND TABNAME = '{catalog_table}') THEN EXECUTE IMMEDIATE 'DROP TABLE {self._table_name}'; END IF; END"
            ]
        if dialect == "mssql":
            return [
                f"IF EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'idx_{self._table_name}_expires_at' AND object_id = OBJECT_ID(N'{self._table_name}')) DROP INDEX idx_{self._table_name}_expires_at ON {self._table_name}",
                f"IF OBJECT_ID(N'{self._table_name}', N'U') IS NOT NULL DROP TABLE {self._table_name}",
            ]
        if dialect in {"mysql", "mariadb"}:
            return [
                f"DROP INDEX idx_{self._table_name}_expires_at ON {self._table_name}",
                f"DROP TABLE IF EXISTS {self._table_name}",
            ]
        return [f"DROP INDEX IF EXISTS idx_{self._table_name}_expires_at", f"DROP TABLE IF EXISTS {self._table_name}"]

    def _get(self, key: str, renew_for: "int | timedelta | None" = None) -> "bytes | None":
        dialect = self._get_dialect()
        p1 = self._get_param_placeholder(1)
        current_ts = self._get_current_timestamp_expr()
        select_cols = (
            "HEX(CAST(data AS VARCHAR(16336) FOR BIT DATA)) AS data, "
            "CASE WHEN expires_at IS NULL THEN 0 ELSE 1 END AS expires_at"
            if dialect == "db2"
            else "data, expires_at"
        )
        sql = (
            f"SELECT {select_cols} FROM {self._table_name} "
            f"WHERE session_id = {p1} AND (expires_at IS NULL OR expires_at > {current_ts})"
        )
        with self._store_session_sync() as store_session:
            driver = store_session.session
            result = driver.select_one_or_none(sql, key)
            if result is None:
                return None
            data = self._row_value(result, "data", 0)
            expires_at = self._row_value(result, "expires_at", 1)
            if self._is_renewal_requested(renew_for) and expires_at:
                new_expires_at = self._calculate_expires_at(renew_for)
                p2 = self._get_param_placeholder(2)
                update_sql = f"UPDATE {self._table_name} SET expires_at = {p1} WHERE session_id = {p2}"
                driver.execute(update_sql, new_expires_at, key)
                if store_session.owned:
                    driver.commit()
            if isinstance(data, str):
                try:
                    return bytes.fromhex(data)
                except ValueError:
                    return data.encode("utf-8")
            return bytes(data)

    def _upsert_via_check_and_write(
        self, driver: Any, key: str, data: bytes, expires_at: Any, p1: str, p2: str, p3: str, dialect: str
    ) -> None:
        count_alias = _count_alias(dialect)
        raw_count = _count_value(
            driver.select_one(f"SELECT COUNT(*) AS {count_alias} FROM {self._table_name} WHERE session_id = {p1}", key),
            count_alias,
        )
        exists = bool(raw_count and int(raw_count) > 0)
        if expires_at is None:
            update_sql = f"UPDATE {self._table_name} SET data = {p1}, expires_at = NULL WHERE session_id = {p2}"
            update_params: tuple[Any, ...] = (data, key)
            insert_sql = f"INSERT INTO {self._table_name} (session_id, data, expires_at) VALUES ({p1}, {p2}, NULL)"
            insert_params: tuple[Any, ...] = (key, data)
        else:
            update_sql = f"UPDATE {self._table_name} SET data = {p1}, expires_at = {p2} WHERE session_id = {p3}"
            update_params = (data, expires_at, key)
            insert_sql = f"INSERT INTO {self._table_name} (session_id, data, expires_at) VALUES ({p1}, {p2}, {p3})"
            insert_params = (key, data, expires_at)

        if exists:
            driver.execute(update_sql, *update_params)
            return
        try:
            driver.execute(insert_sql, *insert_params)
        except IntegrityError:
            driver.execute(update_sql, *update_params)

    def _set(self, key: str, value: "str | bytes", expires_in: "int | timedelta | None" = None) -> None:
        data = self._value_to_bytes(value)
        expires_at = self._calculate_expires_at(expires_in)
        dialect = self._get_dialect()
        p1 = self._get_param_placeholder(1)
        p2 = self._get_param_placeholder(2)
        p3 = self._get_param_placeholder(3)

        if dialect in {"bigquery", "oracle", "db2", "mssql", "teradata"}:
            self._run_session_write(
                lambda driver, _owned: self._upsert_via_check_and_write(
                    driver, key, data, expires_at, p1, p2, p3, dialect
                )
            )
            return

        params: tuple[Any, ...] = (key, data, expires_at)
        if dialect == "sqlite":
            sql = f"INSERT OR REPLACE INTO {self._table_name} (session_id, data, expires_at) VALUES ({p1}, {p2}, {p3})"
        elif is_postgres_dialect(dialect) or dialect == "duckdb":
            if expires_at is None:
                sql = (
                    f"INSERT INTO {self._table_name} (session_id, data, expires_at) VALUES ({p1}, {p2}, NULL) "
                    "ON CONFLICT (session_id) DO UPDATE SET data = EXCLUDED.data, expires_at = NULL"
                )
                params = (key, data)
            else:
                sql = (
                    f"INSERT INTO {self._table_name} (session_id, data, expires_at) VALUES ({p1}, {p2}, {p3}) "
                    "ON CONFLICT (session_id) DO UPDATE SET data = EXCLUDED.data, expires_at = EXCLUDED.expires_at"
                )
        elif dialect in {"mysql", "mariadb"}:
            sql = (
                f"INSERT INTO {self._table_name} (session_id, data, expires_at) VALUES ({p1}, {p2}, {p3}) "
                "ON DUPLICATE KEY UPDATE data = VALUES(data), expires_at = VALUES(expires_at)"
            )
        elif dialect == "snowflake":
            bind_hex = data.hex()
            expires_expr = "NULL" if expires_at is None else p3
            sql = (
                f"MERGE INTO {self._table_name} t "
                f"USING (SELECT {p1} AS session_id, TO_BINARY({p2}, 'HEX') AS data, {expires_expr} AS expires_at) s "
                "ON t.session_id = s.session_id "
                "WHEN MATCHED THEN UPDATE SET data = s.data, expires_at = s.expires_at "
                "WHEN NOT MATCHED THEN INSERT (session_id, data, expires_at) "
                "VALUES (s.session_id, s.data, s.expires_at)"
            )
            params = (key, bind_hex) if expires_at is None else (key, bind_hex, expires_at)
        else:
            sql = (
                f"INSERT INTO {self._table_name} (session_id, data, expires_at) VALUES ({p1}, {p2}, {p3}) "
                "ON CONFLICT (session_id) DO UPDATE SET data = EXCLUDED.data, expires_at = EXCLUDED.expires_at"
            )
        self._run_session_write(lambda driver, _owned: driver.execute(sql, *params))

    def _delete(self, key: str) -> None:
        sql = f"DELETE FROM {self._table_name} WHERE session_id = {self._get_param_placeholder(1)}"
        self._run_session_write(lambda driver, _owned: driver.execute(sql, key))

    def _delete_all(self) -> None:
        sql = f"DELETE FROM {self._table_name}"
        self._run_session_write(lambda driver, _owned: driver.execute(sql))

    def _exists(self, key: str) -> bool:
        p1 = self._get_param_placeholder(1)
        current_ts = self._get_current_timestamp_expr()
        sql = (
            f"SELECT 1 FROM {self._table_name} "
            f"WHERE session_id = {p1} AND (expires_at IS NULL OR expires_at > {current_ts})"
        )
        with self._store_session_sync() as store_session:
            return store_session.session.select_one_or_none(sql, key) is not None

    def _expires_in(self, key: str) -> "int | None":
        dialect = self._get_dialect()
        sql = (
            f"SELECT expires_at FROM {self._table_name} "
            f"WHERE session_id = {self._get_param_placeholder(1)} AND expires_at IS NOT NULL"
        )
        with self._store_session_sync() as store_session:
            result = store_session.session.select_one_or_none(sql, key)
            if result is None:
                return None
            return self._seconds_until_expiry(self._row_value(result, "expires_at", 0), parse_iso=dialect == "sqlite")

    def _delete_expired(self) -> int:
        current_ts = self._get_current_timestamp_expr()
        dialect = self._get_dialect()
        is_pg = is_postgres_dialect(dialect)

        with self._store_session_sync() as store_session:
            driver = store_session.session
            try:
                if is_pg:
                    exec_result = driver.execute(
                        f"DELETE FROM {self._table_name} WHERE expires_at <= {current_ts} RETURNING session_id"
                    )
                    if store_session.owned:
                        driver.commit()
                    count = int(exec_result.rows_affected)
                else:
                    count_alias = _count_alias(dialect)
                    result = driver.select_one(
                        f"SELECT COUNT(*) AS {count_alias} FROM {self._table_name} WHERE expires_at <= {current_ts}"
                    )
                    raw_count = _count_value(result, count_alias)
                    count = int(raw_count) if raw_count else 0
                    if count > 0:
                        driver.execute(f"DELETE FROM {self._table_name} WHERE expires_at <= {current_ts}")
                        if store_session.owned:
                            driver.commit()
                if count > 0:
                    self._log_delete_expired(count)
            except Exception:
                with contextlib.suppress(Exception):
                    if store_session.owned:
                        driver.rollback()
                raise
            else:
                return count


def _count_alias(dialect: str) -> str:
    """Return the COUNT(*) column alias, avoiding Teradata's reserved COUNT keyword."""
    return "row_count" if dialect == "teradata" else "count"


def _count_value(row: "dict[str, Any] | None", alias: str) -> Any:
    """Return a COUNT alias from a row regardless of the backend's label case."""
    if not row:
        return 0
    return row.get(alias, row.get(alias.upper(), 0))
