"""Declarative registry of all 27 SQLSpec adapters for unit contract suites."""

import importlib
from dataclasses import dataclass
from typing import Any, Literal

import pytest

from sqlspec.utils.module_loader import import_optional

__all__ = (
    "ADAPTER_SPECS",
    "ADAPTER_SPEC_BY_NAME",
    "AdapterSpec",
    "AdapterVariantSpec",
    "all_config_variants",
    "cache_hit_variants",
    "execute_many_hit_variants",
    "load_adapter_attr",
    "load_adapter_module",
    "migration_variants",
    "pool_specs",
    "raw_select_hit_variants",
    "tenant_variants",
    "type_converter_specs",
)

AdapterMode = Literal["sync", "async"]


@dataclass(frozen=True)
class AdapterVariantSpec:
    """Sync or async concrete class wiring for one adapter variant."""

    adapter: str
    mode: AdapterMode
    config_class: str
    driver_class: str
    litestar_store_class: str
    events_store_class: str
    data_dictionary_class: str
    dialect: str
    data_dictionary_dialect: str
    supports_connection_pooling: bool = True
    litestar_renewal_mode: str = "sync_tuple_cursor"
    pool_class: str | None = None
    tenant_strategy_classes: tuple[str, ...] = ()
    tenant_lease_class: str | None = None
    migration_tracker_class: str | None = None
    cache_hit_executor: str | None = None
    raw_select_executor: str | None = None
    execute_many_hit_executor: str | None = None

    @property
    def id(self) -> str:
        """Return a stable pytest parameter identifier for this adapter variant."""
        return f"{self.adapter}-{self.mode}"

    @property
    def is_async(self) -> bool:
        """Return True when this variant targets asynchronous execution."""
        return self.mode == "async"


@dataclass(frozen=True)
class AdapterSpec:
    """Declarative metadata and capability flags for one SQLSpec adapter package."""

    name: str
    variants: tuple[AdapterVariantSpec, ...]
    optional_dependencies: tuple[str, ...] = ()
    has_pool: bool = False
    has_cache_hit_executor: bool = False
    has_raw_select_executor: bool = False
    has_execute_many_hit_executor: bool = False
    has_tenant: bool = False
    has_litestar_store: bool = True
    has_events_store: bool = True
    has_data_dictionary: bool = True
    has_migrations: bool = False
    has_type_converter: bool = False
    has_default_statement_config: bool = True
    statement_config_builder: str = "build_statement_config"
    create_mapped_exception_accepts_logger: bool = True
    apply_driver_features_extra_params: tuple[str, ...] = ()
    strict_driver_features: bool = False
    maps_generic_exceptions: bool = False
    pool_adapter_name: str | None = None
    tenant_validator: str | None = None

    @property
    def sync_variant(self) -> AdapterVariantSpec | None:
        """Return the synchronous variant when the adapter provides one."""
        for variant in self.variants:
            if variant.mode == "sync":
                return variant
        return None

    @property
    def async_variant(self) -> AdapterVariantSpec | None:
        """Return the asynchronous variant when the adapter provides one."""
        for variant in self.variants:
            if variant.mode == "async":
                return variant
        return None

    @property
    def config_classes(self) -> tuple[str, ...]:
        """Return all concrete Config class names exported by this adapter."""
        return tuple(variant.config_class for variant in self.variants)

    @property
    def driver_classes(self) -> tuple[str, ...]:
        """Return all concrete Driver class names exported by this adapter."""
        return tuple(variant.driver_class for variant in self.variants)


ADAPTER_SPECS: tuple[AdapterSpec, ...] = (
    AdapterSpec(
        name="adbc",
        variants=(
            AdapterVariantSpec(
                adapter="adbc",
                mode="sync",
                config_class="AdbcConfig",
                driver_class="AdbcDriver",
                litestar_store_class="AdbcStore",
                events_store_class="AdbcEventQueueStore",
                data_dictionary_class="AdbcDataDictionary",
                dialect="sqlite",
                data_dictionary_dialect="generic",
                litestar_renewal_mode="adbc_session",
                pool_class="AdbcConnectionPool",
                cache_hit_executor="execute_cache_hit",
                raw_select_executor="execute_raw_select_hit",
                execute_many_hit_executor="execute_many_cache_hit",
            ),
        ),
        optional_dependencies=("adbc_driver_manager",),
        has_pool=True,
        has_cache_hit_executor=True,
        has_raw_select_executor=True,
        has_execute_many_hit_executor=True,
        has_type_converter=True,
        has_default_statement_config=False,
        statement_config_builder="get_statement_config",
    ),
    AdapterSpec(
        name="aiomysql",
        variants=(
            AdapterVariantSpec(
                adapter="aiomysql",
                mode="async",
                config_class="AiomysqlConfig",
                driver_class="AiomysqlDriver",
                litestar_store_class="AiomysqlStore",
                events_store_class="AiomysqlEventQueueStore",
                data_dictionary_class="AiomysqlDataDictionary",
                dialect="mysql",
                data_dictionary_dialect="mysql",
                litestar_renewal_mode="async_tuple_cursor",
                cache_hit_executor="execute_cache_hit",
                raw_select_executor="execute_raw_select_hit",
                execute_many_hit_executor="execute_many_cache_hit",
            ),
        ),
        optional_dependencies=("aiomysql",),
        has_cache_hit_executor=True,
        has_raw_select_executor=True,
        has_execute_many_hit_executor=True,
    ),
    AdapterSpec(
        name="aiosqlite",
        variants=(
            AdapterVariantSpec(
                adapter="aiosqlite",
                mode="async",
                config_class="AiosqliteConfig",
                driver_class="AiosqliteDriver",
                litestar_store_class="AiosqliteStore",
                events_store_class="AiosqliteEventQueueStore",
                data_dictionary_class="AiosqliteDataDictionary",
                dialect="sqlite",
                data_dictionary_dialect="sqlite",
                litestar_renewal_mode="aiosqlite_conn",
                pool_class="AiosqliteConnectionPool",
                cache_hit_executor="execute_cache_hit",
                raw_select_executor="execute_raw_select_hit",
                execute_many_hit_executor="execute_many_cache_hit",
            ),
        ),
        optional_dependencies=("aiosqlite",),
        has_pool=True,
        has_cache_hit_executor=True,
        has_raw_select_executor=True,
        has_execute_many_hit_executor=True,
        has_type_converter=True,
        pool_adapter_name="aiosqlite",
    ),
    AdapterSpec(
        name="arrow_odbc",
        variants=(
            AdapterVariantSpec(
                adapter="arrow_odbc",
                mode="sync",
                config_class="ArrowOdbcConfig",
                driver_class="ArrowOdbcDriver",
                litestar_store_class="ArrowOdbcStore",
                events_store_class="ArrowOdbcEventQueueStore",
                data_dictionary_class="ArrowOdbcDataDictionary",
                dialect="sqlite",
                data_dictionary_dialect="sqlite",
                supports_connection_pooling=False,
                litestar_renewal_mode="arrow_odbc_session",
            ),
        ),
        optional_dependencies=("arrow_odbc",),
        has_type_converter=True,
    ),
    AdapterSpec(
        name="asyncmy",
        variants=(
            AdapterVariantSpec(
                adapter="asyncmy",
                mode="async",
                config_class="AsyncmyConfig",
                driver_class="AsyncmyDriver",
                litestar_store_class="AsyncmyStore",
                events_store_class="AsyncmyEventQueueStore",
                data_dictionary_class="AsyncmyDataDictionary",
                dialect="mysql",
                data_dictionary_dialect="mysql",
                litestar_renewal_mode="async_tuple_cursor",
                cache_hit_executor="execute_cache_hit",
                raw_select_executor="execute_raw_select_hit",
                execute_many_hit_executor="execute_many_cache_hit",
            ),
        ),
        optional_dependencies=("asyncmy",),
        has_cache_hit_executor=True,
        has_raw_select_executor=True,
        has_execute_many_hit_executor=True,
    ),
    AdapterSpec(
        name="asyncpg",
        variants=(
            AdapterVariantSpec(
                adapter="asyncpg",
                mode="async",
                config_class="AsyncpgConfig",
                driver_class="AsyncpgDriver",
                litestar_store_class="AsyncpgStore",
                events_store_class="AsyncpgEventQueueStore",
                data_dictionary_class="AsyncpgDataDictionary",
                dialect="postgres",
                data_dictionary_dialect="postgres",
                litestar_renewal_mode="async_fetch",
                tenant_strategy_classes=("AsyncpgRLSStrategy",),
                tenant_lease_class="AsyncpgTenantLease",
                cache_hit_executor="execute_cache_hit",
                raw_select_executor="execute_raw_select_hit",
                execute_many_hit_executor="execute_many_cache_hit",
            ),
        ),
        optional_dependencies=("asyncpg",),
        has_cache_hit_executor=True,
        has_raw_select_executor=True,
        has_execute_many_hit_executor=True,
        has_tenant=True,
        tenant_validator="validate_asyncpg_tenant_config",
    ),
    AdapterSpec(
        name="bigquery",
        variants=(
            AdapterVariantSpec(
                adapter="bigquery",
                mode="sync",
                config_class="BigQueryConfig",
                driver_class="BigQueryDriver",
                litestar_store_class="BigQueryStore",
                events_store_class="BigQueryEventQueueStore",
                data_dictionary_class="BigQueryDataDictionary",
                dialect="bigquery",
                data_dictionary_dialect="bigquery",
                supports_connection_pooling=False,
                litestar_renewal_mode="sync_session",
            ),
        ),
        optional_dependencies=("google.cloud.bigquery",),
    ),
    AdapterSpec(
        name="cockroach_asyncpg",
        variants=(
            AdapterVariantSpec(
                adapter="cockroach_asyncpg",
                mode="async",
                config_class="CockroachAsyncpgConfig",
                driver_class="CockroachAsyncpgDriver",
                litestar_store_class="CockroachAsyncpgStore",
                events_store_class="CockroachAsyncpgEventQueueStore",
                data_dictionary_class="CockroachAsyncpgDataDictionary",
                dialect="postgres",
                data_dictionary_dialect="cockroachdb",
                litestar_renewal_mode="async_fetch",
                tenant_strategy_classes=("CockroachAsyncpgRLSStrategy",),
                tenant_lease_class="CockroachAsyncpgTenantLease",
                cache_hit_executor="execute_cache_hit",
            ),
        ),
        optional_dependencies=("asyncpg",),
        has_cache_hit_executor=True,
        has_tenant=True,
        tenant_validator="validate_cockroach_asyncpg_tenant_config",
    ),
    AdapterSpec(
        name="cockroach_psycopg",
        variants=(
            AdapterVariantSpec(
                adapter="cockroach_psycopg",
                mode="sync",
                config_class="CockroachPsycopgSyncConfig",
                driver_class="CockroachPsycopgSyncDriver",
                litestar_store_class="CockroachPsycopgSyncStore",
                events_store_class="CockroachPsycopgSyncEventQueueStore",
                data_dictionary_class="CockroachPsycopgSyncDataDictionary",
                dialect="postgres",
                data_dictionary_dialect="cockroachdb",
                litestar_renewal_mode="sync_dict_cursor",
                tenant_strategy_classes=("CockroachPsycopgSyncRLSStrategy",),
                tenant_lease_class="CockroachPsycopgSyncTenantLease",
                cache_hit_executor="execute_cache_hit",
            ),
            AdapterVariantSpec(
                adapter="cockroach_psycopg",
                mode="async",
                config_class="CockroachPsycopgAsyncConfig",
                driver_class="CockroachPsycopgAsyncDriver",
                litestar_store_class="CockroachPsycopgAsyncStore",
                events_store_class="CockroachPsycopgAsyncEventQueueStore",
                data_dictionary_class="CockroachPsycopgAsyncDataDictionary",
                dialect="postgres",
                data_dictionary_dialect="cockroachdb",
                litestar_renewal_mode="async_dict_cursor",
                tenant_strategy_classes=("CockroachPsycopgAsyncRLSStrategy",),
                tenant_lease_class="CockroachPsycopgAsyncTenantLease",
                cache_hit_executor="execute_cache_hit_async",
            ),
        ),
        optional_dependencies=("psycopg",),
        has_cache_hit_executor=True,
        has_tenant=True,
        tenant_validator="validate_cockroach_psycopg_tenant_config",
    ),
    AdapterSpec(
        name="databricks",
        variants=(
            AdapterVariantSpec(
                adapter="databricks",
                mode="sync",
                config_class="DatabricksConfig",
                driver_class="DatabricksDriver",
                litestar_store_class="DatabricksStore",
                events_store_class="DatabricksEventQueueStore",
                data_dictionary_class="DatabricksSyncDataDictionary",
                dialect="databricks",
                data_dictionary_dialect="databricks",
                litestar_renewal_mode="sync_session",
                pool_class="DatabricksConnectionPool",
                tenant_strategy_classes=("DatabricksCatalogSchemaStrategy",),
                tenant_lease_class="DatabricksTenantLease",
                migration_tracker_class="DatabricksSyncMigrationTracker",
            ),
        ),
        optional_dependencies=("databricks.sql",),
        has_pool=True,
        has_tenant=True,
        has_migrations=True,
        has_type_converter=True,
        apply_driver_features_extra_params=("paramstyle", "override_paramstyle"),
        tenant_validator="validate_databricks_tenant_identifier",
    ),
    AdapterSpec(
        name="db2",
        variants=(
            AdapterVariantSpec(
                adapter="db2",
                mode="sync",
                config_class="Db2SyncConfig",
                driver_class="Db2SyncDriver",
                litestar_store_class="Db2SyncStore",
                events_store_class="Db2SyncEventQueueStore",
                data_dictionary_class="Db2SyncDataDictionary",
                dialect="db2",
                data_dictionary_dialect="db2",
                litestar_renewal_mode="sync_session",
                pool_class="Db2SyncConnectionPool",
                tenant_strategy_classes=("Db2SyncGlobalVariableStrategy",),
                tenant_lease_class="Db2SyncTenantLease",
                migration_tracker_class="Db2SyncMigrationTracker",
                cache_hit_executor="execute_cache_hit",
            ),
            AdapterVariantSpec(
                adapter="db2",
                mode="async",
                config_class="Db2AsyncConfig",
                driver_class="Db2AsyncDriver",
                litestar_store_class="Db2AsyncStore",
                events_store_class="Db2AsyncEventQueueStore",
                data_dictionary_class="Db2AsyncDataDictionary",
                dialect="db2",
                data_dictionary_dialect="db2",
                litestar_renewal_mode="async_session",
                pool_class="Db2AsyncConnectionPool",
                tenant_strategy_classes=("Db2AsyncGlobalVariableStrategy",),
                tenant_lease_class="Db2AsyncTenantLease",
                migration_tracker_class="Db2AsyncMigrationTracker",
                cache_hit_executor="execute_cache_hit_async",
            ),
        ),
        optional_dependencies=("ibm_db",),
        has_pool=True,
        has_cache_hit_executor=True,
        has_tenant=True,
        has_migrations=True,
        pool_adapter_name="db2",
        tenant_validator="validate_global_variable",
    ),
    AdapterSpec(
        name="duckdb",
        variants=(
            AdapterVariantSpec(
                adapter="duckdb",
                mode="sync",
                config_class="DuckDBConfig",
                driver_class="DuckDBDriver",
                litestar_store_class="DuckDBStore",
                events_store_class="DuckDBEventQueueStore",
                data_dictionary_class="DuckDBDataDictionary",
                dialect="duckdb",
                data_dictionary_dialect="duckdb",
                litestar_renewal_mode="duckdb_conn",
                pool_class="DuckDBConnectionPool",
                cache_hit_executor="execute_cache_hit",
                raw_select_executor="execute_raw_select_hit",
                execute_many_hit_executor="execute_many_cache_hit",
            ),
        ),
        optional_dependencies=("duckdb",),
        has_pool=True,
        has_cache_hit_executor=True,
        has_raw_select_executor=True,
        has_execute_many_hit_executor=True,
        pool_adapter_name="duckdb",
    ),
    AdapterSpec(
        name="mssql_python",
        variants=(
            AdapterVariantSpec(
                adapter="mssql_python",
                mode="sync",
                config_class="MssqlPythonConfig",
                driver_class="MssqlPythonDriver",
                litestar_store_class="MssqlPythonStore",
                events_store_class="MssqlPythonEventQueueStore",
                data_dictionary_class="MssqlPythonSyncDataDictionary",
                dialect="tsql",
                data_dictionary_dialect="mssql",
                litestar_renewal_mode="sync_tuple_cursor",
                pool_class="MssqlPythonConnectionPool",
                tenant_strategy_classes=("MssqlPythonSessionContextStrategy",),
                tenant_lease_class="MssqlPythonTenantLease",
                migration_tracker_class="MssqlPythonSyncMigrationTracker",
                cache_hit_executor="execute_cache_hit",
            ),
        ),
        optional_dependencies=("mssql_python",),
        has_pool=True,
        has_cache_hit_executor=True,
        has_tenant=True,
        has_migrations=True,
        has_type_converter=True,
    ),
    AdapterSpec(
        name="mysqlconnector",
        variants=(
            AdapterVariantSpec(
                adapter="mysqlconnector",
                mode="sync",
                config_class="MysqlConnectorSyncConfig",
                driver_class="MysqlConnectorSyncDriver",
                litestar_store_class="MysqlConnectorSyncStore",
                events_store_class="MysqlConnectorSyncEventQueueStore",
                data_dictionary_class="MysqlConnectorSyncDataDictionary",
                dialect="mysql",
                data_dictionary_dialect="mysql",
                litestar_renewal_mode="sync_tuple_cursor",
                cache_hit_executor="execute_cache_hit",
                raw_select_executor="execute_raw_select_hit",
                execute_many_hit_executor="execute_many_cache_hit",
            ),
            AdapterVariantSpec(
                adapter="mysqlconnector",
                mode="async",
                config_class="MysqlConnectorAsyncConfig",
                driver_class="MysqlConnectorAsyncDriver",
                litestar_store_class="MysqlConnectorAsyncStore",
                events_store_class="MysqlConnectorAsyncEventQueueStore",
                data_dictionary_class="MysqlConnectorAsyncDataDictionary",
                dialect="mysql",
                data_dictionary_dialect="mysql",
                litestar_renewal_mode="async_tuple_cursor",
                cache_hit_executor="execute_cache_hit_async",
                raw_select_executor="execute_raw_select_hit_async",
                execute_many_hit_executor="execute_many_cache_hit_async",
            ),
        ),
        optional_dependencies=("mysql.connector",),
        has_cache_hit_executor=True,
        has_raw_select_executor=True,
        has_execute_many_hit_executor=True,
    ),
    AdapterSpec(
        name="oracledb",
        variants=(
            AdapterVariantSpec(
                adapter="oracledb",
                mode="sync",
                config_class="OracleSyncConfig",
                driver_class="OracleSyncDriver",
                litestar_store_class="OracleSyncStore",
                events_store_class="OracleSyncEventQueueStore",
                data_dictionary_class="OracledbSyncDataDictionary",
                dialect="oracle",
                data_dictionary_dialect="oracle",
                litestar_renewal_mode="sync_tuple_cursor",
                tenant_strategy_classes=(
                    "OracleSyncClientContextStrategy",
                    "OracleSyncEndUserSecurityStrategy",
                    "OracleSyncIdentifierStrategy",
                    "OracleSyncVPDStrategy",
                ),
                tenant_lease_class="OracleSyncTenantLease",
                migration_tracker_class="OracleSyncMigrationTracker",
                cache_hit_executor="execute_cache_hit",
                raw_select_executor="execute_raw_select_hit",
                execute_many_hit_executor="execute_many_cache_hit",
            ),
            AdapterVariantSpec(
                adapter="oracledb",
                mode="async",
                config_class="OracleAsyncConfig",
                driver_class="OracleAsyncDriver",
                litestar_store_class="OracleAsyncStore",
                events_store_class="OracleAsyncEventQueueStore",
                data_dictionary_class="OracledbAsyncDataDictionary",
                dialect="oracle",
                data_dictionary_dialect="oracle",
                litestar_renewal_mode="async_tuple_cursor",
                tenant_strategy_classes=(
                    "OracleAsyncClientContextStrategy",
                    "OracleAsyncEndUserSecurityStrategy",
                    "OracleAsyncIdentifierStrategy",
                    "OracleAsyncVPDStrategy",
                ),
                tenant_lease_class="OracleAsyncTenantLease",
                migration_tracker_class="OracleAsyncMigrationTracker",
                cache_hit_executor="execute_cache_hit_async",
                raw_select_executor="execute_raw_select_hit_async",
                execute_many_hit_executor="execute_many_cache_hit_async",
            ),
        ),
        optional_dependencies=("oracledb",),
        has_cache_hit_executor=True,
        has_raw_select_executor=True,
        has_execute_many_hit_executor=True,
        has_tenant=True,
        has_migrations=True,
        has_type_converter=True,
        strict_driver_features=True,
        tenant_validator="validate_oracle_tenant_hook",
    ),
    AdapterSpec(
        name="pg8000",
        variants=(
            AdapterVariantSpec(
                adapter="pg8000",
                mode="sync",
                config_class="Pg8000Config",
                driver_class="Pg8000Driver",
                litestar_store_class="Pg8000Store",
                events_store_class="Pg8000EventQueueStore",
                data_dictionary_class="Pg8000DataDictionary",
                dialect="postgres",
                data_dictionary_dialect="postgres",
                litestar_renewal_mode="sync_tuple_cursor",
                pool_class="Pg8000ConnectionPool",
                tenant_strategy_classes=("Pg8000RLSStrategy",),
                tenant_lease_class="Pg8000TenantLease",
                cache_hit_executor="execute_cache_hit",
            ),
        ),
        optional_dependencies=("pg8000",),
        has_pool=True,
        has_cache_hit_executor=True,
        has_tenant=True,
        has_type_converter=True,
        pool_adapter_name="pg8000",
        tenant_validator="validate_pg8000_tenant_config",
    ),
    AdapterSpec(
        name="psqlpy",
        variants=(
            AdapterVariantSpec(
                adapter="psqlpy",
                mode="async",
                config_class="PsqlpyConfig",
                driver_class="PsqlpyDriver",
                litestar_store_class="PsqlpyStore",
                events_store_class="PsqlpyEventQueueStore",
                data_dictionary_class="PsqlpyDataDictionary",
                dialect="postgres",
                data_dictionary_dialect="postgres",
                litestar_renewal_mode="async_fetch",
                tenant_strategy_classes=("PsqlpyRLSStrategy",),
                tenant_lease_class="PsqlpyTenantLease",
                cache_hit_executor="execute_cache_hit",
                raw_select_executor="execute_raw_select_hit",
                execute_many_hit_executor="execute_many_cache_hit",
            ),
        ),
        optional_dependencies=("psqlpy",),
        has_cache_hit_executor=True,
        has_raw_select_executor=True,
        has_execute_many_hit_executor=True,
        has_tenant=True,
        has_type_converter=True,
    ),
    AdapterSpec(
        name="psycopg",
        variants=(
            AdapterVariantSpec(
                adapter="psycopg",
                mode="sync",
                config_class="PsycopgSyncConfig",
                driver_class="PsycopgSyncDriver",
                litestar_store_class="PsycopgSyncStore",
                events_store_class="PsycopgSyncEventQueueStore",
                data_dictionary_class="PsycopgSyncDataDictionary",
                dialect="postgres",
                data_dictionary_dialect="postgres",
                litestar_renewal_mode="sync_dict_cursor",
                tenant_strategy_classes=("PsycopgSyncRLSStrategy",),
                tenant_lease_class="PsycopgSyncTenantLease",
                cache_hit_executor="execute_cache_hit",
                raw_select_executor="execute_raw_select_hit",
                execute_many_hit_executor="execute_many_cache_hit",
            ),
            AdapterVariantSpec(
                adapter="psycopg",
                mode="async",
                config_class="PsycopgAsyncConfig",
                driver_class="PsycopgAsyncDriver",
                litestar_store_class="PsycopgAsyncStore",
                events_store_class="PsycopgAsyncEventQueueStore",
                data_dictionary_class="PsycopgAsyncDataDictionary",
                dialect="postgres",
                data_dictionary_dialect="postgres",
                litestar_renewal_mode="async_dict_cursor",
                tenant_strategy_classes=("PsycopgAsyncRLSStrategy",),
                tenant_lease_class="PsycopgAsyncTenantLease",
                cache_hit_executor="execute_cache_hit_async",
                raw_select_executor="execute_raw_select_hit_async",
                execute_many_hit_executor="execute_many_cache_hit_async",
            ),
        ),
        optional_dependencies=("psycopg",),
        has_cache_hit_executor=True,
        has_raw_select_executor=True,
        has_execute_many_hit_executor=True,
        has_tenant=True,
        has_type_converter=True,
        tenant_validator="validate_psycopg_tenant_config",
    ),
    AdapterSpec(
        name="pydrda",
        variants=(
            AdapterVariantSpec(
                adapter="pydrda",
                mode="sync",
                config_class="PydrdaSyncConfig",
                driver_class="PydrdaSyncDriver",
                litestar_store_class="PydrdaSyncStore",
                events_store_class="PydrdaSyncEventQueueStore",
                data_dictionary_class="PydrdaSyncDataDictionary",
                dialect="db2",
                data_dictionary_dialect="db2",
                litestar_renewal_mode="sync_session",
                pool_class="PydrdaSyncConnectionPool",
                tenant_strategy_classes=("PydrdaSyncGlobalVariableStrategy",),
                tenant_lease_class="PydrdaSyncTenantLease",
                migration_tracker_class="PydrdaSyncMigrationTracker",
                cache_hit_executor="execute_cache_hit",
            ),
            AdapterVariantSpec(
                adapter="pydrda",
                mode="async",
                config_class="PydrdaAsyncConfig",
                driver_class="PydrdaAsyncDriver",
                litestar_store_class="PydrdaAsyncStore",
                events_store_class="PydrdaAsyncEventQueueStore",
                data_dictionary_class="PydrdaAsyncDataDictionary",
                dialect="db2",
                data_dictionary_dialect="db2",
                litestar_renewal_mode="async_session",
                pool_class="PydrdaAsyncConnectionPool",
                tenant_strategy_classes=("PydrdaAsyncGlobalVariableStrategy",),
                tenant_lease_class="PydrdaAsyncTenantLease",
                migration_tracker_class="PydrdaAsyncMigrationTracker",
                cache_hit_executor="execute_cache_hit_async",
            ),
        ),
        optional_dependencies=("drda",),
        has_pool=True,
        has_cache_hit_executor=True,
        has_tenant=True,
        has_migrations=True,
        has_type_converter=True,
        pool_adapter_name="pydrda",
        tenant_validator="validate_global_variable",
    ),
    AdapterSpec(
        name="pymssql",
        variants=(
            AdapterVariantSpec(
                adapter="pymssql",
                mode="sync",
                config_class="PymssqlConfig",
                driver_class="PymssqlDriver",
                litestar_store_class="PymssqlStore",
                events_store_class="PymssqlEventQueueStore",
                data_dictionary_class="PymssqlSyncDataDictionary",
                dialect="tsql",
                data_dictionary_dialect="mssql",
                litestar_renewal_mode="sync_tuple_cursor",
                pool_class="PymssqlConnectionPool",
                tenant_strategy_classes=("PymssqlSessionContextStrategy",),
                tenant_lease_class="PymssqlTenantLease",
                migration_tracker_class="PymssqlSyncMigrationTracker",
                cache_hit_executor="execute_cache_hit",
            ),
        ),
        optional_dependencies=("pymssql",),
        has_pool=True,
        has_cache_hit_executor=True,
        has_tenant=True,
        has_migrations=True,
        pool_adapter_name="pymssql",
    ),
    AdapterSpec(
        name="pymysql",
        variants=(
            AdapterVariantSpec(
                adapter="pymysql",
                mode="sync",
                config_class="PyMysqlConfig",
                driver_class="PyMysqlDriver",
                litestar_store_class="PyMysqlStore",
                events_store_class="PyMysqlEventQueueStore",
                data_dictionary_class="PyMysqlDataDictionary",
                dialect="mysql",
                data_dictionary_dialect="mysql",
                litestar_renewal_mode="sync_dict_cursor",
                pool_class="PyMysqlConnectionPool",
                cache_hit_executor="execute_cache_hit",
                raw_select_executor="execute_raw_select_hit",
                execute_many_hit_executor="execute_many_cache_hit",
            ),
        ),
        optional_dependencies=("pymysql",),
        has_pool=True,
        has_cache_hit_executor=True,
        has_raw_select_executor=True,
        has_execute_many_hit_executor=True,
        pool_adapter_name="pymysql",
    ),
    AdapterSpec(
        name="snowflake",
        variants=(
            AdapterVariantSpec(
                adapter="snowflake",
                mode="sync",
                config_class="SnowflakeConfig",
                driver_class="SnowflakeDriver",
                litestar_store_class="SnowflakeStore",
                events_store_class="SnowflakeEventQueueStore",
                data_dictionary_class="SnowflakeSyncDataDictionary",
                dialect="snowflake",
                data_dictionary_dialect="snowflake",
                litestar_renewal_mode="sync_session",
                pool_class="SnowflakeConnectionPool",
                tenant_strategy_classes=("SnowflakeSessionAttributeStrategy",),
                tenant_lease_class="SnowflakeTenantLease",
                migration_tracker_class="SnowflakeSyncMigrationTracker",
            ),
        ),
        optional_dependencies=("snowflake.connector",),
        has_pool=True,
        has_tenant=True,
        has_migrations=True,
        has_type_converter=True,
        create_mapped_exception_accepts_logger=False,
        apply_driver_features_extra_params=("paramstyle",),
        tenant_validator="validate_session_attribute",
    ),
    AdapterSpec(
        name="spanner",
        variants=(
            AdapterVariantSpec(
                adapter="spanner",
                mode="sync",
                config_class="SpannerSyncConfig",
                driver_class="SpannerSyncDriver",
                litestar_store_class="SpannerSyncStore",
                events_store_class="SpannerSyncEventQueueStore",
                data_dictionary_class="SpannerSyncDataDictionary",
                dialect="spanner",
                data_dictionary_dialect="spanner",
                litestar_renewal_mode="spanner_sync",
            ),
            AdapterVariantSpec(
                adapter="spanner",
                mode="async",
                config_class="SpannerAsyncConfig",
                driver_class="SpannerAsyncDriver",
                litestar_store_class="SpannerAsyncStore",
                events_store_class="SpannerAsyncEventQueueStore",
                data_dictionary_class="SpannerAsyncDataDictionary",
                dialect="spanner",
                data_dictionary_dialect="spanner",
                litestar_renewal_mode="spanner_async",
            ),
        ),
        optional_dependencies=("google.cloud.spanner",),
        has_type_converter=True,
    ),
    AdapterSpec(
        name="sqlanywhere",
        variants=(
            AdapterVariantSpec(
                adapter="sqlanywhere",
                mode="sync",
                config_class="SqlanywhereConfig",
                driver_class="SqlanywhereDriver",
                litestar_store_class="SqlanywhereStore",
                events_store_class="SqlanywhereEventQueueStore",
                data_dictionary_class="SqlanywhereSyncDataDictionary",
                dialect="sqlanywhere",
                data_dictionary_dialect="sqlanywhere",
                litestar_renewal_mode="sync_tuple_cursor",
                pool_class="SqlanywhereConnectionPool",
                migration_tracker_class="SqlanywhereSyncMigrationTracker",
                cache_hit_executor="execute_cache_hit",
            ),
        ),
        optional_dependencies=("sqlanydb",),
        has_pool=True,
        has_cache_hit_executor=True,
        has_migrations=True,
        maps_generic_exceptions=True,
        pool_adapter_name="sqlanywhere",
    ),
    AdapterSpec(
        name="sqlite",
        variants=(
            AdapterVariantSpec(
                adapter="sqlite",
                mode="sync",
                config_class="SqliteConfig",
                driver_class="SqliteDriver",
                litestar_store_class="SqliteStore",
                events_store_class="SqliteEventQueueStore",
                data_dictionary_class="SqliteDataDictionary",
                dialect="sqlite",
                data_dictionary_dialect="sqlite",
                litestar_renewal_mode="sqlite_conn",
                pool_class="SqliteConnectionPool",
                cache_hit_executor="execute_cache_hit",
                raw_select_executor="execute_raw_select_hit",
                execute_many_hit_executor="execute_many_cache_hit",
            ),
        ),
        optional_dependencies=(),
        has_pool=True,
        has_cache_hit_executor=True,
        has_raw_select_executor=True,
        has_execute_many_hit_executor=True,
        has_type_converter=True,
        pool_adapter_name="sqlite",
    ),
    AdapterSpec(
        name="sybase",
        variants=(
            AdapterVariantSpec(
                adapter="sybase",
                mode="sync",
                config_class="SybaseConfig",
                driver_class="SybaseDriver",
                litestar_store_class="SybaseStore",
                events_store_class="SybaseEventQueueStore",
                data_dictionary_class="SybaseSyncDataDictionary",
                dialect="sybase",
                data_dictionary_dialect="sybase",
                litestar_renewal_mode="sync_tuple_cursor",
                pool_class="SybaseConnectionPool",
                migration_tracker_class="SybaseSyncMigrationTracker",
                cache_hit_executor="execute_cache_hit",
            ),
        ),
        optional_dependencies=("pymssql",),
        has_pool=True,
        has_cache_hit_executor=True,
        has_migrations=True,
        maps_generic_exceptions=True,
        pool_adapter_name="sybase",
    ),
    AdapterSpec(
        name="teradata",
        variants=(
            AdapterVariantSpec(
                adapter="teradata",
                mode="sync",
                config_class="TeradataConfig",
                driver_class="TeradataDriver",
                litestar_store_class="TeradataStore",
                events_store_class="TeradataEventQueueStore",
                data_dictionary_class="TeradataSyncDataDictionary",
                dialect="vantage",
                data_dictionary_dialect="teradata",
                litestar_renewal_mode="sync_tuple_cursor",
                pool_class="TeradataConnectionPool",
                migration_tracker_class="TeradataSyncMigrationTracker",
            ),
        ),
        optional_dependencies=("teradatasql",),
        has_pool=True,
        has_migrations=True,
        has_type_converter=True,
        maps_generic_exceptions=True,
    ),
)

ADAPTER_SPEC_BY_NAME: dict[str, AdapterSpec] = {spec.name: spec for spec in ADAPTER_SPECS}


def load_adapter_module(adapter: str, submodule: str | None = None) -> Any:
    """Import a SQLSpec adapter module, skipping cleanly when an optional native SDK fails to load."""
    module_path = f"sqlspec.adapters.{adapter}" if submodule is None else f"sqlspec.adapters.{adapter}.{submodule}"
    try:
        return importlib.import_module(module_path)
    except (ImportError, OSError) as exc:
        pytest.skip(f"Adapter module {module_path} unavailable on this host: {exc}")


def load_adapter_attr(adapter: str, submodule: str | None, attr_name: str) -> Any:
    """Import an attribute from a SQLSpec adapter module, skipping cleanly when native libs are unavailable."""
    module = load_adapter_module(adapter, submodule)
    return getattr(module, attr_name)


def require_optional_dependencies(spec: AdapterSpec) -> None:
    """Skip the current test when any optional native dependency for the adapter cannot be imported."""
    for dep in spec.optional_dependencies:
        if import_optional(dep) is None:
            pytest.skip(f"Optional dependency {dep!r} unavailable for adapter {spec.name!r}")


def all_config_variants() -> tuple[AdapterVariantSpec, ...]:
    """Return every concrete sync and async variant across all registered adapters."""
    return tuple(variant for spec in ADAPTER_SPECS for variant in spec.variants)


def cache_hit_variants() -> tuple[AdapterVariantSpec, ...]:
    """Return every adapter variant that exposes a compiled cache-hit executor."""
    return tuple(
        variant for spec in ADAPTER_SPECS for variant in spec.variants if variant.cache_hit_executor is not None
    )


def raw_select_hit_variants() -> tuple[AdapterVariantSpec, ...]:
    """Return every adapter variant that exposes a raw-select cache-hit executor."""
    return tuple(
        variant for spec in ADAPTER_SPECS for variant in spec.variants if variant.raw_select_executor is not None
    )


def execute_many_hit_variants() -> tuple[AdapterVariantSpec, ...]:
    """Return every adapter variant that exposes an execute_many cache-hit executor."""
    return tuple(
        variant for spec in ADAPTER_SPECS for variant in spec.variants if variant.execute_many_hit_executor is not None
    )


def pool_specs() -> tuple[AdapterVariantSpec, ...]:
    """Return every adapter variant that defines an adapter-local pool class."""
    return tuple(variant for spec in ADAPTER_SPECS for variant in spec.variants if variant.pool_class is not None)


def tenant_variants() -> tuple[AdapterVariantSpec, ...]:
    """Return every adapter variant that defines tenant strategies and leases."""
    return tuple(variant for spec in ADAPTER_SPECS for variant in spec.variants if variant.tenant_strategy_classes)


def migration_variants() -> tuple[AdapterVariantSpec, ...]:
    """Return every adapter variant that ships a custom migration tracker."""
    return tuple(
        variant for spec in ADAPTER_SPECS for variant in spec.variants if variant.migration_tracker_class is not None
    )


def type_converter_specs() -> tuple[AdapterSpec, ...]:
    """Return every adapter spec that ships a type_converter module."""
    return tuple(spec for spec in ADAPTER_SPECS if spec.has_type_converter)
