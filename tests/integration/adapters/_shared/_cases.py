"""Case records for shared adapter contract tests."""

from collections.abc import Callable
from dataclasses import dataclass
from importlib.util import find_spec
from typing import Any, Literal

import pytest
from _pytest.mark.structures import Mark, MarkDecorator, ParameterSet

from sqlspec.config import DatabaseConfigProtocol
from tests.integration.adapters._shared._schema import (
    DATABRICKS_CONTRACT_TABLE,
    DB2_CONTRACT_TABLE,
    DEFAULT_CONTRACT_TABLE,
    DUCKDB_CONTRACT_TABLE,
    MSSQL_CONTRACT_TABLE,
    MYSQL_CONTRACT_TABLE,
    ORACLE_CONTRACT_TABLE,
    POSTGRES_CONTRACT_TABLE,
    SQLANYWHERE_CONTRACT_TABLE,
    SYBASE_CONTRACT_TABLE,
    TERADATA_CONTRACT_TABLE,
    ContractTable,
)

RowCountPolicy = Literal["exact", "unavailable", "non_negative"]
StreamChunkPolicy = Literal["bounded", "advisory"]
InvalidSqlErrorPolicy = Literal["parser", "database", "emulator_retries"]
NativeStackParityMode = Literal["none", "standard", "psycopg", "oracle"]
RowFormatConfig = Literal["none", "sqlite", "aiosqlite", "psycopg"]


@dataclass(frozen=True)
class DriverCase:
    """Driver fixture and capability metadata for contract tests."""

    id: str
    fixture_name: str
    adapter: str
    dialect: str
    mode: Literal["sync", "async"]
    marks: tuple[Mark | MarkDecorator, ...] = ()
    integration_status: Literal["active", "local-only", "unit-only", "deferred"] = "active"
    reason: str | None = None
    table: ContractTable = DEFAULT_CONTRACT_TABLE
    table_fixture: str | None = None
    supports_arrow: bool = False
    supports_arrow_streaming: bool = False
    supports_native_row_streaming: bool = False
    streaming_row_count: int = 10_000
    supports_native_arrow: bool = False
    arrow_reader_honors_batch_size: bool = False
    arrow_reader_reports_rows_affected: bool = False
    supports_explain: bool = False
    supports_execute_many: bool = True
    execute_rowcount_policy: RowCountPolicy = "exact"
    execute_many_rowcount_policy: RowCountPolicy = "exact"
    supports_execute_script: bool = True
    supports_filtered_statement: bool = True
    supports_loader_input: bool = True
    supports_migrations: bool = False
    supports_schema_qualified_ddl: bool = False
    supports_storage_bridge: bool = False
    supports_native_bulk_ingest: bool = False
    supports_load_from_records: bool = False
    supports_transactions: bool = True
    supports_savepoints: bool = False
    supports_for_update: bool = False
    supports_for_share: bool = False
    supports_returning: bool = False
    supports_json: bool = False
    supports_arrays: bool = False
    supports_vector: bool = False
    supports_exception_translation: bool = True
    supports_lob: bool = False
    supports_native_array_codec: bool = False
    supports_json_native: bool = False
    supports_merge: bool = False
    supports_merge_bulk: bool = False
    supports_table_fixtures_merge: bool = False
    supports_copy: bool = False
    supports_pooling: bool = False
    supports_connection_hook: bool = False
    supports_connection_instance: bool = False
    supports_lowercase_columns: bool = False
    supports_uuid_feature: bool = False
    supports_custom_json_serializer: bool = False
    supports_custom_type_adapters: bool = False
    supports_multi_schema_migrations: bool = False
    supports_data_dictionary: bool = False
    supports_data_dictionary_core: bool = False
    supports_data_dictionary_constraints: bool = False
    supports_data_dictionary_ddl: bool = False
    supports_data_dictionary_dependencies: bool = False
    supports_data_dictionary_system: bool = False
    supports_data_dictionary_transport_metadata: bool = False
    data_dictionary_schema_query_limit: int = 10
    data_dictionary_index_query_limit: int = 10
    supports_data_dictionary_topology: bool = False
    supports_schema_qualified_data_dictionary: bool = False
    supports_native_metadata: bool = False
    supports_native_statistics: bool = False
    supports_search_filter: bool = True
    supports_grouped_subquery: bool = True
    supports_stream_reopen_after_partial_iteration: bool = True
    stream_chunk_policy: StreamChunkPolicy = "bounded"
    invalid_sql_error_policy: InvalidSqlErrorPolicy = "parser"
    unsupported_explain_reason: str | None = None
    native_stack_parity_mode: NativeStackParityMode = "none"
    native_stack_continue_on_error: bool = True
    row_format_config: RowFormatConfig = "none"
    config_factory_fixture: str | None = None
    deviations: tuple[str, ...] = ()
    extra_assertions: tuple[str, ...] = ()


@dataclass(frozen=True)
class DriverCaseContext:
    """Resolved driver instance paired with its case metadata."""

    case: DriverCase
    driver: object
    make_config: "Callable[..., DatabaseConfigProtocol[Any, Any, Any]] | None" = None


SQLITE_XDIST_MARK = pytest.mark.xdist_group("sqlite")
DUCKDB_XDIST_MARK = pytest.mark.xdist_group("duckdb")
MYSQL_XDIST_MARK = pytest.mark.xdist_group("mysql")
MSSQL_XDIST_MARK = pytest.mark.xdist_group("mssql")
POSTGRES_XDIST_MARK = pytest.mark.xdist_group("postgres")
COCKROACH_XDIST_MARK = pytest.mark.xdist_group("cockroachdb")
ADBC_MARK = pytest.mark.adbc
ARROW_ODBC_MARK = pytest.mark.arrow_odbc
MSSQL_MARK = pytest.mark.mssql
ORACLE_XDIST_MARK = pytest.mark.xdist_group("oracle")
BIGQUERY_MARK = pytest.mark.bigquery
BIGQUERY_XDIST_MARK = pytest.mark.xdist_group("bigquery")
DB2_MARK = pytest.mark.db2
DB2_XDIST_MARK = pytest.mark.xdist_group("db2")
PYDRDA_MARK = pytest.mark.pydrda
PYDRDA_XDIST_MARK = pytest.mark.xdist_group("db2")
GIZMOSQL_XDIST_MARK = pytest.mark.xdist_group("gizmosql")
DATABRICKS_MARK = pytest.mark.databricks
DATABRICKS_XDIST_MARK = pytest.mark.xdist_group("databricks")
TERADATA_MARK = pytest.mark.teradata
TERADATA_XDIST_MARK = pytest.mark.xdist_group("teradata")
SQLANYWHERE_MARK = pytest.mark.sqlanywhere
SQLANYWHERE_XDIST_MARK = pytest.mark.xdist_group("sqlanywhere")
SYBASE_MARK = pytest.mark.sybase
SYBASE_XDIST_MARK = pytest.mark.xdist_group("sybase")
SPANNER_MARK = pytest.mark.spanner
SPANNER_XDIST_MARK = pytest.mark.xdist_group("spanner")


def _db2_case(mode: Literal["sync", "async"], marks: tuple[Mark | MarkDecorator, ...]) -> DriverCase:
    return DriverCase(
        id=f"db2-{mode}",
        fixture_name=f"contract_db2_{mode}_driver",
        adapter="db2",
        dialect="db2",
        mode=mode,
        marks=marks,
        table=DB2_CONTRACT_TABLE,
        supports_execute_many=True,
        supports_savepoints=True,
        supports_migrations=True,
        supports_data_dictionary=True,
        supports_data_dictionary_core=True,
        supports_data_dictionary_constraints=True,
        supports_schema_qualified_data_dictionary=True,
        supports_for_update=True,
        supports_merge=True,
        supports_table_fixtures_merge=mode == "sync",
        supports_native_row_streaming=True,
        supports_pooling=True,
        supports_connection_instance=True,
        supports_connection_hook=True,
        supports_lowercase_columns=True,
        config_factory_fixture=f"lifecycle_config_db2_{mode}",
        invalid_sql_error_policy="database",
    )


def _pydrda_case(mode: Literal["sync", "async"], marks: tuple[Mark | MarkDecorator, ...]) -> DriverCase:
    return DriverCase(
        id=f"pydrda-{mode}",
        fixture_name=f"contract_pydrda_{mode}_driver",
        adapter="pydrda",
        dialect="db2",
        mode=mode,
        marks=marks,
        table=DB2_CONTRACT_TABLE,
        supports_arrow=True,
        supports_execute_many=True,
        supports_savepoints=True,
        supports_migrations=True,
        supports_data_dictionary=True,
        supports_data_dictionary_core=True,
        supports_data_dictionary_constraints=True,
        supports_schema_qualified_data_dictionary=True,
        supports_for_update=True,
        supports_native_row_streaming=True,
        supports_pooling=True,
        supports_connection_instance=True,
        supports_connection_hook=True,
        supports_lowercase_columns=True,
        config_factory_fixture=f"lifecycle_config_pydrda_{mode}",
        invalid_sql_error_policy="database",
    )


SYNC_DRIVER_CASES = (
    DriverCase(
        id="sqlite-sync",
        fixture_name="contract_sqlite_driver",
        adapter="sqlite",
        dialect="sqlite",
        mode="sync",
        marks=(SQLITE_XDIST_MARK,),
        supports_arrow=True,
        supports_native_row_streaming=True,
        supports_explain=True,
        supports_execute_many=True,
        supports_savepoints=True,
        supports_migrations=True,
        supports_data_dictionary=True,
        supports_data_dictionary_topology=True,
        supports_storage_bridge=True,
        supports_load_from_records=True,
        supports_pooling=True,
        supports_connection_hook=True,
        config_factory_fixture="lifecycle_config_sqlite",
        supports_connection_instance=True,
        supports_custom_json_serializer=True,
        supports_custom_type_adapters=True,
        row_format_config="sqlite",
        extra_assertions=("driver_basics:noop", "streaming_native:sqlite", "stream_cursor_cleanup:start_failure"),
    ),
    DriverCase(
        id="duckdb-sync",
        supports_arrow_streaming=True,
        supports_native_arrow=True,
        supports_native_row_streaming=True,
        arrow_reader_honors_batch_size=True,
        fixture_name="contract_duckdb_driver",
        adapter="duckdb",
        dialect="duckdb",
        mode="sync",
        marks=(DUCKDB_XDIST_MARK,),
        table=DUCKDB_CONTRACT_TABLE,
        supports_arrow=True,
        supports_explain=True,
        supports_execute_many=True,
        supports_migrations=True,
        supports_data_dictionary=True,
        supports_storage_bridge=True,
        supports_native_bulk_ingest=True,
        supports_load_from_records=True,
        supports_vector=True,
        supports_pooling=True,
        supports_connection_hook=True,
        config_factory_fixture="lifecycle_config_duckdb",
        supports_connection_instance=True,
        supports_uuid_feature=True,
        supports_custom_json_serializer=True,
        extra_assertions=(
            "explain_modifiers:duckdb",
            "arrow_specifics:duckdb",
            "execute_many_specifics:duckdb",
            "param_codecs:duckdb",
            "driver_features:duckdb_set_variable",
        ),
    ),
    DriverCase(
        id="mysqlconnector-sync",
        fixture_name="contract_mysqlconnector_sync_driver",
        adapter="mysqlconnector",
        dialect="mysql",
        mode="sync",
        marks=(MYSQL_XDIST_MARK,),
        table=MYSQL_CONTRACT_TABLE,
        supports_arrow=True,
        supports_explain=True,
        supports_execute_many=True,
        supports_savepoints=True,
        supports_migrations=True,
        supports_data_dictionary=True,
        supports_data_dictionary_core=True,
        supports_data_dictionary_constraints=True,
        supports_data_dictionary_ddl=True,
        supports_data_dictionary_system=True,
        supports_data_dictionary_topology=True,
        supports_schema_qualified_data_dictionary=True,
        supports_storage_bridge=True,
        supports_for_update=True,
        supports_for_share=True,
        supports_pooling=True,
        supports_connection_hook=True,
        config_factory_fixture="lifecycle_config_mysqlconnector_sync",
        supports_connection_instance=True,
        supports_custom_json_serializer=True,
        supports_native_row_streaming=True,
        extra_assertions=(
            "param_codecs:mysql",
            "streaming_native:mysqlconnector",
            "stream_cursor_cleanup:start_failure",
        ),
    ),
    DriverCase(
        id="pymysql-sync",
        fixture_name="contract_pymysql_driver",
        adapter="pymysql",
        dialect="mysql",
        mode="sync",
        marks=(MYSQL_XDIST_MARK,),
        table=MYSQL_CONTRACT_TABLE,
        supports_arrow=True,
        supports_explain=True,
        supports_execute_many=True,
        supports_savepoints=True,
        supports_migrations=True,
        supports_data_dictionary=True,
        supports_data_dictionary_core=True,
        supports_data_dictionary_constraints=True,
        supports_data_dictionary_ddl=True,
        supports_data_dictionary_system=True,
        supports_data_dictionary_topology=True,
        supports_schema_qualified_data_dictionary=True,
        supports_storage_bridge=True,
        supports_for_update=True,
        supports_for_share=True,
        supports_pooling=True,
        supports_connection_hook=True,
        config_factory_fixture="lifecycle_config_pymysql",
        supports_connection_instance=True,
        supports_native_row_streaming=True,
        extra_assertions=("param_codecs:mysql", "streaming_native:pymysql", "stream_cursor_cleanup:start_failure"),
    ),
    DriverCase(
        id="psycopg-sync",
        fixture_name="contract_psycopg_sync_driver",
        adapter="psycopg",
        dialect="postgres",
        mode="sync",
        marks=(POSTGRES_XDIST_MARK,),
        table=POSTGRES_CONTRACT_TABLE,
        supports_arrow=True,
        supports_explain=True,
        supports_execute_many=True,
        supports_savepoints=True,
        supports_migrations=True,
        supports_schema_qualified_ddl=True,
        supports_data_dictionary=True,
        supports_data_dictionary_topology=True,
        supports_schema_qualified_data_dictionary=True,
        supports_storage_bridge=True,
        supports_native_bulk_ingest=True,
        supports_load_from_records=True,
        supports_for_update=True,
        supports_for_share=True,
        supports_returning=True,
        supports_json=True,
        supports_arrays=True,
        supports_merge=True,
        supports_merge_bulk=True,
        supports_pooling=True,
        supports_connection_hook=True,
        config_factory_fixture="lifecycle_config_psycopg_sync",
        supports_connection_instance=True,
        supports_native_row_streaming=True,
        native_stack_parity_mode="psycopg",
        native_stack_continue_on_error=False,
        row_format_config="psycopg",
        extra_assertions=(
            "explain_modifiers:postgres",
            "arrow_specifics:postgres",
            "execute_many_specifics:postgres",
            "param_codecs:psycopg",
            "driver_features:psycopg_copy",
            "statement_stack:native_fallback_parity",
            "streaming_native:psycopg",
            "stream_error_close:pg",
        ),
    ),
    DriverCase(
        id="cockroach-psycopg-sync",
        fixture_name="contract_cockroach_psycopg_sync_driver",
        adapter="cockroach_psycopg",
        dialect="postgres",
        mode="sync",
        marks=(COCKROACH_XDIST_MARK,),
        table=POSTGRES_CONTRACT_TABLE,
        supports_arrow=True,
        supports_savepoints=True,
        supports_explain=True,
        supports_execute_many=True,
        supports_migrations=True,
        supports_schema_qualified_ddl=True,
        supports_storage_bridge=True,
        supports_for_update=True,
        supports_returning=True,
        supports_json=True,
        supports_arrays=True,
        supports_pooling=True,
        supports_connection_hook=True,
        config_factory_fixture="lifecycle_config_cockroach_psycopg_sync",
        supports_connection_instance=True,
        supports_native_row_streaming=True,
        extra_assertions=("param_codecs:cockroach_psycopg", "streaming_native:psycopg", "stream_error_close:pg"),
    ),
    DriverCase(
        id="adbc-sqlite-sync",
        supports_arrow_streaming=True,
        supports_native_arrow=True,
        supports_native_metadata=True,
        supports_data_dictionary=True,
        fixture_name="contract_adbc_sqlite_driver",
        adapter="adbc",
        dialect="sqlite",
        mode="sync",
        marks=(ADBC_MARK,),
        supports_arrow=True,
        supports_savepoints=True,
        supports_explain=True,
        supports_storage_bridge=True,
        supports_native_bulk_ingest=True,
        supports_load_from_records=True,
        supports_native_row_streaming=True,
        supports_exception_translation=False,
        execute_rowcount_policy="unavailable",
        stream_chunk_policy="advisory",
        extra_assertions=("param_codecs:adbc_sqlite", "driver_features:adbc_sqlite_begin"),
    ),
    DriverCase(
        id="adbc-duckdb-sync",
        supports_arrow_streaming=True,
        supports_native_arrow=True,
        supports_native_metadata=True,
        supports_data_dictionary=True,
        fixture_name="contract_adbc_duckdb_driver",
        adapter="adbc",
        dialect="duckdb",
        mode="sync",
        marks=(ADBC_MARK,),
        table=DUCKDB_CONTRACT_TABLE,
        supports_arrow=True,
        supports_explain=True,
        supports_storage_bridge=True,
        supports_native_bulk_ingest=True,
        supports_load_from_records=True,
        supports_vector=True,
        supports_native_row_streaming=True,
        execute_rowcount_policy="unavailable",
        stream_chunk_policy="advisory",
        extra_assertions=("param_codecs:adbc_duckdb",),
    ),
    DriverCase(
        id="adbc-postgres-sync",
        supports_arrow_streaming=True,
        supports_native_arrow=True,
        supports_native_metadata=True,
        supports_native_statistics=True,
        supports_data_dictionary=True,
        fixture_name="contract_adbc_postgres_driver",
        adapter="adbc",
        dialect="postgres",
        mode="sync",
        marks=(ADBC_MARK, POSTGRES_XDIST_MARK),
        table=POSTGRES_CONTRACT_TABLE,
        supports_arrow=True,
        supports_savepoints=True,
        supports_table_fixtures_merge=True,
        supports_storage_bridge=True,
        supports_native_bulk_ingest=True,
        supports_load_from_records=True,
        supports_for_update=True,
        supports_for_share=True,
        supports_native_row_streaming=True,
        execute_rowcount_policy="unavailable",
        stream_chunk_policy="advisory",
        unsupported_explain_reason="ADBC PostgreSQL EXPLAIN is incompatible with the driver's COPY result transfer",
        extra_assertions=("arrow_specifics:adbc_select_to_arrow_error", "param_codecs:adbc_postgres"),
    ),
    DriverCase(
        id="oracledb-sync",
        supports_arrow_streaming=True,
        supports_native_arrow=True,
        arrow_reader_honors_batch_size=True,
        arrow_reader_reports_rows_affected=False,
        fixture_name="contract_oracle_sync_driver",
        adapter="oracledb",
        dialect="oracle",
        mode="sync",
        marks=(ORACLE_XDIST_MARK,),
        table=ORACLE_CONTRACT_TABLE,
        supports_arrow=True,
        supports_execute_many=True,
        supports_explain=True,
        supports_for_update=True,
        supports_returning=True,
        supports_pooling=True,
        supports_connection_hook=True,
        config_factory_fixture="lifecycle_config_oracle_sync",
        supports_connection_instance=True,
        supports_savepoints=True,
        supports_merge=True,
        supports_table_fixtures_merge=True,
        supports_vector=True,
        supports_lob=True,
        supports_data_dictionary=True,
        supports_data_dictionary_core=True,
        supports_data_dictionary_constraints=True,
        supports_data_dictionary_ddl=True,
        supports_data_dictionary_dependencies=True,
        supports_schema_qualified_data_dictionary=True,
        supports_lowercase_columns=True,
        supports_uuid_feature=True,
        supports_native_row_streaming=True,
        extra_assertions=(
            "explain_modifiers:oracle",
            "param_codecs:oracle",
            "driver_features:oracle_sequence",
            "driver_features:oracle_json_native",
            "driver_features:oracle_batch_errors",
            "driver_features:oracle_plsql",
            "oracle_lob_fetch:matrix",
            "streaming_native:oracledb",
            "stream_cursor_cleanup:start_failure",
        ),
    ),
    DriverCase(
        id="arrow-odbc-sync",
        fixture_name="contract_arrow_odbc_mssql_driver",
        adapter="arrow_odbc",
        dialect="mssql",
        mode="sync",
        marks=(MSSQL_MARK, MSSQL_XDIST_MARK, ARROW_ODBC_MARK),
        table=MSSQL_CONTRACT_TABLE,
        supports_arrow=True,
        supports_arrow_streaming=True,
        supports_native_arrow=True,
        supports_native_bulk_ingest=True,
        supports_execute_many=False,
        supports_savepoints=True,
        supports_load_from_records=False,
        supports_native_row_streaming=True,
        supports_exception_translation=False,
        execute_rowcount_policy="unavailable",
        supports_stream_reopen_after_partial_iteration=False,
    ),
    DriverCase(
        id="mssql-python-sync",
        fixture_name="contract_mssql_python_driver",
        adapter="mssql_python",
        dialect="tsql",
        mode="sync",
        marks=(MSSQL_MARK, MSSQL_XDIST_MARK),
        table=MSSQL_CONTRACT_TABLE,
        supports_savepoints=True,
        supports_table_fixtures_merge=True,
        supports_storage_bridge=True,
        supports_data_dictionary=True,
        supports_data_dictionary_core=True,
        supports_data_dictionary_constraints=True,
        supports_data_dictionary_ddl=True,
        supports_data_dictionary_dependencies=True,
        supports_data_dictionary_system=True,
        supports_data_dictionary_topology=True,
        supports_schema_qualified_data_dictionary=True,
        data_dictionary_schema_query_limit=2,
        data_dictionary_index_query_limit=2,
        supports_native_row_streaming=True,
        invalid_sql_error_policy="database",
    ),
    DriverCase(
        id="pymssql-sync",
        fixture_name="contract_pymssql_driver",
        adapter="pymssql",
        dialect="tsql",
        mode="sync",
        marks=(MSSQL_MARK, MSSQL_XDIST_MARK),
        table=MSSQL_CONTRACT_TABLE,
        supports_execute_many=True,
        supports_savepoints=True,
        supports_migrations=True,
        supports_data_dictionary=True,
        supports_data_dictionary_core=True,
        supports_data_dictionary_constraints=True,
        supports_data_dictionary_ddl=True,
        supports_data_dictionary_dependencies=True,
        supports_data_dictionary_system=True,
        supports_data_dictionary_topology=True,
        supports_schema_qualified_data_dictionary=True,
        data_dictionary_schema_query_limit=2,
        data_dictionary_index_query_limit=2,
        supports_native_row_streaming=True,
        invalid_sql_error_policy="database",
    ),
    _db2_case("sync", (DB2_MARK, DB2_XDIST_MARK)),
    _pydrda_case("sync", (PYDRDA_MARK, PYDRDA_XDIST_MARK)),
    DriverCase(
        id="adbc-gizmosql-duckdb-sync",
        fixture_name="contract_adbc_gizmosql_duckdb_driver",
        adapter="adbc",
        dialect="duckdb",
        mode="sync",
        marks=(ADBC_MARK, GIZMOSQL_XDIST_MARK),
        integration_status="local-only",
        table=DUCKDB_CONTRACT_TABLE,
        supports_arrow=True,
        supports_arrow_streaming=True,
        supports_native_arrow=True,
        supports_native_metadata=True,
        supports_data_dictionary=True,
        supports_explain=True,
        supports_storage_bridge=True,
        supports_native_bulk_ingest=True,
        supports_load_from_records=True,
        supports_native_row_streaming=True,
        supports_exception_translation=False,
        execute_rowcount_policy="unavailable",
        stream_chunk_policy="advisory",
        deviations=("gizmosql-duckdb-duplicate-key-unreported",),
    ),
    DriverCase(
        id="bigquery-sync",
        fixture_name="contract_bigquery_driver",
        adapter="bigquery",
        dialect="bigquery",
        mode="sync",
        marks=(BIGQUERY_MARK, BIGQUERY_XDIST_MARK),
        table_fixture="bigquery_contract_table",
        supports_execute_many=True,
        supports_exception_translation=False,
        supports_connection_hook=True,
        supports_native_row_streaming=True,
        supports_transactions=False,
        streaming_row_count=600,
        config_factory_fixture="lifecycle_config_bigquery",
        execute_rowcount_policy="unavailable",
        supports_search_filter=False,
        supports_grouped_subquery=False,
        supports_stream_reopen_after_partial_iteration=False,
        stream_chunk_policy="advisory",
        invalid_sql_error_policy="emulator_retries",
        extra_assertions=(
            "param_codecs:bigquery",
            "driver_features:bigquery_sql_features",
            "driver_features:bigquery_job_controls",
            "streaming_native:bigquery",
        ),
    ),
    DriverCase(
        id="snowflake-sync",
        fixture_name="contract_snowflake_driver",
        config_factory_fixture="lifecycle_config_snowflake",
        adapter="snowflake",
        dialect="snowflake",
        mode="sync",
        marks=(
            pytest.mark.snowflake,
            pytest.mark.snowflake_connector,
            pytest.mark.xdist_group("snowflake"),
            pytest.mark.skipif(
                find_spec("snowflake") is None or find_spec("snowflake.connector") is None,
                reason="snowflake-connector-python is not installed",
            ),
        ),
        integration_status="local-only",
        table=DUCKDB_CONTRACT_TABLE,
        supports_arrow=True,
        supports_arrow_streaming=True,
        supports_native_arrow=True,
        supports_native_row_streaming=True,
        supports_json=True,
        supports_json_native=True,
        supports_merge=True,
        supports_copy=True,
        supports_pooling=True,
        supports_connection_instance=True,
        supports_connection_hook=True,
        supports_lowercase_columns=True,
        supports_multi_schema_migrations=True,
        supports_data_dictionary=True,
        supports_savepoints=False,
        supports_for_update=False,
        invalid_sql_error_policy="database",
        deviations=("snowflake-embucket-no-savepoints-or-for-update",),
    ),
    DriverCase(
        id="databricks-sync",
        fixture_name="contract_databricks_driver",
        config_factory_fixture="lifecycle_config_databricks",
        adapter="databricks",
        dialect="databricks",
        mode="sync",
        marks=(
            DATABRICKS_MARK,
            DATABRICKS_XDIST_MARK,
            pytest.mark.skipif(
                find_spec("databricks") is None or find_spec("databricks.sql") is None,
                reason="databricks-sql-connector is not installed",
            ),
        ),
        integration_status="local-only",
        table=DATABRICKS_CONTRACT_TABLE,
        supports_arrow=True,
        supports_arrow_streaming=True,
        supports_native_arrow=True,
        supports_native_row_streaming=True,
        supports_transactions=False,
        supports_savepoints=False,
        supports_exception_translation=False,
        supports_pooling=True,
        supports_connection_instance=True,
        supports_connection_hook=True,
        supports_lowercase_columns=True,
        supports_data_dictionary=True,
        execute_rowcount_policy="unavailable",
        invalid_sql_error_policy="database",
        deviations=("databricks-sql-warehouse-autocommit-only",),
    ),
    DriverCase(
        id="teradata-sync",
        fixture_name="contract_teradata_driver",
        config_factory_fixture="lifecycle_config_teradata",
        adapter="teradata",
        dialect="teradata",
        mode="sync",
        marks=(
            TERADATA_MARK,
            TERADATA_XDIST_MARK,
            pytest.mark.skipif(find_spec("teradatasql") is None, reason="teradatasql is not installed"),
        ),
        integration_status="local-only",
        table=TERADATA_CONTRACT_TABLE,
        supports_arrow=True,
        supports_native_row_streaming=True,
        supports_transactions=True,
        supports_savepoints=False,
        supports_migrations=True,
        supports_pooling=True,
        supports_connection_instance=True,
        supports_connection_hook=True,
        supports_lowercase_columns=True,
        supports_data_dictionary=True,
        invalid_sql_error_policy="database",
        deviations=("teradata-multiset-no-savepoints",),
    ),
    DriverCase(
        id="sqlanywhere-sync",
        fixture_name="contract_sqlanywhere_driver",
        config_factory_fixture="lifecycle_config_sqlanywhere",
        adapter="sqlanywhere",
        dialect="sqlanywhere",
        mode="sync",
        marks=(
            SQLANYWHERE_MARK,
            SQLANYWHERE_XDIST_MARK,
            pytest.mark.skipif(find_spec("sqlanydb") is None, reason="sqlanydb is not installed"),
        ),
        integration_status="local-only",
        table=SQLANYWHERE_CONTRACT_TABLE,
        supports_arrow=True,
        supports_native_row_streaming=True,
        supports_transactions=True,
        supports_savepoints=True,
        supports_migrations=True,
        supports_pooling=True,
        supports_connection_instance=True,
        supports_connection_hook=True,
        supports_data_dictionary=True,
        invalid_sql_error_policy="database",
        deviations=("sqlanywhere-local-container-only",),
    ),
    DriverCase(
        id="sybase-sync",
        fixture_name="contract_sybase_driver",
        config_factory_fixture="lifecycle_config_sybase",
        adapter="sybase",
        dialect="sybase",
        mode="sync",
        marks=(
            SYBASE_MARK,
            SYBASE_XDIST_MARK,
            pytest.mark.skipif(find_spec("pymssql") is None, reason="pymssql is not installed"),
        ),
        integration_status="local-only",
        table=SYBASE_CONTRACT_TABLE,
        supports_arrow=True,
        supports_native_row_streaming=True,
        supports_transactions=True,
        supports_savepoints=True,
        supports_pooling=True,
        supports_connection_instance=True,
        supports_connection_hook=True,
        supports_lowercase_columns=True,
        supports_data_dictionary=True,
        invalid_sql_error_policy="database",
        deviations=("sybase-ase-explicit-nullable-columns",),
    ),
)

ASYNC_DRIVER_CASES = (
    DriverCase(
        id="aiosqlite-async",
        fixture_name="contract_aiosqlite_driver",
        adapter="aiosqlite",
        dialect="sqlite",
        mode="async",
        marks=(SQLITE_XDIST_MARK, pytest.mark.anyio),
        supports_arrow=True,
        supports_native_row_streaming=True,
        supports_explain=True,
        supports_execute_many=True,
        supports_savepoints=True,
        supports_migrations=True,
        supports_data_dictionary=True,
        supports_data_dictionary_topology=True,
        supports_storage_bridge=True,
        supports_load_from_records=True,
        supports_pooling=True,
        supports_connection_hook=True,
        config_factory_fixture="lifecycle_config_aiosqlite",
        supports_connection_instance=True,
        row_format_config="aiosqlite",
        extra_assertions=(
            "driver_basics:noop",
            "arrow_specifics:sqlite",
            "driver_features:aiosqlite_attach",
            "streaming_native:aiosqlite",
            "stream_cursor_cleanup:start_failure",
        ),
    ),
    DriverCase(
        id="aiomysql-async",
        fixture_name="contract_aiomysql_driver",
        adapter="aiomysql",
        dialect="mysql",
        mode="async",
        marks=(MYSQL_XDIST_MARK, pytest.mark.anyio),
        table=MYSQL_CONTRACT_TABLE,
        supports_arrow=True,
        supports_explain=True,
        supports_execute_many=True,
        supports_savepoints=True,
        supports_migrations=True,
        supports_data_dictionary=True,
        supports_data_dictionary_core=True,
        supports_data_dictionary_constraints=True,
        supports_data_dictionary_ddl=True,
        supports_data_dictionary_system=True,
        supports_data_dictionary_topology=True,
        supports_schema_qualified_data_dictionary=True,
        supports_storage_bridge=True,
        supports_for_update=True,
        supports_for_share=True,
        supports_pooling=True,
        supports_connection_hook=True,
        config_factory_fixture="lifecycle_config_aiomysql",
        supports_connection_instance=True,
        supports_custom_json_serializer=True,
        supports_native_row_streaming=True,
        extra_assertions=(
            "explain_modifiers:mysql",
            "arrow_specifics:mysql",
            "param_codecs:mysql",
            "storage_bridge:mysql_decimal",
            "streaming_native:aiomysql",
            "stream_cursor_cleanup:start_failure",
        ),
    ),
    DriverCase(
        id="asyncmy-async",
        fixture_name="contract_asyncmy_driver",
        adapter="asyncmy",
        dialect="mysql",
        mode="async",
        marks=(MYSQL_XDIST_MARK, pytest.mark.anyio),
        table=MYSQL_CONTRACT_TABLE,
        supports_arrow=True,
        supports_explain=True,
        supports_execute_many=True,
        supports_savepoints=True,
        supports_migrations=True,
        supports_data_dictionary=True,
        supports_data_dictionary_core=True,
        supports_data_dictionary_constraints=True,
        supports_data_dictionary_ddl=True,
        supports_data_dictionary_system=True,
        supports_data_dictionary_topology=True,
        supports_schema_qualified_data_dictionary=True,
        supports_storage_bridge=True,
        supports_for_update=True,
        supports_for_share=True,
        supports_pooling=True,
        supports_connection_hook=True,
        config_factory_fixture="lifecycle_config_asyncmy",
        supports_connection_instance=True,
        supports_custom_json_serializer=True,
        supports_native_row_streaming=True,
        extra_assertions=(
            "explain_modifiers:mysql",
            "arrow_specifics:mysql",
            "param_codecs:mysql",
            "storage_bridge:mysql_decimal",
            "streaming_native:asyncmy",
            "stream_cursor_cleanup:start_failure",
        ),
    ),
    DriverCase(
        id="mysqlconnector-async",
        fixture_name="contract_mysqlconnector_async_driver",
        adapter="mysqlconnector",
        dialect="mysql",
        mode="async",
        marks=(MYSQL_XDIST_MARK, pytest.mark.anyio),
        table=MYSQL_CONTRACT_TABLE,
        supports_arrow=True,
        supports_explain=True,
        supports_execute_many=True,
        supports_savepoints=True,
        supports_migrations=True,
        supports_data_dictionary=True,
        supports_data_dictionary_core=True,
        supports_data_dictionary_constraints=True,
        supports_data_dictionary_ddl=True,
        supports_data_dictionary_system=True,
        supports_data_dictionary_topology=True,
        supports_schema_qualified_data_dictionary=True,
        supports_storage_bridge=True,
        supports_for_update=True,
        supports_for_share=True,
        supports_connection_hook=True,
        config_factory_fixture="lifecycle_config_mysqlconnector_async",
        supports_custom_json_serializer=True,
        supports_native_row_streaming=True,
        extra_assertions=(
            "param_codecs:mysql",
            "streaming_native:mysqlconnector",
            "stream_cursor_cleanup:start_failure",
        ),
    ),
    DriverCase(
        id="asyncpg-async",
        fixture_name="contract_asyncpg_driver",
        adapter="asyncpg",
        dialect="postgres",
        mode="async",
        marks=(POSTGRES_XDIST_MARK, pytest.mark.anyio),
        table=POSTGRES_CONTRACT_TABLE,
        supports_arrow=True,
        supports_native_row_streaming=True,
        supports_explain=True,
        supports_execute_many=True,
        supports_savepoints=True,
        supports_migrations=True,
        supports_schema_qualified_ddl=True,
        supports_data_dictionary=True,
        supports_data_dictionary_topology=True,
        supports_schema_qualified_data_dictionary=True,
        supports_storage_bridge=True,
        supports_native_bulk_ingest=True,
        supports_load_from_records=True,
        supports_for_update=True,
        supports_for_share=True,
        supports_returning=True,
        supports_json=True,
        supports_arrays=True,
        supports_merge=True,
        supports_merge_bulk=True,
        supports_pooling=True,
        supports_connection_hook=True,
        config_factory_fixture="lifecycle_config_asyncpg",
        supports_connection_instance=True,
        native_stack_parity_mode="standard",
        extra_assertions=(
            "explain_modifiers:postgres",
            "arrow_specifics:postgres",
            "execute_many_specifics:postgres",
            "param_codecs:asyncpg",
            "statement_stack:native_fallback_parity",
            "streaming_native:asyncpg",
            "stream_error_close:pg",
        ),
    ),
    DriverCase(
        id="psqlpy-async",
        fixture_name="contract_psqlpy_driver",
        adapter="psqlpy",
        dialect="postgres",
        mode="async",
        marks=(POSTGRES_XDIST_MARK, pytest.mark.anyio),
        table=POSTGRES_CONTRACT_TABLE,
        supports_arrow=True,
        supports_explain=True,
        supports_execute_many=True,
        supports_savepoints=True,
        supports_migrations=True,
        supports_schema_qualified_ddl=True,
        supports_data_dictionary=True,
        supports_data_dictionary_topology=True,
        supports_schema_qualified_data_dictionary=True,
        supports_storage_bridge=True,
        supports_native_bulk_ingest=True,
        supports_load_from_records=True,
        supports_for_update=True,
        supports_returning=True,
        supports_json=True,
        supports_arrays=True,
        supports_merge=True,
        supports_merge_bulk=True,
        supports_pooling=True,
        supports_connection_hook=True,
        config_factory_fixture="lifecycle_config_psqlpy",
        supports_connection_instance=True,
        supports_native_row_streaming=True,
        extra_assertions=(
            "explain_modifiers:postgres",
            "arrow_specifics:postgres",
            "param_codecs:psqlpy",
            "streaming_native:psqlpy",
            "stream_error_close:pg",
        ),
    ),
    DriverCase(
        id="psycopg-async",
        fixture_name="contract_psycopg_async_driver",
        adapter="psycopg",
        dialect="postgres",
        mode="async",
        marks=(POSTGRES_XDIST_MARK, pytest.mark.anyio),
        table=POSTGRES_CONTRACT_TABLE,
        supports_arrow=True,
        supports_explain=True,
        supports_execute_many=True,
        supports_savepoints=True,
        supports_migrations=True,
        supports_schema_qualified_ddl=True,
        supports_data_dictionary=True,
        supports_data_dictionary_topology=True,
        supports_schema_qualified_data_dictionary=True,
        supports_storage_bridge=True,
        supports_native_bulk_ingest=True,
        supports_load_from_records=True,
        supports_for_update=True,
        supports_for_share=True,
        supports_returning=True,
        supports_json=True,
        supports_arrays=True,
        supports_merge=True,
        supports_merge_bulk=True,
        supports_pooling=True,
        supports_connection_hook=True,
        config_factory_fixture="lifecycle_config_psycopg_async",
        supports_connection_instance=True,
        supports_native_row_streaming=True,
        native_stack_parity_mode="psycopg",
        native_stack_continue_on_error=False,
        row_format_config="psycopg",
        extra_assertions=(
            "explain_modifiers:postgres",
            "arrow_specifics:postgres",
            "param_codecs:psycopg",
            "driver_features:psycopg_copy",
            "statement_stack:native_fallback_parity",
            "streaming_native:psycopg",
            "stream_error_close:pg",
        ),
    ),
    DriverCase(
        id="cockroach-asyncpg-async",
        fixture_name="contract_cockroach_asyncpg_driver",
        adapter="cockroach_asyncpg",
        dialect="postgres",
        mode="async",
        marks=(COCKROACH_XDIST_MARK, pytest.mark.anyio),
        table=POSTGRES_CONTRACT_TABLE,
        supports_arrow=True,
        supports_native_row_streaming=True,
        supports_explain=True,
        supports_execute_many=True,
        supports_savepoints=True,
        supports_migrations=True,
        supports_schema_qualified_ddl=True,
        supports_storage_bridge=True,
        supports_for_update=True,
        supports_returning=True,
        supports_json=True,
        supports_arrays=True,
        supports_pooling=True,
        supports_connection_hook=True,
        config_factory_fixture="lifecycle_config_cockroach_asyncpg",
        supports_connection_instance=True,
        extra_assertions=("param_codecs:cockroach_asyncpg", "streaming_native:asyncpg", "stream_error_close:pg"),
    ),
    DriverCase(
        id="cockroach-psycopg-async",
        fixture_name="contract_cockroach_psycopg_async_driver",
        adapter="cockroach_psycopg",
        dialect="postgres",
        mode="async",
        marks=(COCKROACH_XDIST_MARK, pytest.mark.anyio),
        table=POSTGRES_CONTRACT_TABLE,
        supports_arrow=True,
        supports_explain=True,
        supports_execute_many=True,
        supports_savepoints=True,
        supports_migrations=True,
        supports_schema_qualified_ddl=True,
        supports_storage_bridge=True,
        supports_for_update=True,
        supports_for_share=True,
        supports_returning=True,
        supports_json=True,
        supports_arrays=True,
        supports_pooling=True,
        supports_connection_hook=True,
        config_factory_fixture="lifecycle_config_cockroach_psycopg_async",
        supports_connection_instance=True,
        supports_native_row_streaming=True,
        extra_assertions=("param_codecs:cockroach_psycopg", "streaming_native:psycopg", "stream_error_close:pg"),
    ),
    DriverCase(
        id="oracledb-async",
        supports_arrow_streaming=True,
        supports_native_arrow=True,
        arrow_reader_honors_batch_size=True,
        arrow_reader_reports_rows_affected=True,
        fixture_name="contract_oracle_async_driver",
        adapter="oracledb",
        dialect="oracle",
        mode="async",
        marks=(ORACLE_XDIST_MARK, pytest.mark.anyio),
        table=ORACLE_CONTRACT_TABLE,
        supports_arrow=True,
        supports_execute_many=True,
        supports_explain=True,
        supports_for_update=True,
        supports_returning=True,
        supports_pooling=True,
        supports_connection_hook=True,
        config_factory_fixture="lifecycle_config_oracle_async",
        supports_connection_instance=True,
        supports_savepoints=True,
        supports_merge=True,
        supports_merge_bulk=True,
        supports_vector=True,
        supports_lob=True,
        supports_data_dictionary=True,
        supports_data_dictionary_core=True,
        supports_data_dictionary_constraints=True,
        supports_data_dictionary_ddl=True,
        supports_data_dictionary_dependencies=True,
        supports_schema_qualified_data_dictionary=True,
        supports_lowercase_columns=True,
        supports_uuid_feature=True,
        supports_native_row_streaming=True,
        native_stack_parity_mode="oracle",
        extra_assertions=(
            "explain_modifiers:oracle",
            "arrow_specifics:oracle",
            "param_codecs:oracle",
            "driver_features:oracle_sequence",
            "driver_features:oracle_json_native",
            "driver_features:oracle_batch_errors",
            "driver_features:oracle_plsql",
            "statement_stack:oracle_native",
            "statement_stack:native_fallback_parity",
            "oracle_lob_fetch:matrix",
            "streaming_native:oracledb",
            "stream_cursor_cleanup:start_failure",
        ),
    ),
    _db2_case("async", (DB2_MARK, DB2_XDIST_MARK, pytest.mark.anyio)),
    _pydrda_case("async", (PYDRDA_MARK, PYDRDA_XDIST_MARK, pytest.mark.anyio)),
)

DEFERRED_DRIVER_CASES = (
    DriverCase(
        "spanner-sync",
        "",
        "spanner",
        "spanner",
        "sync",
        integration_status="deferred",
        reason=(
            "Spanner session controls require admin-API DDL plus separate read and write lifecycles, which the "
            "shared single-session contract fixture cannot model safely."
        ),
    ),
)

ACTIVE_DRIVER_CASES = SYNC_DRIVER_CASES + ASYNC_DRIVER_CASES
DRIVER_CASES = ACTIVE_DRIVER_CASES + DEFERRED_DRIVER_CASES
DRIVER_CASE_BY_ID = {case.id: case for case in DRIVER_CASES}
LIFECYCLE_CAPABILITIES = (
    "supports_pooling",
    "supports_connection_instance",
    "supports_connection_hook",
    "supports_lowercase_columns",
    "supports_uuid_feature",
    "supports_custom_json_serializer",
    "supports_custom_type_adapters",
)


def _driver_params(cases: tuple[DriverCase, ...]) -> "tuple[ParameterSet, ...]":
    return tuple(pytest.param(case, id=case.id, marks=case.marks) for case in cases)


def _driver_params_where(cases: tuple[DriverCase, ...], *capability_names: str) -> "tuple[ParameterSet, ...]":
    return _driver_params(tuple(case for case in cases if any(getattr(case, name) for name in capability_names)))


def _driver_params_without(cases: tuple[DriverCase, ...], *capability_names: str) -> "tuple[ParameterSet, ...]":
    return _driver_params(tuple(case for case in cases if not any(getattr(case, name) for name in capability_names)))


def sync_driver_params_with(*capability_names: str) -> "tuple[ParameterSet, ...]":
    """Return sync driver params that opt into at least one named capability."""
    return _driver_params_where(SYNC_DRIVER_CASES, *capability_names)


def async_driver_params_with(*capability_names: str) -> "tuple[ParameterSet, ...]":
    """Return async driver params that opt into at least one named capability."""
    return _driver_params_where(ASYNC_DRIVER_CASES, *capability_names)


def sync_driver_params_without(*capability_names: str) -> "tuple[ParameterSet, ...]":
    """Return sync driver params that opt out of all named capabilities."""
    return _driver_params_without(SYNC_DRIVER_CASES, *capability_names)


def async_driver_params_without(*capability_names: str) -> "tuple[ParameterSet, ...]":
    """Return async driver params that opt out of all named capabilities."""
    return _driver_params_without(ASYNC_DRIVER_CASES, *capability_names)


SYNC_DRIVER_PARAMS = _driver_params(SYNC_DRIVER_CASES)
ASYNC_DRIVER_PARAMS = _driver_params(ASYNC_DRIVER_CASES)
DRIVER_PARAMS = SYNC_DRIVER_PARAMS
SYNC_LIFECYCLE_DRIVER_PARAMS = tuple(sync_driver_params_with(*LIFECYCLE_CAPABILITIES))
ASYNC_LIFECYCLE_DRIVER_PARAMS = tuple(async_driver_params_with(*LIFECYCLE_CAPABILITIES))


def get_driver_case(case_id: str) -> DriverCase:
    """Return a registered driver case by id."""
    return DRIVER_CASE_BY_ID[case_id]
