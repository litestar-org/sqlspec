"""Merged unit contracts verifying the shared integration contract harness and session-context lifecycle."""

import ast
import contextlib
import inspect
import pkgutil
from collections.abc import Generator
from importlib import import_module
from pathlib import Path
from typing import Any, Self, cast
from unittest.mock import AsyncMock, MagicMock

import pytest

import sqlspec.adapters
from sqlspec.core import StatementConfig as SQLSpecStatementConfig
from sqlspec.driver._common import _CLOSED_CONNECTION
from sqlspec.exceptions import ImproperConfigurationError
from tests.integration.adapters._shared import behaviors
from tests.integration.adapters._shared._cases import (
    DRIVER_CASES,
    DriverCase,
    get_driver_case,
    sync_driver_params_with,
    sync_driver_params_without,
)
from tests.integration.adapters._shared._inputs import PARAMETER_STYLE_CASES
from tests.integration.adapters._shared._schema import DEFAULT_CONTRACT_TABLE, ContractRow
from tests.integration.adapters._shared.behaviors import (
    ARROW_SPECIFICS_SCOPE,
    EXECUTE_MANY_SPECIFICS_SCOPE,
    EXPLAIN_MODIFIERS_SCOPE,
    PARAM_CODECS_SCOPE,
    STATEMENT_STACK_SCOPE,
    SyncContractDriver,
    assert_sync_streaming_contract,
    dispatch_async_extra_assertions,
    dispatch_sync_extra_assertions,
    known_extra_assertion_keys,
    register_async_extra_assertion,
    register_sync_extra_assertion,
    validate_extra_assertions,
)

__all__ = ()

_NEW_CAPABILITY_FLAGS = (
    "supports_lob",
    "supports_native_array_codec",
    "supports_json_native",
    "supports_merge",
    "supports_copy",
    "supports_pooling",
    "supports_multi_schema_migrations",
    "supports_data_dictionary",
    "supports_native_metadata",
    "supports_native_statistics",
    "supports_arrow_streaming",
    "supports_native_arrow",
    "arrow_reader_honors_batch_size",
)

_ARROW_SYNC_PROOF_KEYS = ("arrow_specifics:duckdb", "arrow_specifics:postgres")
_ARROW_ASYNC_PROOF_KEYS = (
    "arrow_specifics:sqlite",
    "arrow_specifics:mysql",
    "arrow_specifics:postgres",
    "arrow_specifics:oracle",
)
_ARROW_OPTED_IN = {
    "aiosqlite-async": "arrow_specifics:sqlite",
    "aiomysql-async": "arrow_specifics:mysql",
    "asyncmy-async": "arrow_specifics:mysql",
    "duckdb-sync": "arrow_specifics:duckdb",
    "psycopg-sync": "arrow_specifics:postgres",
    "psycopg-async": "arrow_specifics:postgres",
    "asyncpg-async": "arrow_specifics:postgres",
    "psqlpy-async": "arrow_specifics:postgres",
    "oracledb-async": "arrow_specifics:oracle",
}

_EXECUTE_MANY_SYNC_PROOF_KEYS = ("execute_many_specifics:postgres", "execute_many_specifics:duckdb")
_EXECUTE_MANY_ASYNC_PROOF_KEYS = ("execute_many_specifics:postgres",)
_EXECUTE_MANY_OPTED_IN = {
    "psycopg-sync": "execute_many_specifics:postgres",
    "asyncpg-async": "execute_many_specifics:postgres",
    "duckdb-sync": "execute_many_specifics:duckdb",
}

_EXPLAIN_SYNC_PROOF_KEYS = (
    "explain_modifiers:postgres",
    "explain_modifiers:mysql",
    "explain_modifiers:duckdb",
    "explain_modifiers:oracle",
)
_EXPLAIN_ASYNC_PROOF_KEYS = ("explain_modifiers:postgres", "explain_modifiers:mysql", "explain_modifiers:oracle")
_EXPLAIN_OPTED_IN = {
    "duckdb-sync": "explain_modifiers:duckdb",
    "psycopg-sync": "explain_modifiers:postgres",
    "psycopg-async": "explain_modifiers:postgres",
    "asyncpg-async": "explain_modifiers:postgres",
    "psqlpy-async": "explain_modifiers:postgres",
    "aiomysql-async": "explain_modifiers:mysql",
    "asyncmy-async": "explain_modifiers:mysql",
    "oracledb-sync": "explain_modifiers:oracle",
    "oracledb-async": "explain_modifiers:oracle",
}

_PARAM_CODECS_SYNC_PROOF_KEYS = (
    "param_codecs:psycopg",
    "param_codecs:duckdb",
    "param_codecs:cockroach_psycopg",
    "param_codecs:mysql",
    "param_codecs:oracle",
    "param_codecs:adbc_postgres",
    "param_codecs:adbc_sqlite",
    "param_codecs:adbc_duckdb",
    "param_codecs:bigquery",
)
_PARAM_CODECS_ASYNC_PROOF_KEYS = (
    "param_codecs:asyncpg",
    "param_codecs:psqlpy",
    "param_codecs:psycopg",
    "param_codecs:cockroach_asyncpg",
    "param_codecs:cockroach_psycopg",
    "param_codecs:mysql",
    "param_codecs:oracle",
)
_PARAM_CODECS_OPTED_IN = {
    "asyncpg-async": "param_codecs:asyncpg",
    "psqlpy-async": "param_codecs:psqlpy",
    "psycopg-sync": "param_codecs:psycopg",
    "psycopg-async": "param_codecs:psycopg",
    "duckdb-sync": "param_codecs:duckdb",
    "cockroach-asyncpg-async": "param_codecs:cockroach_asyncpg",
    "cockroach-psycopg-sync": "param_codecs:cockroach_psycopg",
    "cockroach-psycopg-async": "param_codecs:cockroach_psycopg",
    "mysqlconnector-sync": "param_codecs:mysql",
    "pymysql-sync": "param_codecs:mysql",
    "aiomysql-async": "param_codecs:mysql",
    "asyncmy-async": "param_codecs:mysql",
    "mysqlconnector-async": "param_codecs:mysql",
    "oracledb-sync": "param_codecs:oracle",
    "oracledb-async": "param_codecs:oracle",
    "adbc-sqlite-sync": "param_codecs:adbc_sqlite",
    "adbc-duckdb-sync": "param_codecs:adbc_duckdb",
    "adbc-postgres-sync": "param_codecs:adbc_postgres",
    "bigquery-sync": "param_codecs:bigquery",
}

_STATEMENT_STACK_PARITY_KEY = "statement_stack:native_fallback_parity"
_STATEMENT_STACK_OPTED_IN = ("psycopg-sync", "asyncpg-async", "psycopg-async", "oracledb-async")

_POOLING_CASES = (
    "sqlite-sync",
    "duckdb-sync",
    "aiosqlite-async",
    "psycopg-sync",
    "cockroach-psycopg-sync",
    "asyncpg-async",
    "psqlpy-async",
    "psycopg-async",
    "cockroach-asyncpg-async",
    "cockroach-psycopg-async",
    "mysqlconnector-sync",
    "pymysql-sync",
    "aiomysql-async",
    "asyncmy-async",
    "oracledb-sync",
    "oracledb-async",
    "db2-sync",
    "db2-async",
)
_CONNECTION_HOOK_CASES = (*_POOLING_CASES, "mysqlconnector-async", "bigquery-sync")

_SESSION_CONTEXTS = (
    ("sqlspec.adapters.sqlite._typing", "SqliteSessionContext"),
    ("sqlspec.adapters.duckdb._typing", "DuckDBSessionContext"),
    ("sqlspec.adapters.pymysql._typing", "PyMysqlSessionContext"),
    ("sqlspec.adapters.pymssql._typing", "PymssqlSessionContext"),
    ("sqlspec.adapters.mssql_python._typing", "MssqlPythonSessionContext"),
    ("sqlspec.adapters.adbc._typing", "AdbcSessionContext"),
    ("sqlspec.adapters.arrow_odbc._typing", "ArrowOdbcSessionContext"),
    ("sqlspec.adapters.bigquery._typing", "BigQuerySessionContext"),
    ("sqlspec.adapters.db2._typing", "Db2SyncSessionContext"),
    ("sqlspec.adapters.pydrda._typing", "PydrdaSyncSessionContext"),
    ("sqlspec.adapters.teradata._typing", "TeradataSessionContext"),
    ("sqlspec.adapters.pg8000._typing", "Pg8000SessionContext"),
)

_DETACH_SESSION_CONTEXTS: tuple[tuple[str, str, bool], ...] = (
    ("sqlspec.adapters.asyncpg._typing", "AsyncpgSessionContext", True),
    ("sqlspec.adapters.psycopg._typing", "PsycopgSyncSessionContext", False),
    ("sqlspec.adapters.psycopg._typing", "PsycopgAsyncSessionContext", True),
    ("sqlspec.adapters.psqlpy._typing", "PsqlpySessionContext", True),
    ("sqlspec.adapters.pg8000._typing", "Pg8000SessionContext", False),
    ("sqlspec.adapters.cockroach_asyncpg._typing", "CockroachAsyncpgSessionContext", True),
    ("sqlspec.adapters.cockroach_psycopg._typing", "CockroachPsycopgSyncSessionContext", False),
    ("sqlspec.adapters.cockroach_psycopg._typing", "CockroachPsycopgAsyncSessionContext", True),
    ("sqlspec.adapters.sqlite._typing", "SqliteSessionContext", False),
    ("sqlspec.adapters.aiosqlite._typing", "AiosqliteSessionContext", True),
    ("sqlspec.adapters.pymysql._typing", "PyMysqlSessionContext", False),
    ("sqlspec.adapters.aiomysql._typing", "AiomysqlSessionContext", True),
    ("sqlspec.adapters.mysqlconnector._typing", "MysqlConnectorSyncSessionContext", False),
    ("sqlspec.adapters.mysqlconnector._typing", "MysqlConnectorAsyncSessionContext", True),
    ("sqlspec.adapters.asyncmy._typing", "AsyncmySessionContext", True),
    ("sqlspec.adapters.mssql_python._typing", "MssqlPythonSessionContext", False),
    ("sqlspec.adapters.pymssql._typing", "PymssqlSessionContext", False),
    ("sqlspec.adapters.sybase._typing", "SybaseSessionContext", False),
    ("sqlspec.adapters.sqlanywhere._typing", "SqlanywhereSessionContext", False),
    ("sqlspec.adapters.oracledb._typing", "OracleSyncSessionContext", False),
    ("sqlspec.adapters.oracledb._typing", "OracleAsyncSessionContext", True),
    ("sqlspec.adapters.db2._typing", "Db2SyncSessionContext", False),
    ("sqlspec.adapters.db2._typing", "Db2AsyncSessionContext", True),
    ("sqlspec.adapters.pydrda._typing", "PydrdaSyncSessionContext", False),
    ("sqlspec.adapters.pydrda._typing", "PydrdaAsyncSessionContext", True),
    ("sqlspec.adapters.bigquery._typing", "BigQuerySessionContext", False),
    ("sqlspec.adapters.spanner._typing", "SpannerSyncSessionContext", False),
    ("sqlspec.adapters.spanner._typing", "SpannerAsyncSessionContext", True),
    ("sqlspec.adapters.snowflake._typing", "SnowflakeSessionContext", False),
    ("sqlspec.adapters.databricks._typing", "DatabricksSessionContext", False),
    ("sqlspec.adapters.teradata._typing", "TeradataSessionContext", False),
    ("sqlspec.adapters.duckdb._typing", "DuckDBSessionContext", False),
    ("sqlspec.adapters.adbc._typing", "AdbcSessionContext", False),
    ("sqlspec.adapters.arrow_odbc._typing", "ArrowOdbcSessionContext", False),
)

_SYNC_DETACH_SESSION_CONTEXTS = tuple(
    (module_name, context_name) for module_name, context_name, is_async in _DETACH_SESSION_CONTEXTS if not is_async
)
_ASYNC_DETACH_SESSION_CONTEXTS = tuple(
    (module_name, context_name) for module_name, context_name, is_async in _DETACH_SESSION_CONTEXTS if is_async
)
_SYNC_ENTER_FAILURE_CONTEXTS = (
    ("sqlspec.adapters.adbc._typing", "AdbcSessionContext"),
    ("sqlspec.adapters.cockroach_psycopg._typing", "CockroachPsycopgSyncSessionContext"),
    ("sqlspec.adapters.databricks._typing", "DatabricksSessionContext"),
    ("sqlspec.adapters.db2._typing", "Db2SyncSessionContext"),
    ("sqlspec.adapters.mssql_python._typing", "MssqlPythonSessionContext"),
    ("sqlspec.adapters.mysqlconnector._typing", "MysqlConnectorSyncSessionContext"),
    ("sqlspec.adapters.oracledb._typing", "OracleSyncSessionContext"),
    ("sqlspec.adapters.pg8000._typing", "Pg8000SessionContext"),
    ("sqlspec.adapters.psycopg._typing", "PsycopgSyncSessionContext"),
    ("sqlspec.adapters.pydrda._typing", "PydrdaSyncSessionContext"),
    ("sqlspec.adapters.pymssql._typing", "PymssqlSessionContext"),
    ("sqlspec.adapters.pymysql._typing", "PyMysqlSessionContext"),
    ("sqlspec.adapters.snowflake._typing", "SnowflakeSessionContext"),
    ("sqlspec.adapters.sqlanywhere._typing", "SqlanywhereSessionContext"),
    ("sqlspec.adapters.sqlite._typing", "SqliteSessionContext"),
    ("sqlspec.adapters.sybase._typing", "SybaseSessionContext"),
    ("sqlspec.adapters.teradata._typing", "TeradataSessionContext"),
)
_ASYNC_ENTER_FAILURE_CONTEXTS = (
    ("sqlspec.adapters.aiomysql._typing", "AiomysqlSessionContext"),
    ("sqlspec.adapters.aiosqlite._typing", "AiosqliteSessionContext"),
    ("sqlspec.adapters.asyncmy._typing", "AsyncmySessionContext"),
    ("sqlspec.adapters.asyncpg._typing", "AsyncpgSessionContext"),
    ("sqlspec.adapters.cockroach_asyncpg._typing", "CockroachAsyncpgSessionContext"),
    ("sqlspec.adapters.cockroach_psycopg._typing", "CockroachPsycopgAsyncSessionContext"),
    ("sqlspec.adapters.db2._typing", "Db2AsyncSessionContext"),
    ("sqlspec.adapters.mysqlconnector._typing", "MysqlConnectorAsyncSessionContext"),
    ("sqlspec.adapters.oracledb._typing", "OracleAsyncSessionContext"),
    ("sqlspec.adapters.psqlpy._typing", "PsqlpySessionContext"),
    ("sqlspec.adapters.psycopg._typing", "PsycopgAsyncSessionContext"),
    ("sqlspec.adapters.pydrda._typing", "PydrdaAsyncSessionContext"),
)


class _SessionBodyError(Exception):
    pass


class _BulkOnlyDriver:
    def __init__(self) -> None:
        self.commits = 0
        self.execute_many_calls: list[tuple[object, object]] = []
        self.load_from_arrow_calls: list[tuple[str, dict[str, Any], dict[str, Any]]] = []

    def execute_many(self, statement: object, parameters: object, /, **kwargs: Any) -> object:
        self.execute_many_calls.append((statement, parameters))
        msg = "execute_many should not be used for this case"
        raise AssertionError(msg)

    def load_from_arrow(self, table: str, source: Any, /, **kwargs: Any) -> object:
        self.load_from_arrow_calls.append((table, source.to_pydict(), kwargs))
        return object()

    def commit(self) -> None:
        self.commits += 1


class _FakeRowStream:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self._rows = rows
        self._index = 0
        self._buffer: list[dict[str, Any]] = []

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *args: object) -> None:
        self.close()

    def __iter__(self) -> Self:
        return self

    def __next__(self) -> dict[str, Any]:
        if self._index >= len(self._rows):
            self.close()
            raise StopIteration
        self._buffer = self._rows[self._index : self._index + 100]
        row = self._rows[self._index]
        self._index += 1
        return row

    def close(self) -> None:
        self._buffer = []


class _RaisingRowStream:
    _buffer: list[dict[str, Any]] = []

    def __iter__(self) -> Self:
        return self

    def __next__(self) -> dict[str, Any]:
        msg = "missing table"
        raise RuntimeError(msg)


class _FakeStreamingDriver:
    def __init__(self) -> None:
        self.rows: list[dict[str, Any]] = []
        self.streamed_statements: list[object] = []

    def execute(self, statement: object, /, *parameters: object, **kwargs: Any) -> object:
        del statement, parameters, kwargs
        return object()

    def execute_many(self, statement: object, parameters: object, /, **kwargs: Any) -> object:
        del statement, kwargs
        rows = cast("list[tuple[str, int, object | None]]", parameters)
        self.rows = [{"name": name, "value": value, "note": note} for name, value, note in rows]
        return object()

    def commit(self) -> None:
        return None

    def rollback(self) -> None:
        return None

    def select_value(self, statement: object, /, *parameters: object, **kwargs: Any) -> object:
        del statement, parameters, kwargs
        return len(self.rows)

    def select_stream(self, statement: object, /, *parameters: object, **kwargs: Any) -> object:
        del parameters, kwargs
        self.streamed_statements.append(statement)
        if statement == DEFAULT_CONTRACT_TABLE.select_ordered_sql:
            return _FakeRowStream(self.rows)
        return _RaisingRowStream()


def _load_context_class(module_name: str, context_name: str) -> Any:
    try:
        module = import_module(module_name)
    except (ImportError, OSError) as exc:
        pytest.skip(f"Session context module {module_name} unavailable on this host: {exc}")
    return getattr(module, context_name)


def _bulk_only_case() -> DriverCase:
    return DriverCase(
        id="bulk-only-sync",
        fixture_name="contract_bulk_only_driver",
        adapter="arrow_odbc",
        dialect="mssql",
        mode="sync",
        supports_execute_many=False,
        supports_native_bulk_ingest=True,
    )


def _make_extra_case(*extra_assertions: str) -> DriverCase:
    return DriverCase(
        id="unit-extra",
        fixture_name="unit_extra_fixture",
        adapter="unit",
        dialect="sqlite",
        mode="sync",
        extra_assertions=extra_assertions,
    )


@contextlib.contextmanager
def _registered_sync(key: str, scope: str) -> Generator[list[tuple[object, DriverCase]], None, None]:
    calls: list[tuple[object, DriverCase]] = []
    register_sync_extra_assertion(key, scope, lambda driver, case: calls.append((driver, case)))
    try:
        yield calls
    finally:
        behaviors._SYNC_EXTRA_ASSERTIONS.pop(key, None)


@contextlib.contextmanager
def _registered_async(key: str, scope: str) -> Generator[list[tuple[object, DriverCase]], None, None]:
    calls: list[tuple[object, DriverCase]] = []

    async def _fn(driver: object, case: DriverCase) -> None:
        calls.append((driver, case))

    register_async_extra_assertion(key, scope, _fn)
    try:
        yield calls
    finally:
        behaviors._ASYNC_EXTRA_ASSERTIONS.pop(key, None)


def _make_stub_connection(*, is_async: bool) -> Any:
    stub = AsyncMock() if is_async else MagicMock()
    stub.in_transaction = False
    stub.is_in_transaction = MagicMock(return_value=False)
    stub.get_transaction_status = MagicMock(return_value=False)
    stub.autocommit = True
    stub.info = MagicMock(transaction_status=0)
    stub.adbc_get_info = MagicMock(return_value={"vendor_name": "sqlite", "driver_name": "sqlite"})
    return stub


def _discover_module_session_contexts(module_name: str, module_path: Path) -> set[tuple[str, str]]:
    """Discover SessionContext classes declared in an adapter module, falling back to AST on missing native libs."""
    try:
        module = import_module(module_name)
    except (ImportError, OSError):
        tree = ast.parse(module_path.read_text(encoding="utf-8"), filename=str(module_path))
        return {
            (module_name, node.name)
            for node in tree.body
            if isinstance(node, ast.ClassDef) and node.name.endswith("SessionContext")
        }
    return {
        (module_name, cls_name)
        for cls_name, cls_obj in inspect.getmembers(module, inspect.isclass)
        if cls_name.endswith("SessionContext") and cls_obj.__module__ == module_name
    }


def test_arrow_odbc_sync_case_is_active_sql_server_bulk_only() -> None:
    """The arrow-odbc contract case is active against SQL Server without row execute_many."""
    case = get_driver_case("arrow-odbc-sync")
    assert case.integration_status == "active"
    assert case.fixture_name == "contract_arrow_odbc_mssql_driver"
    assert case.dialect == "mssql"
    assert case.supports_arrow
    assert case.supports_arrow_streaming
    assert case.supports_native_arrow
    assert case.supports_native_bulk_ingest
    assert not case.supports_execute_many
    assert not case.supports_load_from_records
    assert case.execute_rowcount_policy == "unavailable"
    assert not case.supports_stream_reopen_after_partial_iteration


def test_seed_sync_uses_arrow_bulk_ingest_when_execute_many_is_disabled() -> None:
    """Contract seeding uses native Arrow ingest for sync cases without execute_many."""
    driver = _BulkOnlyDriver()
    behaviors._seed_sync(
        cast("SyncContractDriver", driver),
        (ContractRow("alpha", 10, None), ContractRow("beta", 20, "note")),
        DEFAULT_CONTRACT_TABLE,
        _bulk_only_case(),
    )
    assert driver.execute_many_calls == []
    assert driver.commits == 1
    assert driver.load_from_arrow_calls == [
        ("contract_items", {"name": ["alpha", "beta"], "value": [10, 20], "note": [None, "note"]}, {"overwrite": True})
    ]


def test_parameter_style_execute_many_case_skips_when_execute_many_is_disabled() -> None:
    """Parameter-style cases that call execute_many skip for bulk-only sync drivers."""
    driver = _BulkOnlyDriver()
    parameter_style_case = next(case for case in PARAMETER_STYLE_CASES if case.method == "execute_many")
    with pytest.raises(pytest.skip.Exception):
        behaviors.assert_sync_parameter_style_contract(
            cast("SyncContractDriver", driver), _bulk_only_case(), parameter_style_case
        )


def test_every_case_extra_assertion_key_is_registered() -> None:
    """No driver case declares an extra_assertions key registered nowhere."""
    for case in DRIVER_CASES:
        validate_extra_assertions(case)


@pytest.mark.parametrize(
    ("key", "expected_scope"),
    [
        *((k, ARROW_SPECIFICS_SCOPE) for k in _ARROW_SYNC_PROOF_KEYS),
        *((k, EXECUTE_MANY_SPECIFICS_SCOPE) for k in _EXECUTE_MANY_SYNC_PROOF_KEYS),
        *((k, EXPLAIN_MODIFIERS_SCOPE) for k in _EXPLAIN_SYNC_PROOF_KEYS),
        *((k, PARAM_CODECS_SCOPE) for k in _PARAM_CODECS_SYNC_PROOF_KEYS),
        (_STATEMENT_STACK_PARITY_KEY, STATEMENT_STACK_SCOPE),
    ],
)
def test_sync_folded_proofs_registered_under_expected_scope(key: str, expected_scope: str) -> None:
    """Every folded sync proof is registered under its owning contract scope."""
    assert behaviors._SYNC_EXTRA_ASSERTIONS[key][0] == expected_scope


@pytest.mark.parametrize(
    ("key", "expected_scope"),
    [
        *((k, ARROW_SPECIFICS_SCOPE) for k in _ARROW_ASYNC_PROOF_KEYS),
        *((k, EXECUTE_MANY_SPECIFICS_SCOPE) for k in _EXECUTE_MANY_ASYNC_PROOF_KEYS),
        *((k, EXPLAIN_MODIFIERS_SCOPE) for k in _EXPLAIN_ASYNC_PROOF_KEYS),
        *((k, PARAM_CODECS_SCOPE) for k in _PARAM_CODECS_ASYNC_PROOF_KEYS),
        (_STATEMENT_STACK_PARITY_KEY, STATEMENT_STACK_SCOPE),
    ],
)
def test_async_folded_proofs_registered_under_expected_scope(key: str, expected_scope: str) -> None:
    """Every folded async proof is registered under its owning contract scope."""
    assert behaviors._ASYNC_EXTRA_ASSERTIONS[key][0] == expected_scope


@pytest.mark.parametrize(
    ("case_id", "key"),
    [
        *_ARROW_OPTED_IN.items(),
        *_EXECUTE_MANY_OPTED_IN.items(),
        *_EXPLAIN_OPTED_IN.items(),
        *_PARAM_CODECS_OPTED_IN.items(),
        *((cid, _STATEMENT_STACK_PARITY_KEY) for cid in _STATEMENT_STACK_OPTED_IN),
    ],
)
def test_cases_opt_into_folded_proofs(case_id: str, key: str) -> None:
    """Every adapter opted into folded Arrow, execute_many, EXPLAIN, param_codecs, and stack proofs."""
    assert key in get_driver_case(case_id).extra_assertions


@pytest.mark.parametrize("flag", _NEW_CAPABILITY_FLAGS)
def test_capability_flag_defaults_false(flag: str) -> None:
    """Every additive capability flag on DriverCase defaults to False."""
    bare = DriverCase(id="bare", fixture_name="f", adapter="a", dialect="sqlite", mode="sync")
    assert getattr(bare, flag) is False
    assert bare.supports_vector is False


def test_capability_flags_opt_in_independently() -> None:
    """Each additive capability flag can be explicitly enabled on a DriverCase."""
    case = DriverCase(
        id="opt",
        fixture_name="f",
        adapter="a",
        dialect="sqlite",
        mode="sync",
        supports_lob=True,
        supports_native_array_codec=True,
        supports_json_native=True,
        supports_merge=True,
        supports_copy=True,
        supports_pooling=True,
        supports_multi_schema_migrations=True,
        supports_data_dictionary=True,
        supports_native_metadata=True,
        supports_native_statistics=True,
        supports_arrow_streaming=True,
        supports_native_arrow=True,
        arrow_reader_honors_batch_size=True,
    )
    for flag in _NEW_CAPABILITY_FLAGS:
        assert getattr(case, flag) is True


def test_snowflake_capabilities_route_storage_and_savepoint_contracts() -> None:
    """Registered Snowflake capabilities select native Arrow contracts and exclude savepoint contracts."""
    pytest.importorskip("snowflake.connector")
    pytest.importorskip("pyarrow")
    from sqlspec.adapters.snowflake import SnowflakeConfig

    case = get_driver_case("snowflake-sync")
    arrow_cases = [parameter.values[0] for parameter in sync_driver_params_with("supports_native_arrow")]
    savepoint_cases = [parameter.values[0] for parameter in sync_driver_params_with("supports_savepoints")]
    no_savepoint_cases = [parameter.values[0] for parameter in sync_driver_params_without("supports_savepoints")]
    assert case in arrow_cases
    assert case not in savepoint_cases
    assert case in no_savepoint_cases
    config = SnowflakeConfig(connection_config={"account": "org-account", "user": "service"})
    capabilities = config.storage_capabilities()
    assert capabilities["arrow_export_enabled"] is True
    assert capabilities["arrow_import_enabled"] is True
    assert capabilities["parquet_export_enabled"] is True
    assert capabilities["parquet_import_enabled"] is True
    capabilities["arrow_export_enabled"] = False
    assert config.storage_capabilities()["arrow_export_enabled"] is True


@pytest.mark.anyio
async def test_extra_assertions_dispatch_validation_and_duplicate_rejection() -> None:
    """Extra assertion registry dispatches matching scopes, rejects unknown keys, and refuses duplicates."""
    bare = DriverCase(id="x", fixture_name="f", adapter="a", dialect="sqlite", mode="sync")
    assert bare.extra_assertions == ()

    with _registered_sync("unit:proof", "unit_scope") as calls:
        case = _make_extra_case("unit:proof")
        sentinel = object()
        dispatch_sync_extra_assertions(sentinel, case, "unit_scope")
        assert calls == [(sentinel, case)]
        dispatch_sync_extra_assertions(object(), case, "other_scope")
        assert len(calls) == 1
        dispatch_sync_extra_assertions(object(), _make_extra_case(), "unit_scope")
        assert len(calls) == 1

    with _registered_async("unit:aproof", "unit_scope") as acalls:
        acase = _make_extra_case("unit:aproof")
        asentinel = object()
        await dispatch_async_extra_assertions(asentinel, acase, "unit_scope")
        assert acalls == [(asentinel, acase)]

    with pytest.raises(KeyError):
        validate_extra_assertions(_make_extra_case("definitely-not-registered"))

    with _registered_sync("unit:known", "unit_scope"):
        validate_extra_assertions(_make_extra_case("unit:known"))
        assert "unit:known" in known_extra_assertion_keys()
        with pytest.raises(ValueError):
            register_sync_extra_assertion("unit:known", "unit_scope", lambda driver, case: None)


def test_bigquery_streaming_deviation_avoids_emulator_reopen_paths() -> None:
    """Streaming contract honors supports_stream_reopen_after_partial_iteration=False and emulator_retries."""
    driver = _FakeStreamingDriver()
    case = DriverCase(
        id="bigquery-sync",
        fixture_name="contract_bigquery_driver",
        adapter="bigquery",
        dialect="bigquery",
        mode="sync",
        supports_native_row_streaming=True,
        streaming_row_count=60,
        supports_stream_reopen_after_partial_iteration=False,
        stream_chunk_policy="advisory",
        invalid_sql_error_policy="emulator_retries",
    )
    assert_sync_streaming_contract(driver, case)
    assert driver.streamed_statements == [DEFAULT_CONTRACT_TABLE.select_ordered_sql]


@pytest.mark.parametrize("case_id", _POOLING_CASES)
def test_pooling_case_declares_factory(case_id: str) -> None:
    """Every pooling contract case provides a config_factory_fixture."""
    case = get_driver_case(case_id)
    assert case.supports_pooling
    assert case.config_factory_fixture is not None


@pytest.mark.parametrize("case_id", _CONNECTION_HOOK_CASES)
def test_connection_hook_case_declares_factory(case_id: str) -> None:
    """Every connection-hook contract case provides a config_factory_fixture."""
    case = get_driver_case(case_id)
    assert case.supports_connection_hook
    assert case.config_factory_fixture is not None


def test_lifecycle_flags_require_config_factory() -> None:
    """No DriverCase declares a config-factory-driven feature without a config_factory_fixture."""
    for case in DRIVER_CASES:
        needs_factory = (
            case.supports_pooling
            or case.supports_connection_hook
            or case.supports_lowercase_columns
            or case.supports_uuid_feature
            or case.supports_custom_json_serializer
            or case.supports_custom_type_adapters
        )
        if needs_factory:
            assert case.config_factory_fixture is not None, (
                f"{case.id} declares a config-factory feature without a config_factory_fixture"
            )


def test_session_contexts_forward_exception_info_to_release() -> None:
    """Every adapter session context forwards its exception triple to release_connection."""
    offenders: list[str] = []
    for module_name, context_name in _SESSION_CONTEXTS:
        try:
            context_class = getattr(import_module(module_name), context_name)
        except (ImportError, OSError):
            continue
        recorded: list[dict[str, Any]] = []
        context = context_class(
            acquire_connection=lambda: object(),
            release_connection=lambda _conn, **kwargs: recorded.append(kwargs),
            statement_config=SQLSpecStatementConfig(),
            driver_features={},
            prepare_driver=lambda driver: driver,
        )
        with contextlib.suppress(RuntimeError), context:
            raise RuntimeError
        if not recorded or recorded[0].get("exc_type") is not RuntimeError:
            offenders.append(f"{module_name}.{context_name}")

    assert offenders == []


@pytest.mark.repo_meta
def test_detach_contract_covers_every_session_context() -> None:
    """Every adapter SessionContext class across all 27 adapters is registered in _DETACH_SESSION_CONTEXTS."""
    adapters_root = Path(sqlspec.adapters.__file__).resolve().parent
    candidate_modules = [
        (f"sqlspec.adapters.{pkg.name}._typing", adapters_root / pkg.name / "_typing.py")
        for pkg in pkgutil.iter_modules(sqlspec.adapters.__path__)
        if (adapters_root / pkg.name / "_typing.py").is_file()
    ]
    discovered = {
        pair
        for mod_name, mod_path in candidate_modules
        for pair in _discover_module_session_contexts(mod_name, mod_path)
    }
    registered = {(module_name, context_name) for module_name, context_name, _ in _DETACH_SESSION_CONTEXTS}

    assert len(registered) == 34
    assert discovered == registered


@pytest.mark.parametrize(("module_name", "context_name"), _SYNC_DETACH_SESSION_CONTEXTS)
@pytest.mark.parametrize("body_raises", [False, True], ids=["clean-exit", "body-exception"])
def test_sync_session_context_detaches_driver_after_release(
    module_name: str, context_name: str, body_raises: bool
) -> None:
    """Sync adapter session contexts release the live connection first and detach the driver on exit."""
    context_class = _load_context_class(module_name, context_name)
    stub_conn = _make_stub_connection(is_async=False)
    release_events: list[tuple[bool, bool, Any]] = []
    holder: list[Any] = []

    def release_connection(conn: Any, **kwargs: Any) -> None:
        assert conn is not _CLOSED_CONNECTION
        drv = holder[0]
        release_events.append((conn is stub_conn, drv.connection is stub_conn, kwargs.get("exc_type")))

    context = context_class(
        acquire_connection=lambda: stub_conn,
        release_connection=release_connection,
        statement_config=SQLSpecStatementConfig(),
        driver_features={},
        prepare_driver=lambda driver: driver,
    )
    if body_raises:
        with pytest.raises(_SessionBodyError), context as driver:
            holder.append(driver)
            assert driver.connection is stub_conn
            raise _SessionBodyError
    else:
        with context as driver:
            holder.append(driver)
            assert driver.connection is stub_conn

    assert release_events == [(True, True, _SessionBodyError if body_raises else None)]
    assert driver.connection is _CLOSED_CONNECTION
    with pytest.raises(ImproperConfigurationError, match="already closed"):
        driver.execute("SELECT 1")


@pytest.mark.anyio
@pytest.mark.parametrize(("module_name", "context_name"), _ASYNC_DETACH_SESSION_CONTEXTS)
@pytest.mark.parametrize("body_raises", [False, True], ids=["clean-exit", "body-exception"])
async def test_async_session_context_detaches_driver_after_release(
    module_name: str, context_name: str, body_raises: bool
) -> None:
    """Async adapter session contexts release the live connection first and detach the driver on exit."""
    context_class = _load_context_class(module_name, context_name)
    stub_conn = _make_stub_connection(is_async=True)
    release_events: list[tuple[bool, bool, Any]] = []
    holder: list[Any] = []

    async def acquire_connection() -> Any:
        return stub_conn

    async def release_connection(conn: Any, **kwargs: Any) -> None:
        assert conn is not _CLOSED_CONNECTION
        drv = holder[0]
        release_events.append((conn is stub_conn, drv.connection is stub_conn, kwargs.get("exc_type")))

    context = context_class(
        acquire_connection=acquire_connection,
        release_connection=release_connection,
        statement_config=SQLSpecStatementConfig(),
        driver_features={},
        prepare_driver=lambda driver: driver,
    )
    driver: Any = None
    if body_raises:
        with pytest.raises(_SessionBodyError):
            async with context as driver:
                holder.append(driver)
                assert driver.connection is stub_conn
                raise _SessionBodyError
    else:
        async with context as driver:
            holder.append(driver)
            assert driver.connection is stub_conn

    assert release_events == [(True, True, _SessionBodyError if body_raises else None)]
    assert driver.connection is _CLOSED_CONNECTION
    with pytest.raises(ImproperConfigurationError, match="already closed"):
        await driver.execute("SELECT 1")


@pytest.mark.parametrize(("module_name", "context_name"), _SYNC_ENTER_FAILURE_CONTEXTS)
def test_sync_session_context_enter_failure_detaches_driver(module_name: str, context_name: str) -> None:
    """Sync session contexts with guarded __enter__ setup release first and detach constructed drivers on failure."""
    context_class = _load_context_class(module_name, context_name)
    stub_conn = _make_stub_connection(is_async=False)
    release_events: list[tuple[bool, bool, Any]] = []
    holder: list[Any] = []

    def prepare_driver(driver: Any) -> Any:
        holder.append(driver)
        raise _SessionBodyError

    def release_connection(conn: Any, **kwargs: Any) -> None:
        assert conn is not _CLOSED_CONNECTION
        drv = holder[0]
        release_events.append((conn is stub_conn, drv.connection is stub_conn, kwargs.get("exc_type")))

    context = context_class(
        acquire_connection=lambda: stub_conn,
        release_connection=release_connection,
        statement_config=SQLSpecStatementConfig(),
        driver_features={},
        prepare_driver=prepare_driver,
    )
    with pytest.raises(_SessionBodyError), context:
        pytest.fail("prepare_driver failure must abort __enter__")

    assert release_events == [(True, True, _SessionBodyError)]
    assert holder[0].connection is _CLOSED_CONNECTION


@pytest.mark.anyio
@pytest.mark.parametrize(("module_name", "context_name"), _ASYNC_ENTER_FAILURE_CONTEXTS)
async def test_async_session_context_enter_failure_detaches_driver(module_name: str, context_name: str) -> None:
    """Async session contexts with guarded __aenter__ setup release first and detach constructed drivers on failure."""
    context_class = _load_context_class(module_name, context_name)
    stub_conn = _make_stub_connection(is_async=True)
    release_events: list[tuple[bool, bool, Any]] = []
    holder: list[Any] = []

    async def acquire_connection() -> Any:
        return stub_conn

    def prepare_driver(driver: Any) -> Any:
        holder.append(driver)
        raise _SessionBodyError

    async def release_connection(conn: Any, **kwargs: Any) -> None:
        assert conn is not _CLOSED_CONNECTION
        drv = holder[0]
        release_events.append((conn is stub_conn, drv.connection is stub_conn, kwargs.get("exc_type")))

    context = context_class(
        acquire_connection=acquire_connection,
        release_connection=release_connection,
        statement_config=SQLSpecStatementConfig(),
        driver_features={},
        prepare_driver=prepare_driver,
    )
    with pytest.raises(_SessionBodyError):
        async with context:
            pytest.fail("prepare_driver failure must abort __aenter__")

    assert release_events == [(True, True, _SessionBodyError)]
    assert holder[0].connection is _CLOSED_CONNECTION
