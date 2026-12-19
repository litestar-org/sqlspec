"""Cross-adapter driver behavior contracts: parameter styles, script binding, storage shards, and ADK matching."""

import importlib
import importlib.util
import inspect
import operator
import re
import sqlite3
from contextlib import contextmanager, nullcontext
from datetime import UTC, datetime
from enum import StrEnum
from inspect import isawaitable
from pathlib import Path
from typing import Any, cast
from unittest.mock import MagicMock, patch
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from sqlspec import SQL
from sqlspec.adapters.adbc import AdbcConfig
from sqlspec.adapters.aiosqlite import AiosqliteConfig
from sqlspec.adapters.duckdb import DuckDBConfig
from sqlspec.adapters.sqlite import SqliteConfig
from sqlspec.adapters.sqlite.driver import SqliteDriver
from sqlspec.core import ParameterStyle, ParameterStyleConfig, SQLResult, StatementConfig
from sqlspec.driver import AsyncDriverAdapterBase, ExecutionResult
from sqlspec.exceptions import SQLSpecError
from sqlspec.extensions.adk import StoredMemory
from tests.conftest import requires_interpreted
from tests.unit.adapters._contracts._registry import load_adapter_attr, load_adapter_module

__all__ = ()

_PARAMETER_ADAPTER_CONFIGS = [
    {
        "name": "SQLite",
        "parameter_style": ParameterStyle.QMARK,
        "dialect": "sqlite",
        "example_queries": {
            "select": "SELECT * FROM users WHERE id = ?",
            "insert": "INSERT INTO users (name) VALUES (?)",
            "update": "UPDATE users SET name = ? WHERE id = ?",
            "delete": "DELETE FROM users WHERE id = ?",
        },
    },
    {
        "name": "PostgreSQL",
        "parameter_style": ParameterStyle.NUMERIC,
        "dialect": "postgres",
        "example_queries": {
            "select": "SELECT * FROM users WHERE id = $1",
            "insert": "INSERT INTO users (name) VALUES ($1)",
            "update": "UPDATE users SET name = $1 WHERE id = $2",
            "delete": "DELETE FROM users WHERE id = $1",
        },
    },
    {
        "name": "MySQL",
        "parameter_style": ParameterStyle.QMARK,
        "execution_style": ParameterStyle.POSITIONAL_PYFORMAT,
        "dialect": "mysql",
        "example_queries": {
            "select": "SELECT * FROM users WHERE id = ?",
            "insert": "INSERT INTO users (name) VALUES (?)",
            "update": "UPDATE users SET name = ? WHERE id = ?",
            "delete": "DELETE FROM users WHERE id = ?",
        },
    },
]

_SHARD_CAPABILITIES = {
    "arrow_import_enabled": True,
    "arrow_export_enabled": True,
    "parquet_import_enabled": True,
    "parquet_export_enabled": True,
    "partition_strategies": [],
}

_SHARD_DRIVERS: tuple[tuple[str, str], ...] = (
    ("spanner", "SpannerSyncDriver"),
    ("spanner", "SpannerAsyncDriver"),
    ("sybase", "SybaseDriver"),
    ("sqlanywhere", "SqlanywhereDriver"),
    ("teradata", "TeradataDriver"),
    ("pymssql", "PymssqlDriver"),
    ("oracledb", "OracleSyncDriver"),
    ("oracledb", "OracleAsyncDriver"),
)

_SCRIPT_VALUE_V = "it's a\\b"
_SCRIPT_SQL = "CREATE TABLE t(v TEXT); INSERT INTO t VALUES (:v); INSERT INTO t VALUES (:w)"
_SCRIPT_DRIVERS: tuple[tuple[str, str], ...] = (
    ("databricks", "DatabricksDriver"),
    ("db2", "Db2SyncDriver"),
    ("pymssql", "PymssqlDriver"),
    ("sybase", "SybaseDriver"),
    ("sqlanywhere", "SqlanywhereDriver"),
    ("teradata", "TeradataDriver"),
    ("snowflake", "SnowflakeDriver"),
    ("oracledb", "OracleSyncDriver"),
)

_MSSQL_EXACT = "col = ? AND col = ? COLLATE Latin1_General_100_BIN2"
_PYMSSQL_EXACT = "col = %s AND col = %s COLLATE Latin1_General_100_BIN2"
_SYBASE_EXACT = "col = %s AND CONVERT(VARBINARY(512), col) = CONVERT(VARBINARY(512), CONVERT(VARCHAR(128), %s))"
_SQLANYWHERE_EXACT = "col = ? AND CAST(col AS BINARY(512)) = CAST(CAST(? AS VARCHAR(128)) AS BINARY(512))"
_TERADATA_EXACT = "col = ? AND col (CASESPECIFIC) = ?"

_ADK_EXACT_STORES = [
    pytest.param(
        "mssql_python",
        "MssqlPythonConfig",
        "MssqlPythonADKStore",
        "MssqlPythonADKMemoryStore",
        _MSSQL_EXACT,
        id="mssql_python",
    ),
    pytest.param("pymssql", "PymssqlConfig", "PymssqlADKStore", "PymssqlADKMemoryStore", _PYMSSQL_EXACT, id="pymssql"),
    pytest.param("sybase", "SybaseConfig", "SybaseADKStore", "SybaseADKMemoryStore", _SYBASE_EXACT, id="sybase"),
    pytest.param(
        "sqlanywhere",
        "SqlanywhereConfig",
        "SqlanywhereADKStore",
        "SqlanywhereADKMemoryStore",
        _SQLANYWHERE_EXACT,
        id="sqlanywhere",
    ),
    pytest.param(
        "teradata", "TeradataConfig", "TeradataADKStore", "TeradataADKMemoryStore", _TERADATA_EXACT, id="teradata"
    ),
]


class _Status(StrEnum):
    ACTIVE = "active"


@pytest.fixture(params=_PARAMETER_ADAPTER_CONFIGS, ids=operator.itemgetter("name"))
def adapter_param_config(request: pytest.FixtureRequest) -> dict[str, Any]:
    return cast("dict[str, Any]", request.param)


@pytest.fixture
def statement_config_for_adapter(adapter_param_config: dict[str, Any]) -> StatementConfig:
    parse_style = adapter_param_config["parameter_style"]
    exec_style = adapter_param_config.get("execution_style", parse_style)
    return StatementConfig(
        dialect=adapter_param_config["dialect"],
        enable_caching=False,
        parameter_config=ParameterStyleConfig(
            default_parameter_style=parse_style,
            supported_parameter_styles={parse_style},
            default_execution_parameter_style=exec_style,
            supported_execution_parameter_styles={exec_style},
        ),
    )


def test_adapter_parameter_style_and_compilation(
    adapter_param_config: dict[str, Any], statement_config_for_adapter: StatementConfig
) -> None:
    """StatementConfig preserves parse/execution parameter styles and detects row-returning queries."""
    config = statement_config_for_adapter
    assert config.parameter_config.default_parameter_style == adapter_param_config["parameter_style"]
    assert adapter_param_config["parameter_style"] in config.parameter_config.supported_parameter_styles

    queries = adapter_param_config["example_queries"]
    select_stmt = SQL(queries["select"], 1, statement_config=config)
    assert select_stmt.returns_rows() is True
    compiled_sql, compiled_params = select_stmt.compile()
    assert isinstance(compiled_sql, str)
    assert len(compiled_sql) > 0
    assert compiled_params is not None

    for key, args in (("insert", ("test",)), ("update", ("new_name", 1)), ("delete", (1,))):
        stmt = SQL(queries[key], *args, statement_config=config)
        assert stmt.returns_rows() is False
        c_sql, _ = stmt.compile()
        assert key.upper() in c_sql.upper()


@pytest.mark.parametrize("parameter_count", [0, 1, 3, 5])
def test_adapter_parameter_count_handling(
    adapter_param_config: dict[str, Any], statement_config_for_adapter: StatementConfig, parameter_count: int
) -> None:
    """Compilation binds 0, 1, 3, and 5 parameters uniformly across QMARK, NUMERIC, and PYFORMAT styles."""
    config = statement_config_for_adapter
    if adapter_param_config["parameter_style"] == ParameterStyle.QMARK:
        placeholders = ", ".join(["?"] * parameter_count)
    elif adapter_param_config["parameter_style"] == ParameterStyle.NUMERIC:
        placeholders = ", ".join([f"${i + 1}" for i in range(parameter_count)])
    else:
        placeholders = ", ".join(["%s"] * parameter_count)

    if parameter_count == 0:
        statement = SQL("SELECT * FROM users", statement_config=config)
    else:
        statement = SQL(
            f"SELECT * FROM users WHERE id IN ({placeholders})",
            *tuple(range(1, parameter_count + 1)),
            statement_config=config,
        )
    compiled_sql, compiled_params = statement.compile()
    assert isinstance(compiled_sql, str)
    if parameter_count == 0:
        assert compiled_params is None or len(compiled_params) == 0
    else:
        assert compiled_params is not None
        assert len(compiled_params) == parameter_count


@pytest.mark.parametrize("script_statements", [1, 2, 5])
def test_adapter_script_execution_counts(statement_config_for_adapter: StatementConfig, script_statements: int) -> None:
    """Script splitting preserves the exact count of non-empty SQL statements."""
    config = statement_config_for_adapter
    script = "; ".join([f"INSERT INTO users (name) VALUES ('user_{i}')" for i in range(script_statements)]) + ";"
    assert SQL(script, statement_config=config).as_script().is_script is True

    connection = sqlite3.connect(":memory:")
    try:
        sqlite_config = StatementConfig(
            enable_caching=False, parameter_config=ParameterStyleConfig(default_parameter_style=ParameterStyle.QMARK)
        )
        driver = SqliteDriver(connection, sqlite_config)
        split_statements = driver.split_script_statements(script, sqlite_config, strip_trailing_semicolon=True)
    finally:
        connection.close()
    assert len([stmt for stmt in split_statements if stmt.strip()]) == script_statements


def test_sqlite_driver_real_execution_transactions_results_and_errors() -> None:
    """Real SQLite connection verifies execute, execute_many, execute_script, transactions, errors, and ExecutionResult."""
    connection = sqlite3.connect(":memory:")
    simple_config = StatementConfig(
        dialect="sqlite",
        enable_caching=False,
        parameter_config=ParameterStyleConfig(
            default_parameter_style=ParameterStyle.QMARK, supported_parameter_styles={ParameterStyle.QMARK}
        ),
    )
    driver = SqliteDriver(connection, simple_config)
    try:
        connection.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT UNIQUE)")
        connection.execute("INSERT INTO users (name) VALUES ('test_user')")
        connection.commit()

        with driver.with_cursor(connection) as cursor:
            assert hasattr(cursor, "execute")
            assert hasattr(cursor, "fetchall")

        result = driver.execute("SELECT * FROM users WHERE name = ?", "test_user")
        assert isinstance(result, SQLResult)
        assert result.operation_type == "SELECT"
        assert result.get_data()[0]["name"] == "test_user"

        ins = driver.execute("INSERT INTO users (name) VALUES (?)", "new_user")
        assert ins.operation_type == "INSERT"
        assert ins.rows_affected == 1

        many = driver.execute_many("INSERT INTO users (name) VALUES (?)", [["user1"], ["user2"], ["user3"]])
        assert many.rows_affected == 3

        script_res = driver.execute_script(
            "UPDATE users SET name = 'updated_' || name WHERE id > 1; DELETE FROM users WHERE name = 'test_user';"
        )
        assert script_res.operation_type == "SCRIPT"
        assert script_res.total_statements == 2

        driver.begin()
        driver.execute("INSERT INTO users (name) VALUES (?)", "transaction_test")
        driver.commit()
        assert (
            driver.execute("SELECT COUNT(*) as count FROM users WHERE name = ?", "transaction_test").get_data()[0][
                "count"
            ]
            == 1
        )

        driver.begin()
        driver.execute("INSERT INTO users (name) VALUES (?)", "rollback_test")
        driver.rollback()
        assert (
            driver.execute("SELECT COUNT(*) as count FROM users WHERE name = ?", "rollback_test").get_data()[0]["count"]
            == 0
        )

        with pytest.raises(SQLSpecError):
            driver.execute("INVALID SQL SYNTAX")
        with pytest.raises(SQLSpecError):
            driver.execute("INSERT INTO users (name) VALUES (?)", "transaction_test")

        select_exec = driver.create_execution_result(
            cursor_result="mock",
            selected_data=[(1, "test")],
            column_names=["id", "name"],
            data_row_count=1,
            is_select_result=True,
            row_format="tuple",
        )
        assert isinstance(select_exec, ExecutionResult)
        built = driver.build_statement_result(SQL("SELECT * FROM users", statement_config=simple_config), select_exec)
        assert built.get_data() == [{"id": 1, "name": "test"}]

        script_exec = driver.create_execution_result(
            cursor_result="mock", statement_count=1, successful_statements=1, is_script_result=True
        )
        built_script = driver.build_statement_result(
            SQL("INSERT INTO users VALUES (1, 'test');", statement_config=simple_config, is_script=True), script_exec
        )
        assert built_script.operation_type == "SCRIPT"
        assert built_script.total_statements == 1
    finally:
        connection.close()


def _make_memory(text: str, event_id: str) -> StoredMemory:
    now = datetime.now(UTC)
    return StoredMemory(
        id=str(uuid4()),
        session_id="s1",
        app_name="app",
        user_id="u1",
        scope="user",
        event_id=event_id,
        author="user",
        timestamp=now,
        content_json={"text": text},
        content_text=text,
        metadata_json=None,
        inserted_at=now,
        embedding=None,
    )


def _embedded_memory_store(engine: str, tmp_path: Path) -> tuple[Any, Any]:
    if engine == "sqlite":
        from sqlspec.adapters.sqlite.adk import SqliteADKMemoryStore

        cfg: Any = SqliteConfig(connection_config={"database": str(tmp_path / "memory.db")})
        return cfg, SqliteADKMemoryStore(cfg)
    if engine == "aiosqlite":
        from sqlspec.adapters.aiosqlite.adk import AiosqliteADKMemoryStore

        cfg = AiosqliteConfig(connection_config={"database": str(tmp_path / "memory.db")})
        return cfg, AiosqliteADKMemoryStore(cfg)
    if engine == "duckdb":
        from sqlspec.adapters.duckdb.adk import DuckDBADKMemoryStore

        cfg = DuckDBConfig(connection_config={"database": str(tmp_path / "memory.duckdb")})
        return cfg, DuckDBADKMemoryStore(cfg)
    if importlib.util.find_spec("adbc_driver_sqlite") is None:
        pytest.skip("adbc_driver_sqlite is not installed")
    from sqlspec.adapters.adbc.adk import AdbcADKMemoryStore

    cfg = AdbcConfig(connection_config={"driver_name": "adbc_driver_sqlite", "uri": str(tmp_path / "memory.db")})
    return cfg, AdbcADKMemoryStore(cfg)


async def _await_if_needed(result: Any) -> Any:
    return await result if isawaitable(result) else result


@pytest.mark.anyio
@pytest.mark.parametrize("engine", ["sqlite", "aiosqlite", "duckdb", "adbc_sqlite"])
@pytest.mark.parametrize(("query", "expected"), [("100%", ["evt-pct"]), ("a_b", ["evt-us"]), ("!", ["evt-bang"])])
async def test_adk_memory_search_matches_wildcards_literally(
    engine: str, query: str, expected: list[str], tmp_path: Path
) -> None:
    """Simple ADK memory search matches %, _, and ! literally on embedded engines."""
    config, store = _embedded_memory_store(engine, tmp_path)
    try:
        await _await_if_needed(store.create_tables())
        await _await_if_needed(
            store.insert_memory_entries([
                _make_memory("100% done", "evt-pct"),
                _make_memory("100 percent done", "evt-plain"),
                _make_memory("a_b value", "evt-us"),
                _make_memory("axb value", "evt-x"),
                _make_memory("wow! value", "evt-bang"),
            ])
        )
        results = await _await_if_needed(store.search_entries(query=query, app_name="app", user_id="u1"))
        assert sorted(row["event_id"] for row in results) == expected
    finally:
        await _await_if_needed(config.close_pool())


@pytest.mark.parametrize(
    ("driver_name", "uri", "query", "expected_clause", "expected_param"),
    [
        ("snowflake", "snowflake://test", " 100%_!x ", "content_text ILIKE ? ESCAPE '!'", "%100!%!_!!x%"),
        ("bigquery", "bigquery://project/dataset", "100%_\\x", "content_text LIKE ?", "%100\\%\\_\\\\x%"),
    ],
)
def test_adbc_memory_search_escapes_wildcards_per_dialect(
    monkeypatch: pytest.MonkeyPatch, driver_name: str, uri: str, query: str, expected_clause: str, expected_param: str
) -> None:
    """ADBC memory search uses dialect-appropriate LIKE escaping for Snowflake and BigQuery."""
    from sqlspec.adapters.adbc.adk import AdbcADKMemoryStore

    config = AdbcConfig(connection_config={"driver_name": driver_name, "uri": uri})
    store = AdbcADKMemoryStore(config)
    executed: list[tuple[str, tuple[Any, ...]]] = []
    cursor = MagicMock()
    cursor.fetchall.return_value = []
    cursor.execute.side_effect = lambda sql, params: executed.append((sql, params))
    conn = MagicMock()
    conn.cursor.return_value = cursor

    @contextmanager
    def _fake_connection(_self: Any, *_args: Any, **_kwargs: Any) -> Any:
        yield conn

    monkeypatch.setattr(AdbcConfig, "provide_connection", _fake_connection)
    store.search_entries(query=query, app_name="app", user_id="u1", limit=5)

    sql, params = executed[-1]
    assert expected_clause in sql
    if driver_name == "bigquery":
        assert "ESCAPE" not in sql
    assert params[-2:] == (expected_param, 5)


@pytest.fixture
def shard_dir(tmp_path: Path) -> Path:
    pq.write_table(pa.table({"id": [1, 2]}), tmp_path / "a.parquet")
    pq.write_table(pa.table({"id": [3, 4]}), tmp_path / "b.parquet")
    return tmp_path


@pytest.mark.anyio
@pytest.mark.parametrize(("adapter_name", "class_name"), _SHARD_DRIVERS, ids=[name for _, name in _SHARD_DRIVERS])
@pytest.mark.parametrize("shape", ["glob", "list", "directory", "single"])
async def test_load_from_storage_loads_every_shard(
    adapter_name: str, class_name: str, shape: str, shard_dir: Path
) -> None:
    """load_from_storage loads every shard of a multi-file source across adapters overriding it."""
    driver_cls = load_adapter_attr(adapter_name, "driver", class_name)
    sources: dict[str, Any] = {
        "glob": str(shard_dir / "*.parquet"),
        "list": [str(shard_dir / "a.parquet"), str(shard_dir / "b.parquet")],
        "directory": f"{shard_dir}/",
        "single": str(shard_dir / "a.parquet"),
    }
    loaded: list[int] = []
    driver = driver_cls(connection=MagicMock(), driver_features={"storage_capabilities": _SHARD_CAPABILITIES})

    async def fake_async_load(self: Any, table: str, data: Any, **_: Any) -> Any:
        loaded.append(data.num_rows)
        return MagicMock(telemetry={})

    def fake_sync_load(self: Any, table: str, data: Any, **_: Any) -> Any:
        loaded.append(data.num_rows)
        return MagicMock(telemetry={})

    fake_load: Any = fake_async_load if isinstance(driver, AsyncDriverAdapterBase) else fake_sync_load
    with patch.object(driver_cls, "load_from_arrow", fake_load):
        result = driver.load_from_storage("t", sources[shape], file_format="parquet")
        if isawaitable(result):
            await result

    assert sorted(loaded) == ([2] if shape == "single" else [2, 2])


def _script_config(kind: str, tmp_path: Path) -> Any:
    database = str(tmp_path / f"{kind}.db")
    if kind == "sqlite":
        return SqliteConfig(connection_config={"database": database})
    if kind == "aiosqlite":
        return AiosqliteConfig(connection_config={"database": database})
    if kind == "duckdb":
        return DuckDBConfig(connection_config={"database": database})
    return AdbcConfig(connection_config={"driver_name": "adbc_driver_sqlite", "uri": database})


@requires_interpreted
@pytest.mark.anyio
@pytest.mark.parametrize("kind", ["sqlite", "aiosqlite", "duckdb", "adbc-sqlite"])
async def test_script_parameters_bind_per_statement(kind: str, tmp_path: Path) -> None:
    """Embedded adapters bind named script parameters per statement including escaped characters and StrEnum."""
    config = _script_config(kind, tmp_path)
    try:
        if kind == "aiosqlite":
            async with config.provide_session() as session:
                await session.execute_script(_SCRIPT_SQL, v=_SCRIPT_VALUE_V, w=_Status.ACTIVE)
                rows = (await session.execute("SELECT v FROM t ORDER BY rowid")).get_data()
        else:
            with config.provide_session() as session:
                session.execute_script(_SCRIPT_SQL, v=_SCRIPT_VALUE_V, w=_Status.ACTIVE)
                rows = session.execute("SELECT v FROM t ORDER BY rowid").get_data()
    finally:
        res = config.close_pool()
        if inspect.isawaitable(res):
            await res

    assert [row["v"] for row in rows] == [_SCRIPT_VALUE_V, "active"]


def _script_driver(adapter: str, class_name: str) -> tuple[Any, Any]:
    driver_cls = load_adapter_attr(adapter, "driver", class_name)
    core_module = load_adapter_module(adapter, "core")
    config = core_module.default_statement_config
    return driver_cls(MagicMock(), statement_config=config), config


def _recording_cursor() -> MagicMock:
    cursor = MagicMock()
    cursor.description = None
    cursor.rowcount = 1
    return cursor


def _executed_parameters(cursor: MagicMock) -> list[Any]:
    executed: list[Any] = []
    for call in cursor.execute.call_args_list:
        params = call.args[1] if len(call.args) > 1 else call.kwargs.get("parameters")
        if isinstance(params, dict):
            params = list(params.values())
        executed.append(tuple(params) if isinstance(params, (list, tuple)) else params)
    return executed


@requires_interpreted
@pytest.mark.parametrize(("adapter", "class_name"), _SCRIPT_DRIVERS, ids=[name for name, _ in _SCRIPT_DRIVERS])
def test_script_positional_parameters_slice_by_scanner(adapter: str, class_name: str) -> None:
    """Script positional parameter slicing skips placeholders inside string literals."""
    driver, config = _script_driver(adapter, class_name)
    cursor = _recording_cursor()
    statement = SQL(
        "INSERT INTO t VALUES ('?', ?); INSERT INTO t VALUES (?)", (1, 2), statement_config=config
    ).as_script()

    driver.dispatch_execute_script(cursor, statement)
    assert _executed_parameters(cursor) == [(1,), (2,)]


@requires_interpreted
@pytest.mark.parametrize(
    ("adapter", "class_name"),
    [
        ("databricks", "DatabricksDriver"),
        ("db2", "Db2SyncDriver"),
        ("oracledb", "OracleSyncDriver"),
        ("snowflake", "SnowflakeDriver"),
    ],
    ids=["databricks", "db2", "oracledb", "snowflake"],
)
def test_script_inlines_non_dml_pieces(adapter: str, class_name: str) -> None:
    """Non-DML script pieces inline parameters while keeping DML pieces bound."""
    driver, config = _script_driver(adapter, class_name)
    cursor = _recording_cursor()
    statement = SQL("SET x = :s; INSERT INTO t VALUES (:v)", statement_config=config, s="APP", v=1).as_script()

    driver.dispatch_execute_script(cursor, statement)

    first, second = cursor.execute.call_args_list
    assert "'APP'" in first.args[0]
    assert not (first.args[1:] and first.args[1])
    assert second.args[1] in ((1,), [1], {"v": 1}, {"1": 1})


@requires_interpreted
def test_bigquery_and_spanner_script_parameter_binding(monkeypatch: pytest.MonkeyPatch) -> None:
    """BigQuery binds/inlines script job parameters and Spanner binds DML while batching DDL."""
    bq_driver, _ = _script_driver("bigquery", "BigQueryDriver")
    captured = MagicMock()
    job = MagicMock()
    job.num_dml_affected_rows = 0
    captured.return_value = job
    monkeypatch.setattr(
        type(bq_driver), "_run_query_job", lambda self, cursor, sql, parameters: captured(cursor, sql, parameters)
    )
    bq_stmt = SQL(
        "INSERT INTO d.t VALUES (@a); SELECT @a", statement_config=bq_driver.statement_config, a="x'y"
    ).as_script()
    bq_driver.dispatch_execute_script(MagicMock(), bq_stmt)
    _, sql_dml, params_dml = captured.call_args.args
    assert "x'y" not in sql_dml
    assert params_dml

    bq_ddl_stmt = SQL(
        "CREATE TABLE d.t (c STRING DEFAULT @a); INSERT INTO d.t VALUES (@a)",
        statement_config=bq_driver.statement_config,
        a="x'y",
    ).as_script()
    bq_driver.dispatch_execute_script(MagicMock(), bq_ddl_stmt)
    _, sql_ddl, params_ddl = captured.call_args.args
    assert "'x\\'y'" in sql_ddl
    assert not params_ddl

    spanner_driver_mod = importlib.import_module("sqlspec.adapters.spanner.driver")
    spanner_driver, spanner_config = _script_driver("spanner", "SpannerSyncDriver")
    ddl_batches: list[list[str]] = []
    monkeypatch.setattr(spanner_driver_mod, "supports_write", lambda _cursor: True)
    monkeypatch.setattr(
        spanner_driver_mod,
        "execute_ddl_sync",
        lambda _database, statements, timeout=None: ddl_batches.append(statements),
    )
    monkeypatch.setattr(type(spanner_driver), "_commit_before_ddl", lambda self: None)
    monkeypatch.setattr(type(spanner_driver), "_resolve_database", lambda self: None)
    sp_cursor = MagicMock()
    sp_stmt = SQL(
        "INSERT INTO t (v) VALUES (@v); CREATE TABLE u (c STRING(10) DEFAULT ('x'))",
        statement_config=spanner_config,
        v="a'b",
    ).as_script()
    spanner_driver.dispatch_execute_script(sp_cursor, sp_stmt)
    update_call = sp_cursor.execute_update.call_args
    assert "a'b" not in update_call.args[0]
    assert update_call.kwargs["params"] == {"v": "a'b"}
    assert len(ddl_batches) == 1


def _adk_recording_config(config_cls: type) -> tuple[Any, Any]:
    config = MagicMock(spec=config_cls)
    config.extension_config = {"adk": {"enable_memory": True}}
    connection = MagicMock()
    cursor = connection.cursor.return_value
    cursor.fetchone.return_value = None
    cursor.fetchall.return_value = []
    cursor.rowcount = 0
    config.provide_connection.side_effect = lambda *a, **k: nullcontext(connection)
    config.provide_replica_connection = config.provide_connection
    return config, cursor


def _adk_statements(cursor: Any) -> list[tuple[str, tuple[Any, ...]]]:
    calls = list(cursor.execute.call_args_list) + list(cursor.executemany.call_args_list)
    return [(" ".join(call.args[0].split()), tuple(call.args[1]) if len(call.args) > 1 else ()) for call in calls]


@pytest.mark.parametrize(("adapter_name", "config_name", "store_name", "memory_name", "template"), _ADK_EXACT_STORES)
def test_adk_exact_key_matching_queries(
    adapter_name: str, config_name: str, store_name: str, memory_name: str, template: str
) -> None:
    """Case-insensitive engines apply binary/case-specific exact key predicates in ADK session and memory SQL."""
    pytest.importorskip("google.adk")
    config_cls = load_adapter_attr(adapter_name, None, config_name)
    store_cls = load_adapter_attr(adapter_name, "adk", store_name)
    memory_cls = load_adapter_attr(adapter_name, "adk", memory_name)

    cfg1, cur1 = _adk_recording_config(config_cls)
    store_cls(cfg1).get_session("app", "alice", "s1")
    get_sql, get_params = next(item for item in _adk_statements(cur1) if item[0].startswith("SELECT"))
    for column in ("app_name", "user_id", "id"):
        assert template.replace("col", column) in get_sql
    assert get_params == ("app", "app", "alice", "alice", "s1", "s1")

    cfg2, cur2 = _adk_recording_config(config_cls)
    store_cls(cfg2).delete_session("app", "alice", "s1")
    stmts2 = _adk_statements(cur2)
    events_sql, events_params = next(
        item for item in stmts2 if item[0].startswith("DELETE") and "session_id" in item[0]
    )
    session_sql, session_params = next(
        item for item in stmts2 if item[0].startswith("DELETE") and "session_id" not in item[0]
    )
    for column in ("app_name", "user_id", "session_id"):
        assert template.replace("col", column) in events_sql
    for column in ("app_name", "user_id", "id"):
        assert template.replace("col", column) in session_sql
    assert events_params == session_params == ("app", "app", "alice", "alice", "s1", "s1")

    cfg3, cur3 = _adk_recording_config(config_cls)
    memory = memory_cls(cfg3)
    memory.search_entries("latte", "app", "alice", scope_filter="user")
    memory.delete_entries_by_session("s1", "app", "alice")
    stmts3 = _adk_statements(cur3)
    search_sql, search_params = next(item for item in stmts3 if item[0].startswith("SELECT"))
    delete_sql, delete_params = next(item for item in stmts3 if item[0].startswith("DELETE"))
    for column in ("app_name", "user_id"):
        assert template.replace("col", column) in search_sql
    for column in ("session_id", "app_name", "user_id"):
        assert template.replace("col", column) in delete_sql
    assert ("app", "app", "alice", "alice") == tuple(p for p in search_params if p in {"app", "alice"})
    assert delete_params == ("s1", "s1", "app", "app", "alice", "alice")


@pytest.mark.parametrize(
    ("adapter_name", "config_name", "store_name", "memory_name", "marker"),
    [
        pytest.param(
            "mssql_python",
            "MssqlPythonConfig",
            "MssqlPythonADKStore",
            "MssqlPythonADKMemoryStore",
            "Latin1_General_100_BIN2",
            id="mssql_python",
        ),
        pytest.param(
            "pymssql",
            "PymssqlConfig",
            "PymssqlADKStore",
            "PymssqlADKMemoryStore",
            "Latin1_General_100_BIN2",
            id="pymssql",
        ),
        pytest.param(
            "teradata", "TeradataConfig", "TeradataADKStore", "TeradataADKMemoryStore", "CASESPECIFIC", id="teradata"
        ),
    ],
)
def test_adk_new_table_ddl_declares_exact_collation(
    adapter_name: str, config_name: str, store_name: str, memory_name: str, marker: str
) -> None:
    """Case-insensitive ADK DDL declares exact binary/case-specific collation on primary key columns."""
    pytest.importorskip("google.adk")
    config_cls = load_adapter_attr(adapter_name, None, config_name)
    store_cls = load_adapter_attr(adapter_name, "adk", store_name)
    memory_cls = load_adapter_attr(adapter_name, "adk", memory_name)

    config, _ = _adk_recording_config(config_cls)
    config.extension_config = {"adk": {"enable_memory": True, "native_json": False}}
    store = store_cls(config)
    memory = memory_cls(config)

    for statement in (store._sessions_table_ddl(), store._events_table_ddl(), memory._memory_table_ddl()):
        for column in ("id", "app_name", "user_id"):
            definition = re.search(rf"(?<![\w])\"?{column} N?VARCHAR\(128\)[^,]*", statement)
            assert definition is not None
            assert marker in definition.group(0)
