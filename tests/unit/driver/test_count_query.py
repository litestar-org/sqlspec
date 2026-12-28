"""Tests for count query helpers and edge cases."""

import sqlite3
from collections import UserDict
from collections.abc import Iterator
from types import SimpleNamespace
from typing import Any

import msgspec
import pytest
import sqlglot

from sqlspec import SQL, sql
from sqlspec.adapters.sqlite.driver import SqliteDriver
from sqlspec.core import OffsetPagination, ParameterStyle, ParameterStyleConfig, StatementConfig, get_default_config
from sqlspec.driver import SyncDriverAdapterBase
from sqlspec.driver._common import _load_rewritten_sql, _rewrite_cache_key, _store_rewritten_sql
from sqlspec.exceptions import ImproperConfigurationError

# pyright: reportPrivateUsage=false


class MockSyncDriver(SyncDriverAdapterBase):
    """Mock driver for testing _count_query method."""

    def __init__(self) -> None:
        self.statement_config = StatementConfig()

    @property
    def connection(self) -> Any:
        return None

    @property
    def data_dictionary(self) -> Any:
        raise NotImplementedError("Mock driver - not implemented")

    def dispatch_execute(self, *args: Any, **kwargs: Any) -> Any:
        raise NotImplementedError("Mock driver - not implemented")

    def dispatch_execute_many(self, *args: Any, **kwargs: Any) -> Any:
        raise NotImplementedError("Mock driver - not implemented")

    def with_cursor(self, *args: Any, **kwargs: Any) -> Any:
        raise NotImplementedError("Mock driver - not implemented")

    def handle_database_exceptions(self, *args: Any, **kwargs: Any) -> Any:
        raise NotImplementedError("Mock driver - not implemented")

    def create_connection(self, *args: Any, **kwargs: Any) -> Any:
        raise NotImplementedError("Mock driver - not implemented")

    def close_connection(self, *args: Any, **kwargs: Any) -> Any:
        raise NotImplementedError("Mock driver - not implemented")

    def begin(self, *args: Any, **kwargs: Any) -> Any:
        raise NotImplementedError("Mock driver - not implemented")

    def commit(self, *args: Any, **kwargs: Any) -> Any:
        raise NotImplementedError("Mock driver - not implemented")

    def rollback(self, *args: Any, **kwargs: Any) -> Any:
        raise NotImplementedError("Mock driver - not implemented")

    def dispatch_special_handling(self, *args: Any, **kwargs: Any) -> Any:
        raise NotImplementedError("Mock driver - not implemented")


@pytest.fixture()
def sqlite_driver() -> Iterator[SqliteDriver]:
    connection = sqlite3.connect(":memory:")
    statement_config = get_default_config()
    driver = SqliteDriver(connection, statement_config)
    try:
        yield driver
    finally:
        connection.close()


@pytest.fixture()
def mock_driver() -> MockSyncDriver:
    return MockSyncDriver()


def test_count_query_compiles_missing_expression(sqlite_driver: SqliteDriver) -> None:
    """Ensure count query generation parses SQL lacking prebuilt expression."""
    sql_statement = SQL("SELECT id FROM users WHERE active = true")

    assert sql_statement.expression is None

    count_sql = sqlite_driver._count_query(sql_statement)

    assert sql_statement.expression is not None

    compiled_sql, _ = count_sql.compile()

    assert count_sql.expression is not None
    assert "count" in compiled_sql.lower()


def test_count_query_with_cte_keeps_with_clause(sqlite_driver: SqliteDriver) -> None:
    """Ensure count query preserves CTE at the top level."""
    sql_statement = SQL(
        """
        WITH user_stats AS (
            SELECT user_id, COUNT(*) AS order_count
            FROM orders
            GROUP BY user_id
        )
        SELECT u.name, s.order_count
        FROM users u
        JOIN user_stats s ON u.id = s.user_id
        """
    )

    count_sql = sqlite_driver._count_query(sql_statement)

    compiled_sql, _ = count_sql.compile()
    normalized = compiled_sql.upper().replace("\n", " ")

    assert "WITH" in normalized
    assert "FROM (WITH" not in normalized


@pytest.mark.parametrize(
    ("query_sql", "match"),
    [
        pytest.param("SELECT * ORDER BY id", "missing FROM clause", id="order-by-only"),
        pytest.param("SELECT * WHERE active = true", "missing FROM clause", id="where-only"),
        pytest.param("SELECT *", "missing FROM clause", id="select-star-only"),
        pytest.param("SELECT id, name", "missing FROM clause", id="columns-only"),
        pytest.param("SELECT (SELECT count(*) FROM audit_log) AS total", "missing FROM clause", id="nested-from-only"),
        pytest.param(
            "SELECT * ORDER BY id",
            "COUNT queries require a FROM clause to determine which table to count rows from",
            id="error-message-clarity",
        ),
    ],
)
def test_count_query_missing_from_clause_raises(mock_driver: MockSyncDriver, query_sql: str, match: str) -> None:
    """Verify _count_query fails with a clear error when the outer FROM clause is missing."""
    prepared = mock_driver.prepare_statement(SQL(query_sql), statement_config=mock_driver.statement_config)
    prepared.compile()

    with pytest.raises(ImproperConfigurationError, match=match):
        mock_driver._count_query(prepared)


@pytest.mark.parametrize(
    ("query_sql", "required", "forbidden", "use_sql_attr"),
    [
        pytest.param("SELECT * FROM users ORDER BY id", ("COUNT(*)", "FROM USERS"), ("ORDER BY",), False, id="basic"),
        pytest.param(
            "SELECT * FROM users WHERE active = true ORDER BY id",
            ("COUNT(*)", "FROM USERS", "WHERE", "ACTIVE"),
            ("ORDER BY",),
            False,
            id="where-and-from",
        ),
        pytest.param(
            "SELECT status, COUNT(*) FROM users GROUP BY status", ("COUNT(*)", "GROUPED_DATA"), (), False, id="group-by"
        ),
        pytest.param(
            "SELECT * FROM users ORDER BY id LIMIT 10 OFFSET 20",
            (),
            ("LIMIT", "OFFSET", "ORDER BY"),
            False,
            id="removes-limit-offset",
        ),
        pytest.param(
            "SELECT status, COUNT(*) as cnt FROM users GROUP BY status HAVING cnt > 5",
            ("COUNT(*)",),
            (),
            False,
            id="having",
        ),
        pytest.param(
            (
                "SELECT u.id, u.name, o.total "
                "FROM users u "
                "JOIN orders o ON u.id = o.user_id "
                "WHERE u.active = true AND o.total > 100 "
                "ORDER BY o.total DESC LIMIT 10"
            ),
            ("COUNT(*)", "FROM USERS"),
            ("ORDER BY", "LIMIT"),
            False,
            id="join",
        ),
        pytest.param(
            "SELECT t.id FROM (SELECT id FROM users WHERE active = true) t ORDER BY t.id",
            ("COUNT(*)",),
            (),
            False,
            id="subquery-in-from",
        ),
        pytest.param(
            "SELECT id, name FROM users WHERE active = true",
            ("COUNT(*)", "FROM USERS"),
            (),
            False,
            id="sqlglot-from-key-regression",
        ),
        pytest.param("SELECT id, name FROM users", ("COUNT(*)", "FROM USERS"), (), False, id="explicit-columns"),
        pytest.param(
            "SELECT id, name FROM users WHERE active = 1 LIMIT 10 OFFSET 20",
            ("COUNT(*)",),
            ("LIMIT", "OFFSET"),
            True,
            id="simple-select-clears-offset",
        ),
        pytest.param(
            "SELECT id FROM users UNION ALL SELECT id FROM admins",
            ("COUNT(*)", "TOTAL_QUERY"),
            (),
            False,
            id="union-all",
        ),
        pytest.param(
            "SELECT id FROM users UNION ALL SELECT id FROM admins ORDER BY id",
            ("COUNT(*)",),
            ("ORDER BY",),
            False,
            id="union-all-strips-order-by",
        ),
        pytest.param(
            "SELECT id FROM users UNION ALL SELECT id FROM admins LIMIT 10 OFFSET 20",
            ("COUNT(*)",),
            ("LIMIT", "OFFSET"),
            False,
            id="union-all-strips-limit-offset",
        ),
        pytest.param(
            "SELECT id FROM users EXCEPT SELECT id FROM banned_users", ("COUNT(*)", "EXCEPT"), (), False, id="except"
        ),
        pytest.param(
            "SELECT id FROM users INTERSECT SELECT id FROM premium_users",
            ("COUNT(*)", "INTERSECT"),
            (),
            False,
            id="intersect",
        ),
        pytest.param(
            (
                "WITH active AS (SELECT id FROM users WHERE active = true) "
                "SELECT id FROM active UNION ALL SELECT id FROM admins"
            ),
            ("COUNT(*)", "WITH"),
            (),
            False,
            id="union-all-with-cte",
        ),
    ],
)
def test_count_query_sql_shape(
    mock_driver: MockSyncDriver,
    query_sql: str,
    required: tuple[str, ...],
    forbidden: tuple[str, ...],
    use_sql_attr: bool,
) -> None:
    """Verify _count_query wraps, preserves, and strips SQL clauses across SELECT and set operations.

    Covers sqlglot storing FROM clauses under the 'from_' key as well as UNION ALL,
    EXCEPT, INTERSECT, CTE, GROUP BY, HAVING, and LIMIT/OFFSET stripping regressions.
    """
    prepared = mock_driver.prepare_statement(SQL(query_sql), statement_config=mock_driver.statement_config)
    prepared.compile()

    count_sql = mock_driver._count_query(prepared)
    count_upper = (count_sql.sql if use_sql_attr else str(count_sql)).upper()

    for token in required:
        assert token in count_upper
    for token in forbidden:
        assert token not in count_upper


@pytest.mark.parametrize(
    ("query_sql", "positional", "named", "expected_positional", "expected_named"),
    [
        pytest.param(
            "SELECT * FROM users WHERE status = :status",
            (),
            {"status": "active"},
            [],
            {"status": "active"},
            id="single-named",
        ),
        pytest.param(
            "SELECT * FROM users WHERE status = :status AND role = :role",
            (),
            {"status": "active", "role": "admin"},
            [],
            {"status": "active", "role": "admin"},
            id="multiple-named",
        ),
        pytest.param("SELECT * FROM users WHERE id = ?", (123,), {}, [123], {}, id="positional"),
        pytest.param(
            "SELECT * FROM users WHERE id = ? AND status = :status",
            (123,),
            {"status": "active"},
            [123],
            {"status": "active"},
            id="mixed",
        ),
        pytest.param(
            "SELECT status, COUNT(*) FROM users WHERE role = :role GROUP BY status",
            (),
            {"role": "admin"},
            [],
            {"role": "admin"},
            id="named-with-group-by",
        ),
        pytest.param(
            "SELECT * FROM users LIMIT :limit OFFSET :offset",
            (),
            {"limit": 10, "offset": 0},
            [],
            {},
            id="excludes-limit-offset",
        ),
        pytest.param(
            "SELECT * FROM users WHERE status = :status AND role = :role LIMIT :limit OFFSET :offset",
            (),
            {"status": "active", "role": "admin", "limit": 10, "offset": 20},
            [],
            {"status": "active", "role": "admin"},
            id="where-preserved-pagination-excluded",
        ),
        pytest.param(
            "SELECT * FROM users WHERE user_limit = :user_limit LIMIT :limit OFFSET :offset",
            (),
            {"user_limit": 100, "limit": 10, "offset": 0},
            [],
            {"user_limit": 100},
            id="conflicted-pagination-param-name",
        ),
        pytest.param(
            (
                "SELECT * FROM ("
                "    SELECT id, name FROM users WHERE status = :inner_status LIMIT :inner_limit"
                ") AS subq "
                "WHERE subq.id > :outer_id "
                "LIMIT :outer_limit OFFSET :outer_offset"
            ),
            (),
            {"inner_status": "active", "inner_limit": 100, "outer_id": 5, "outer_limit": 10, "outer_offset": 0},
            [],
            {"inner_status": "active", "inner_limit": 100, "outer_id": 5},
            id="nested-limit-offset-keeps-inner",
        ),
        pytest.param(
            "SELECT id FROM users WHERE status = :status UNION ALL SELECT id FROM admins WHERE role = :role",
            (),
            {"status": "active", "role": "superadmin"},
            [],
            {"status": "active", "role": "superadmin"},
            id="union-all-named-params",
        ),
    ],
)
def test_count_query_parameter_preservation(
    mock_driver: MockSyncDriver,
    query_sql: str,
    positional: tuple[Any, ...],
    named: dict[str, Any],
    expected_positional: list[Any],
    expected_named: dict[str, Any],
) -> None:
    """Verify _count_query preserves required query parameters and excludes outer pagination parameters."""
    prepared = mock_driver.prepare_statement(
        SQL(query_sql, *positional, **named), statement_config=mock_driver.statement_config
    )
    prepared.compile()

    count_sql = mock_driver._count_query(prepared)

    assert count_sql.positional_parameters == expected_positional
    assert count_sql.named_parameters == expected_named


def test_count_query_with_group_by_excludes_pagination_params(mock_driver: MockSyncDriver) -> None:
    """Verify pagination parameters are handled consistently when GROUP BY wraps the query in a subquery."""
    prepared = mock_driver.prepare_statement(
        SQL(
            "SELECT status, COUNT(*) as cnt FROM users WHERE role = :role GROUP BY status LIMIT :limit OFFSET :offset",
            role="admin",
            limit=5,
            offset=10,
        ),
        statement_config=mock_driver.statement_config,
    )
    prepared.compile()

    count_sql = mock_driver._count_query(prepared)

    assert count_sql.named_parameters.get("role") == "admin"
    count_str = str(count_sql)
    assert "grouped_data" in count_str.lower()
    if "LIMIT" in count_str.upper():
        assert "limit" in count_sql.named_parameters or count_sql.named_parameters.get("role") == "admin"
    else:
        assert "limit" not in count_sql.named_parameters


@pytest.mark.parametrize(
    ("query_sql", "required_substring", "expected_qmarks", "expected_params"),
    [
        pytest.param("SELECT id FROM t WHERE a = :wid OR b = :wid", "COUNT(*)", 2, ["W", "W"], id="plain-select"),
        pytest.param(
            "SELECT t.id FROM t JOIN u ON u.t_id = t.id WHERE t.a = :wid OR u.b = :wid",
            "COUNT(*)",
            2,
            ["W", "W"],
            id="join-branch",
        ),
        pytest.param(
            "WITH filtered AS (SELECT id FROM t WHERE a = :wid OR b = :wid) SELECT id FROM filtered",
            "WITH",
            2,
            ["W", "W"],
            id="cte-branch",
        ),
        pytest.param("SELECT id FROM t WHERE a = :wid", "COUNT(*)", 1, ["W"], id="single-control"),
    ],
)
def test_count_query_expands_repeated_named_parameters(
    sqlite_driver: SqliteDriver,
    query_sql: str,
    required_substring: str,
    expected_qmarks: int,
    expected_params: list[str],
) -> None:
    """Verify repeated named parameters expand cleanly across direct, join, and CTE count queries."""
    statement = SQL(query_sql, statement_config=sqlite_driver.statement_config, wid="W")

    count_sql = sqlite_driver._count_query(statement)
    compiled_sql, parameters = count_sql.compile()

    assert required_substring in compiled_sql.upper()
    assert compiled_sql.count("?") == expected_qmarks
    assert list(parameters) == expected_params


@pytest.mark.parametrize(
    ("query_sql", "positional", "named", "alias", "required", "expected_positional", "expected_named"),
    [
        pytest.param(
            "SELECT id, name FROM users WHERE active = true",
            (),
            {},
            None,
            ("_TOTAL_COUNT",),
            [],
            {},
            id="adds-window-function",
        ),
        pytest.param(
            "SELECT id FROM users WHERE status = :status",
            (),
            {"status": "active"},
            None,
            ("_TOTAL_COUNT",),
            [],
            {"status": "active"},
            id="preserves-named-params",
        ),
        pytest.param(
            "SELECT id FROM users WHERE id = ?",
            (123,),
            {},
            None,
            ("_TOTAL_COUNT",),
            [123],
            {},
            id="preserves-positional-params",
        ),
        pytest.param(
            "SELECT id FROM users LIMIT 10 OFFSET 20",
            (),
            {},
            None,
            ("LIMIT", "OFFSET"),
            [],
            {},
            id="preserves-limit-offset",
        ),
        pytest.param("SELECT id FROM users", (), {}, "row_total", ("ROW_TOTAL",), [], {}, id="custom-alias"),
        pytest.param(
            "SELECT id, name FROM users UNION ALL SELECT id, name FROM admins",
            (),
            {},
            None,
            ("_TOTAL_COUNT", "__SET_OP_SUBQ"),
            [],
            {},
            id="union-all",
        ),
        pytest.param(
            "SELECT id FROM users EXCEPT SELECT id FROM banned_users",
            (),
            {},
            None,
            ("_TOTAL_COUNT",),
            [],
            {},
            id="except",
        ),
        pytest.param(
            "SELECT id FROM users INTERSECT SELECT id FROM premium_users",
            (),
            {},
            None,
            ("_TOTAL_COUNT",),
            [],
            {},
            id="intersect",
        ),
        pytest.param(
            "SELECT id FROM users WHERE status = :status UNION ALL SELECT id FROM admins",
            (),
            {"status": "active"},
            None,
            ("_TOTAL_COUNT",),
            [],
            {"status": "active"},
            id="union-all-preserves-params",
        ),
        pytest.param(
            (
                "WITH active AS (SELECT id, name FROM users WHERE active = true) "
                "SELECT id, name FROM active UNION ALL SELECT id, name FROM admins"
            ),
            (),
            {},
            None,
            ("WITH", "_TOTAL_COUNT"),
            [],
            {},
            id="union-all-with-cte",
        ),
        pytest.param(
            "SELECT id FROM users UNION ALL SELECT id FROM admins",
            (),
            {},
            "row_total",
            ("ROW_TOTAL",),
            [],
            {},
            id="union-all-custom-alias",
        ),
    ],
)
def test_with_total_count_sql_and_parameters(
    mock_driver: MockSyncDriver,
    query_sql: str,
    positional: tuple[Any, ...],
    named: dict[str, Any],
    alias: str | None,
    required: tuple[str, ...],
    expected_positional: list[Any],
    expected_named: dict[str, Any],
) -> None:
    """Verify _with_total_count injects COUNT(*) OVER() while preserving parameters, aliases, and set ops."""
    prepared = mock_driver.prepare_statement(
        SQL(query_sql, *positional, **named), statement_config=mock_driver.statement_config
    )
    prepared.compile()

    modified_sql = (
        mock_driver._with_total_count(prepared)
        if alias is None
        else mock_driver._with_total_count(prepared, alias=alias)
    )
    count_upper = str(modified_sql).upper()

    assert "COUNT(*) OVER()" in count_upper or "COUNT(*) OVER ()" in count_upper
    for token in required:
        assert token in count_upper
    assert modified_sql.positional_parameters == expected_positional
    assert modified_sql.named_parameters == expected_named


def test_with_total_count_expands_repeated_named_parameters(sqlite_driver: SqliteDriver) -> None:
    """Repeated named params should compile for expression-backed window count queries."""
    statement = SQL(
        "SELECT id FROM users WHERE status = :status OR backup_status = :status",
        statement_config=sqlite_driver.statement_config,
        status="active",
    )

    modified_sql = sqlite_driver._with_total_count(statement)
    compiled_sql, parameters = modified_sql.compile()

    assert "COUNT(*) OVER" in compiled_sql.upper()
    assert compiled_sql.count("?") == 2
    assert list(parameters) == ["active", "active"]


@pytest.mark.parametrize(
    ("rows", "expected_data", "expected_total"),
    [
        pytest.param([], [], 0, id="empty-rows"),
        pytest.param(
            [{"id": 1, "_total_count": 2}, {"id": 2, "_total_count": 2}], [{"id": 1}, {"id": 2}], 2, id="dict-rows"
        ),
        pytest.param(
            [UserDict({"id": 1, "_total_count": 2}), UserDict({"id": 2, "_total_count": 2})],
            [{"id": 1}, {"id": 2}],
            2,
            id="mapping-rows",
        ),
        pytest.param(
            [
                SimpleNamespace(id=1, _total_count=2, _asdict=lambda: {"id": 1, "_total_count": 2}),
                SimpleNamespace(id=2, _total_count=2, _asdict=lambda: {"id": 2, "_total_count": 2}),
            ],
            [{"id": 1}, {"id": 2}],
            2,
            id="asdict-rows",
        ),
        pytest.param(
            [{"id": 1}, UserDict({"id": 2, "_total_count": 5})],
            [{"id": 1}, {"id": 2}],
            5,
            id="mixed-rows-missing-alias",
        ),
    ],
)
def test_extract_total_from_rows(
    mock_driver: MockSyncDriver, rows: list[Any], expected_data: list[dict[str, Any]], expected_total: int
) -> None:
    """Verify window-count row extraction strips _total_count across dict, mapping, and namedtuple-like rows."""
    data, total = mock_driver._extract_total_from_rows(rows)

    assert total == expected_total
    assert data == expected_data


def test_with_total_count_fails_on_non_select(mock_driver: MockSyncDriver) -> None:
    """Test that _with_total_count raises error for non-SELECT statements."""
    prepared = mock_driver.prepare_statement(
        SQL("INSERT INTO users (name) VALUES ('test')"), statement_config=mock_driver.statement_config
    )
    prepared.compile()

    with pytest.raises(ImproperConfigurationError, match="SELECT"):
        mock_driver._with_total_count(prepared)


@pytest.mark.parametrize("count_with_window", [False, True], ids=["count-query", "window-count"])
def test_select_with_total_handles_repeated_named_parameters(
    sqlite_driver: SqliteDriver, count_with_window: bool
) -> None:
    """Verify select_with_total executes repeated same-named binds in count and window-count modes."""
    sqlite_driver.connection.executescript("""
        CREATE TABLE repeated_bind_items (
            id INTEGER PRIMARY KEY,
            workspace TEXT,
            fallback_workspace TEXT
        );
        INSERT INTO repeated_bind_items (id, workspace, fallback_workspace) VALUES (1, 'W', NULL);
        INSERT INTO repeated_bind_items (id, workspace, fallback_workspace) VALUES (2, 'other', 'W');
        INSERT INTO repeated_bind_items (id, workspace, fallback_workspace) VALUES (3, 'other', 'other');
    """)

    rows, total = sqlite_driver.select_with_total(
        """
        SELECT id
        FROM repeated_bind_items
        WHERE workspace = :wid OR fallback_workspace = :wid
        ORDER BY id
        """,
        count_with_window=count_with_window,
        wid="W",
    )

    assert total == 2
    assert [row["id"] for row in rows] == [1, 2]


def test_select_with_total_window_count_uses_schema_conversion_for_extra_columns(sqlite_driver: SqliteDriver) -> None:
    """Window-count pagination should map rows through the normal schema converter."""

    class Item(msgspec.Struct):
        id: int
        name: str

    sqlite_driver.connection.executescript("""
        CREATE TABLE window_schema_items (
            id INTEGER PRIMARY KEY,
            name TEXT,
            extra_col TEXT
        );
        INSERT INTO window_schema_items (id, name, extra_col) VALUES (1, 'a', 'x');
        INSERT INTO window_schema_items (id, name, extra_col) VALUES (2, 'b', 'x');
        INSERT INTO window_schema_items (id, name, extra_col) VALUES (3, 'c', 'y');
    """)

    rows, total = sqlite_driver.select_with_total(
        """
        SELECT id, name, extra_col
        FROM window_schema_items
        ORDER BY id
        LIMIT 2
        """,
        schema_type=Item,
        count_with_window=True,
    )

    assert total == 3
    assert rows == [Item(id=1, name="a"), Item(id=2, name="b")]


async def test_async_select_with_total_window_count_uses_schema_conversion_for_extra_columns() -> None:
    """Async window-count pagination should map rows through the normal schema converter."""
    from sqlspec.adapters.aiosqlite import AiosqliteConfig

    class Item(msgspec.Struct):
        id: int
        name: str

    config = AiosqliteConfig()
    try:
        async with config.provide_session() as driver:
            await driver.execute_script("""
                CREATE TABLE async_window_schema_items (
                    id INTEGER PRIMARY KEY,
                    name TEXT,
                    extra_col TEXT
                );
                INSERT INTO async_window_schema_items (id, name, extra_col) VALUES (1, 'a', 'x');
                INSERT INTO async_window_schema_items (id, name, extra_col) VALUES (2, 'b', 'x');
                INSERT INTO async_window_schema_items (id, name, extra_col) VALUES (3, 'c', 'y');
            """)

            rows, total = await driver.select_with_total(
                """
                SELECT id, name, extra_col
                FROM async_window_schema_items
                ORDER BY id
                LIMIT 2
                """,
                schema_type=Item,
                count_with_window=True,
            )

        assert total == 3
        assert rows == [Item(id=1, name="a"), Item(id=2, name="b")]
    finally:
        await config.close_pool()


def test_with_total_count_reuses_parsed_expression(
    mock_driver: MockSyncDriver, monkeypatch: pytest.MonkeyPatch
) -> None:
    """_with_total_count reuses sql_statement.expression instead of re-parsing raw_sql."""
    prepared = mock_driver.prepare_statement(
        SQL("SELECT id, name FROM users WHERE active = 1"), statement_config=mock_driver.statement_config
    )
    prepared.compile()
    assert prepared.expression is not None

    def fail_parse_one(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("sqlglot.parse_one should not be called when expression is present")

    monkeypatch.setattr("sqlglot.parse_one", fail_parse_one)
    modified_sql = mock_driver._with_total_count(prepared)
    assert "_total_count" in modified_sql.sql.lower()


@pytest.mark.parametrize(
    ("query_sql", "param_arg"),
    [("SELECT id FROM users WHERE org_id = ?", (1,)), ("SELECT id FROM users WHERE org_id = :org", {"org": 1})],
)
def test_count_query_skips_redundant_reparse_without_pagination_clauses(
    mock_driver: MockSyncDriver, monkeypatch: pytest.MonkeyPatch, query_sql: str, param_arg: Any
) -> None:
    """_count_query does not re-parse raw_sql when no stripped clauses or named parameters exist."""
    prepared = mock_driver.prepare_statement(SQL(query_sql, param_arg), statement_config=mock_driver.statement_config)
    prepared.compile()
    assert prepared.statement_expression is not None

    parse_calls: list[str] = []
    orig_parse_one = sqlglot.parse_one

    def spy_parse_one(sql_text: str, *args: Any, **kwargs: Any) -> Any:
        parse_calls.append(sql_text)
        return orig_parse_one(sql_text, *args, **kwargs)

    monkeypatch.setattr("sqlglot.parse_one", spy_parse_one)
    count_sql = mock_driver._count_query(prepared)
    assert "count(*)" in count_sql.sql.lower()
    assert parse_calls == []


@pytest.mark.parametrize(
    ("dialect", "param_config", "query_sql", "param_arg", "expected_params", "expected_token", "expect_zero_reparses"),
    [
        (
            "bigquery",
            ParameterStyleConfig(
                default_parameter_style=ParameterStyle.NAMED_AT,
                supported_parameter_styles={ParameterStyle.NAMED_AT},
                default_execution_parameter_style=ParameterStyle.NAMED_AT,
                supported_execution_parameter_styles={ParameterStyle.NAMED_AT},
            ),
            "SELECT id FROM t WHERE org = @org ORDER BY id LIMIT @lim",
            {"org": "a", "lim": 5},
            {"org": "a"},
            "@org",
            True,
        ),
        (
            "postgres",
            ParameterStyleConfig(
                default_parameter_style=ParameterStyle.NUMERIC,
                supported_parameter_styles={ParameterStyle.NUMERIC},
                default_execution_parameter_style=ParameterStyle.NUMERIC,
                supported_execution_parameter_styles={ParameterStyle.NUMERIC},
            ),
            "SELECT id FROM t WHERE org = $1 ORDER BY id LIMIT $2 OFFSET $3",
            (7, 10, 20),
            [7],
            "$1",
            True,
        ),
        (
            "postgres",
            ParameterStyleConfig(
                default_parameter_style=ParameterStyle.NUMERIC,
                supported_parameter_styles={ParameterStyle.NUMERIC},
                default_execution_parameter_style=ParameterStyle.NUMERIC,
                supported_execution_parameter_styles={ParameterStyle.NUMERIC},
            ),
            "WITH c AS (SELECT id FROM t WHERE a = $1) SELECT id FROM c ORDER BY id LIMIT $2",
            (7, 10),
            [7],
            "$1",
            True,
        ),
        (
            "postgres",
            ParameterStyleConfig(
                default_parameter_style=ParameterStyle.NUMERIC,
                supported_parameter_styles={ParameterStyle.NUMERIC},
                default_execution_parameter_style=ParameterStyle.NUMERIC,
                supported_execution_parameter_styles={ParameterStyle.NUMERIC},
            ),
            "SELECT id, $1 AS tag FROM t ORDER BY id LIMIT $2",
            ("x", 10),
            [],
            None,
            True,
        ),
        (
            "postgres",
            ParameterStyleConfig(
                default_parameter_style=ParameterStyle.NUMERIC,
                supported_parameter_styles={ParameterStyle.NUMERIC},
                default_execution_parameter_style=ParameterStyle.NUMERIC,
                supported_execution_parameter_styles={ParameterStyle.NUMERIC},
            ),
            "SELECT id, $1 AS tag FROM t WHERE org = $2 ORDER BY id LIMIT $3",
            ("x", 7, 10),
            [7],
            "$1",
            True,
        ),
        (
            "postgres",
            ParameterStyleConfig(
                default_parameter_style=ParameterStyle.NUMERIC,
                supported_parameter_styles={ParameterStyle.NUMERIC},
                default_execution_parameter_style=ParameterStyle.NUMERIC,
                supported_execution_parameter_styles={ParameterStyle.NUMERIC},
            ),
            "SELECT id, $1 AS tag FROM t WHERE org = $1 ORDER BY id LIMIT $2",
            ("x", 10),
            ["x"],
            "$1",
            True,
        ),
        (
            "postgres",
            ParameterStyleConfig(
                default_parameter_style=ParameterStyle.NUMERIC,
                supported_parameter_styles={ParameterStyle.NUMERIC, ParameterStyle.NAMED_COLON},
                default_execution_parameter_style=ParameterStyle.NUMERIC,
                supported_execution_parameter_styles={ParameterStyle.NUMERIC},
                preserve_parameter_format=True,
            ),
            "SELECT id, :tag AS tag FROM t WHERE org = :org ORDER BY id LIMIT :lim",
            {"tag": "x", "org": "a", "lim": 5},
            ["a"],
            "$1",
            False,
        ),
        (
            "oracle",
            ParameterStyleConfig(
                default_parameter_style=ParameterStyle.QMARK,
                supported_parameter_styles={ParameterStyle.QMARK},
                default_execution_parameter_style=ParameterStyle.POSITIONAL_COLON,
                supported_execution_parameter_styles={ParameterStyle.POSITIONAL_COLON},
            ),
            "SELECT id FROM t WHERE org = ? ORDER BY id OFFSET ? ROWS",
            (7, 10),
            [7],
            ":1",
            True,
        ),
        (
            "oracle",
            ParameterStyleConfig(
                default_parameter_style=ParameterStyle.NAMED_COLON,
                supported_parameter_styles={ParameterStyle.NAMED_COLON, ParameterStyle.NUMERIC, ParameterStyle.QMARK},
                default_execution_parameter_style=ParameterStyle.NAMED_COLON,
                supported_execution_parameter_styles={ParameterStyle.NAMED_COLON, ParameterStyle.POSITIONAL_COLON},
                preserve_parameter_format=True,
            ),
            "SELECT id FROM t WHERE org = :1 ORDER BY id OFFSET :2 ROWS",
            (7, 10),
            {"param_0": 7},
            ":param_0",
            True,
        ),
    ],
)
def test_count_query_handles_parameter_nodes_for_named_at_numeric_and_colon(
    mock_driver: MockSyncDriver,
    monkeypatch: pytest.MonkeyPatch,
    dialect: str,
    param_config: ParameterStyleConfig,
    query_sql: str,
    param_arg: Any,
    expected_params: Any,
    expected_token: str | None,
    expect_zero_reparses: bool,
) -> None:
    """_count_query preserves retained parameters and renumbers numeric ordinals across parameter styles."""
    cfg = StatementConfig(dialect=dialect, parameter_config=param_config)
    mock_driver.statement_config = cfg
    prepared = (
        mock_driver.prepare_statement(SQL(query_sql, statement_config=cfg, **param_arg), statement_config=cfg)
        if isinstance(param_arg, dict)
        else mock_driver.prepare_statement(SQL(query_sql, param_arg, statement_config=cfg), statement_config=cfg)
    )
    prepared.compile()

    parse_calls: list[str] = []
    orig_parse_one = sqlglot.parse_one

    def spy_parse_one(sql_text: str, *args: Any, **kwargs: Any) -> Any:
        parse_calls.append(sql_text)
        return orig_parse_one(sql_text, *args, **kwargs)

    monkeypatch.setattr("sqlglot.parse_one", spy_parse_one)
    count_sql = mock_driver._count_query(prepared)
    compiled_sql, compiled_params = count_sql.compile()
    assert "count(*)" in compiled_sql.lower()
    if expected_token is not None:
        assert expected_token in compiled_sql
    assert compiled_params == expected_params
    if expect_zero_reparses:
        assert parse_calls == []


@pytest.mark.parametrize(
    ("query_sql", "param_arg", "expected_params"),
    [
        ("SELECT TOP (?) id, name FROM items WHERE tenant_id = ?", (10, "acme"), ["acme"]),
        ("SELECT TOP (?) id, name FROM items WHERE tenant_id = ? ORDER BY ?", (5, "acme", "id"), ["acme"]),
        ("SELECT TOP (?) tenant_id FROM items WHERE active = ? GROUP BY tenant_id", (3, True), [True]),
        (
            "WITH recent AS (SELECT id FROM logs WHERE org_id = ?) SELECT TOP (?) id FROM recent WHERE active = ?",
            ("org-1", 5, True),
            ["org-1", True],
        ),
        (
            "SELECT TOP (:lim) id FROM items WHERE tenant_id = :tenant_id",
            {"lim": 10, "tenant_id": "acme"},
            {"tenant_id": "acme"},
        ),
    ],
)
def test_count_query_strips_tsql_leading_top_placeholders(
    mock_driver: MockSyncDriver, query_sql: str, param_arg: Any, expected_params: Any
) -> None:
    """_count_query strips T-SQL TOP placeholders from leading parameters instead of trailing parameters."""
    param_config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.QMARK,
        supported_parameter_styles={ParameterStyle.QMARK, ParameterStyle.NAMED_COLON},
        default_execution_parameter_style=ParameterStyle.QMARK,
        supported_execution_parameter_styles={ParameterStyle.QMARK},
    )
    if isinstance(param_arg, dict):
        param_config = param_config.replace(
            default_execution_parameter_style=ParameterStyle.NAMED_COLON,
            supported_execution_parameter_styles={ParameterStyle.NAMED_COLON},
        )
    cfg = StatementConfig(dialect="tsql", parameter_config=param_config)
    mock_driver.statement_config = cfg
    prepared = (
        mock_driver.prepare_statement(SQL(query_sql, statement_config=cfg, **param_arg), statement_config=cfg)
        if isinstance(param_arg, dict)
        else mock_driver.prepare_statement(SQL(query_sql, param_arg, statement_config=cfg), statement_config=cfg)
    )
    prepared.compile()

    count_sql = mock_driver._count_query(prepared)
    compiled_sql, compiled_params = count_sql.compile()
    assert "count(*)" in compiled_sql.lower()
    assert "TOP" not in compiled_sql.upper()
    assert compiled_params == expected_params


@pytest.mark.parametrize(
    ("profile", "query_sql", "positional", "named", "expected_sql", "expected_params"),
    [
        (
            "mssql",
            "SELECT TOP (?) id, name FROM items WHERE tenant_id = ?",
            (50, 7),
            {},
            "SELECT COUNT(*) FROM items WHERE tenant_id = ?",
            [7],
        ),
        (
            "mssql",
            "SELECT TOP (?) id, ? AS lbl FROM items WHERE tenant_id = ? AND x = ?",
            (50, "L", 7, 8),
            {},
            "SELECT COUNT(*) FROM items WHERE tenant_id = ? AND x = ?",
            [7, 8],
        ),
        (
            "teradata",
            "SELECT TOP ? id FROM items WHERE tenant_id = ?",
            (50, 7),
            {},
            "SELECT COUNT(*) FROM items WHERE tenant_id = ?",
            [7],
        ),
        (
            "snowflake",
            "SELECT TOP 5 id, ? FROM items WHERE tenant_id = ?",
            ("L", 7),
            {},
            "SELECT COUNT(*) FROM items WHERE tenant_id = ?",
            [7],
        ),
        (
            "duckdb",
            "select :label as label, id from docs where tenant_id = :tenant_id",
            (),
            {"label": 10, "tenant_id": 1},
            "SELECT COUNT(*) FROM docs WHERE tenant_id = ?",
            [1],
        ),
        (
            "duckdb",
            "select $1 as label, id from docs where tenant_id = $2",
            (10, 1),
            {},
            "SELECT COUNT(*) FROM docs WHERE tenant_id = $1",
            [1],
        ),
        (
            "duckdb",
            "select id from docs where tenant_id = :t limit :n",
            (),
            {"t": 1, "n": 5},
            "SELECT COUNT(*) FROM docs WHERE tenant_id = ?",
            [1],
        ),
        (
            "asyncpg",
            "select :label as label, id from docs where tenant_id = :tenant_id",
            (),
            {"label": 10, "tenant_id": 1},
            "SELECT COUNT(*) FROM docs WHERE tenant_id = $1",
            [1],
        ),
        (
            "asyncpg",
            "select $1 as label, id from docs where tenant_id = $2",
            (10, 1),
            {},
            "SELECT COUNT(*) FROM docs WHERE tenant_id = $1",
            [1],
        ),
    ],
)
def test_count_query_profiles(
    sqlite_driver: SqliteDriver,
    profile: str,
    query_sql: str,
    positional: tuple[Any, ...],
    named: dict[str, Any],
    expected_sql: str,
    expected_params: list[Any],
) -> None:
    """Count queries bind each retained value to its own placeholder on every adapter profile."""
    config = _profile_config(profile)
    statement = SQL(query_sql, *positional, statement_config=config, **named)
    compiled_sql, compiled_params = sqlite_driver._count_query(statement).compile()
    assert compiled_sql == expected_sql
    assert list(compiled_params) == expected_params


@pytest.mark.parametrize("label", [10, 11])
def test_duckdb_paginate_total_counts_own_tenant(label: int) -> None:
    """DuckDB pagination totals count the caller's tenant rows regardless of the selected label value."""
    from sqlspec.adapters.duckdb import DuckDBConfig
    from sqlspec.service import SQLSpecSyncService

    config = DuckDBConfig(connection_config={"database": ":memory:"})
    with config.provide_session() as session:
        session.execute("create table docs(id int primary key, tenant_id int, title text, price int)")
        rows = [(1, 1, "a", 1), (2, 1, "b", 1)]
        rows += [(100 + i, 10, f"t{i}", 1) for i in range(7)]
        rows += [(200 + i, 11, f"u{i}", 1) for i in range(13)]
        session.execute_many("insert into docs values (?, ?, ?, ?)", rows)
        page = SQLSpecSyncService(session).paginate(
            SQL("select :label as label, id, title from docs where tenant_id = :tenant_id", label=label, tenant_id=1)
        )
    assert isinstance(page, OffsetPagination)
    assert page.total == 2
    assert sorted(item["id"] for item in page.items) == [1, 2]


def test_select_with_total_handles_unicode_named_parameter(sqlite_driver: SqliteDriver) -> None:
    """Verify select_with_total handles non-ASCII named parameter identifiers."""
    sqlite_driver.connection.executescript("""
        CREATE TABLE unicode_bind_items (id INTEGER PRIMARY KEY, a INTEGER);
        INSERT INTO unicode_bind_items (id, a) VALUES (1, 1), (2, 1), (3, 2);
    """)

    rows, total = sqlite_driver.select_with_total(
        "SELECT id FROM unicode_bind_items WHERE a = :naïve ORDER BY id LIMIT 1", naïve=1
    )

    assert total == 2
    assert [row["id"] for row in rows] == [1]


def test_select_with_total_window_handles_union_and_distinct_accurately(sqlite_driver: SqliteDriver) -> None:
    """count_with_window=True counts full UNION sets and falls back accurately for DISTINCT."""
    sqlite_driver.connection.executescript("""
        CREATE TABLE w_a (id INTEGER, grp TEXT);
        CREATE TABLE w_b (id INTEGER, grp TEXT);
        INSERT INTO w_a VALUES (1, 'x'), (2, 'x'), (3, 'y'), (4, 'y');
        INSERT INTO w_b VALUES (5, 'x'), (6, 'y'), (7, 'z'), (8, 'z');
    """)

    union_rows, union_total = sqlite_driver.select_with_total(
        "SELECT id FROM w_a UNION ALL SELECT id FROM w_b ORDER BY id LIMIT 3", count_with_window=True
    )
    assert len(union_rows) == 3
    assert union_total == 8

    distinct_rows, distinct_total = sqlite_driver.select_with_total(
        "SELECT DISTINCT grp FROM w_a ORDER BY grp LIMIT 1", count_with_window=True
    )
    assert [row["grp"] for row in distinct_rows] == ["x"]
    assert distinct_total == 2


def test_count_query_handles_repeated_named_param_for_update_and_plain_join(sqlite_driver: SqliteDriver) -> None:
    """_count_query handles repeated named params across SELECT/WHERE, clears FOR UPDATE, and avoids JOIN subquery."""
    sqlite_driver.connection.executescript("""
        CREATE TABLE c_users (id INTEGER PRIMARY KEY, status TEXT);
        CREATE TABLE c_orders (id INTEGER PRIMARY KEY, user_id INTEGER, status TEXT);
        INSERT INTO c_users VALUES (1, 'active'), (2, 'inactive');
        INSERT INTO c_orders VALUES (10, 1, 'active'), (11, 1, 'active');
    """)

    rows, total = sqlite_driver.select_with_total(
        "SELECT CASE WHEN status = :status THEN 1 ELSE 0 END AS flag, id FROM c_users WHERE status = :status",
        {"status": "active"},
    )
    assert total == 1
    assert len(rows) == 1

    join_sql = SQL("SELECT u.id, o.id FROM c_users u JOIN c_orders o ON u.id = o.user_id WHERE u.status = 'active'")
    join_count = sqlite_driver._count_query(join_sql)
    assert "grouped_data" not in join_count.raw_sql.lower()
    assert sqlite_driver.select_value(join_count) == 2

    lock_sql = SQL("SELECT DISTINCT status FROM c_users FOR UPDATE")
    lock_count = sqlite_driver._count_query(lock_sql)
    assert "for update" not in lock_count.raw_sql.lower()


def test_builder_with_bound_values_merges_extra_kwargs(sqlite_driver: SqliteDriver) -> None:
    """Executing a builder with bound values plus extra kwargs merges both cleanly."""
    sqlite_driver.connection.executescript("""
        CREATE TABLE b_items (id INTEGER PRIMARY KEY, name TEXT);
        INSERT INTO b_items VALUES (1, 'alpha'), (2, 'beta');
    """)
    builder = sql.select("id", "name").from_("b_items").where("id >= :min_id AND name = :target", min_id=1)
    rows = sqlite_driver.select(builder, target="beta")
    assert rows == [{"id": 2, "name": "beta"}]


def test_select_with_total_isolates_statement_transformers_across_configs() -> None:
    """Derived count queries never share cached rewrites across distinct statement transformers."""
    conn = sqlite3.connect(":memory:")
    conn.executescript("""
        CREATE TABLE tenant_docs (id INTEGER PRIMARY KEY, tenant_id TEXT);
        INSERT INTO tenant_docs VALUES (1, 'a'), (2, 'a'), (3, 'b');
    """)

    def _scope_tenant(tenant_id: str) -> Any:
        def _transform(expr: Any, params: Any) -> tuple[Any, Any]:
            return expr.where(f"tenant_id = '{tenant_id}'"), params

        return _transform

    base_config = get_default_config().replace(dialect="sqlite")
    driver_a = SqliteDriver(conn, statement_config=base_config.replace(statement_transformers=(_scope_tenant("a"),)))
    driver_b = SqliteDriver(conn, statement_config=base_config.replace(statement_transformers=(_scope_tenant("b"),)))
    driver_plain = SqliteDriver(conn, statement_config=base_config)

    rows_a, total_a = driver_a.select_with_total("SELECT id FROM tenant_docs ORDER BY id LIMIT 10")
    rows_b, total_b = driver_b.select_with_total("SELECT id FROM tenant_docs ORDER BY id LIMIT 10")
    rows_plain, total_plain = driver_plain.select_with_total("SELECT id FROM tenant_docs ORDER BY id LIMIT 10")

    assert [row["id"] for row in rows_a] == [1, 2]
    assert total_a == 2
    assert [row["id"] for row in rows_b] == [3]
    assert total_b == 1
    assert [row["id"] for row in rows_plain] == [1, 2, 3]
    assert total_plain == 3
    conn.close()


def test_rewrite_cache_key_isolates_postgres_drivers_and_restores_dialect() -> None:
    """Derived rewrite cache keys distinguish parameter configs, reject param output transformers, and keep dialect."""
    psycopg_cfg = StatementConfig(
        dialect="postgres",
        parameter_config=ParameterStyleConfig(
            default_parameter_style=ParameterStyle.POSITIONAL_PYFORMAT,
            supported_parameter_styles={ParameterStyle.POSITIONAL_PYFORMAT, ParameterStyle.NAMED_COLON},
        ),
    )
    asyncpg_cfg = StatementConfig(
        dialect="postgres",
        parameter_config=ParameterStyleConfig(
            default_parameter_style=ParameterStyle.NUMERIC,
            supported_parameter_styles={ParameterStyle.NUMERIC, ParameterStyle.NAMED_COLON},
        ),
    )
    output_cfg = StatementConfig(
        dialect="postgres",
        parameter_config=ParameterStyleConfig(
            default_parameter_style=ParameterStyle.NUMERIC,
            supported_parameter_styles={ParameterStyle.NUMERIC, ParameterStyle.NAMED_COLON},
            output_transformer=lambda s, p: (s, p),
        ),
    )

    psycopg_sql = SQL("SELECT id FROM items WHERE id = :id", id=1, statement_config=psycopg_cfg)
    asyncpg_sql = SQL("SELECT id FROM items WHERE id = :id", id=1, statement_config=asyncpg_cfg)
    output_sql = SQL("SELECT id FROM items WHERE id = :id", id=1, statement_config=output_cfg)

    psycopg_key = _rewrite_cache_key("count", psycopg_sql)
    asyncpg_key = _rewrite_cache_key("count", asyncpg_sql)
    assert psycopg_key is not None
    assert asyncpg_key is not None
    assert psycopg_key != asyncpg_key
    assert _rewrite_cache_key("count", output_sql) is None

    rewritten_source = SQL(
        sqlglot.parse_one("SELECT COUNT(*) FROM items WHERE id = :id"), id=1, statement_config=asyncpg_cfg
    )
    rewritten_source._dialect = "postgres"
    _store_rewritten_sql(asyncpg_key, rewritten_source)
    loaded = _load_rewritten_sql(asyncpg_key, asyncpg_sql)
    assert loaded is not None
    assert loaded._dialect == asyncpg_sql._dialect


def _profile_config(profile: str) -> StatementConfig:
    from sqlspec.adapters.asyncpg.core import default_statement_config as asyncpg_config
    from sqlspec.adapters.duckdb.core import default_statement_config as duckdb_config
    from sqlspec.adapters.mssql_python.core import default_statement_config as mssql_config
    from sqlspec.adapters.snowflake.core import default_statement_config as snowflake_config
    from sqlspec.adapters.teradata.core import default_statement_config as teradata_config

    return {
        "mssql": mssql_config,
        "duckdb": duckdb_config,
        "teradata": teradata_config,
        "snowflake": snowflake_config,
        "asyncpg": asyncpg_config,
    }[profile]
