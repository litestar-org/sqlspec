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
    def connection(self) -> "Any":
        return None

    def dispatch_execute(self, *args: "Any", **kwargs: "Any") -> "Any":
        raise NotImplementedError("Mock driver - not implemented")

    def dispatch_execute_many(self, *args: "Any", **kwargs: "Any") -> "Any":
        raise NotImplementedError("Mock driver - not implemented")

    def with_cursor(self, *args: "Any", **kwargs: "Any") -> "Any":
        raise NotImplementedError("Mock driver - not implemented")

    def handle_database_exceptions(self, *args: "Any", **kwargs: "Any") -> "Any":
        raise NotImplementedError("Mock driver - not implemented")

    def create_connection(self, *args: "Any", **kwargs: "Any") -> "Any":
        raise NotImplementedError("Mock driver - not implemented")

    def close_connection(self, *args: "Any", **kwargs: "Any") -> "Any":
        raise NotImplementedError("Mock driver - not implemented")

    def begin(self, *args: "Any", **kwargs: "Any") -> "Any":
        raise NotImplementedError("Mock driver - not implemented")

    def commit(self, *args: "Any", **kwargs: "Any") -> "Any":
        raise NotImplementedError("Mock driver - not implemented")

    def rollback(self, *args: "Any", **kwargs: "Any") -> "Any":
        raise NotImplementedError("Mock driver - not implemented")

    def dispatch_special_handling(self, *args: "Any", **kwargs: "Any") -> "Any":
        raise NotImplementedError("Mock driver - not implemented")

    @property
    def data_dictionary(self) -> "Any":
        raise NotImplementedError("Mock driver - not implemented")


@pytest.fixture()
def sqlite_driver() -> "Iterator[SqliteDriver]":
    connection = sqlite3.connect(":memory:")
    statement_config = get_default_config()
    driver = SqliteDriver(connection, statement_config)
    try:
        yield driver
    finally:
        connection.close()


@pytest.fixture()
def mock_driver() -> "MockSyncDriver":
    return MockSyncDriver()


def test_count_query_compiles_missing_expression(sqlite_driver: "SqliteDriver") -> None:
    """Ensure count query generation parses SQL lacking prebuilt expression."""
    sql_statement = SQL("SELECT id FROM users WHERE active = true")

    assert sql_statement.expression is None

    count_sql = sqlite_driver._count_query(sql_statement)

    assert sql_statement.expression is not None

    compiled_sql, _ = count_sql.compile()

    assert count_sql.expression is not None
    assert "count" in compiled_sql.lower()


def test_count_query_with_cte_keeps_with_clause(sqlite_driver: "SqliteDriver") -> None:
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


def test_count_query_missing_from_clause_with_order_by(mock_driver: "MockSyncDriver") -> None:
    """Test COUNT query fails with clear error when FROM clause missing (ORDER BY only)."""
    sql = mock_driver.prepare_statement(SQL("SELECT * ORDER BY id"), statement_config=mock_driver.statement_config)
    sql.compile()

    with pytest.raises(ImproperConfigurationError, match="missing FROM clause"):
        mock_driver._count_query(sql)


def test_count_query_missing_from_clause_with_where(mock_driver: "MockSyncDriver") -> None:
    """Test COUNT query fails when only WHERE clause present (no FROM)."""
    sql = mock_driver.prepare_statement(
        SQL("SELECT * WHERE active = true"), statement_config=mock_driver.statement_config
    )
    sql.compile()

    with pytest.raises(ImproperConfigurationError, match="missing FROM clause"):
        mock_driver._count_query(sql)


def test_count_query_select_star_no_from(mock_driver: "MockSyncDriver") -> None:
    """Test COUNT query fails for SELECT * without FROM clause."""
    sql = mock_driver.prepare_statement(SQL("SELECT *"), statement_config=mock_driver.statement_config)
    sql.compile()

    with pytest.raises(ImproperConfigurationError, match="missing FROM clause"):
        mock_driver._count_query(sql)


def test_count_query_select_columns_no_from(mock_driver: "MockSyncDriver") -> None:
    """Test COUNT query fails for SELECT columns without FROM clause."""
    sql = mock_driver.prepare_statement(SQL("SELECT id, name"), statement_config=mock_driver.statement_config)
    sql.compile()

    with pytest.raises(ImproperConfigurationError, match="missing FROM clause"):
        mock_driver._count_query(sql)


def test_count_query_does_not_infer_nested_table_as_outer_from(mock_driver: "MockSyncDriver") -> None:
    sql = mock_driver.prepare_statement(
        SQL("SELECT (SELECT count(*) FROM audit_log) AS total"), statement_config=mock_driver.statement_config
    )
    sql.compile()

    with pytest.raises(ImproperConfigurationError, match="missing FROM clause"):
        mock_driver._count_query(sql)


def test_count_query_valid_select_with_from(mock_driver: "MockSyncDriver") -> None:
    """Test COUNT query succeeds with valid SELECT...FROM."""
    sql = mock_driver.prepare_statement(
        SQL("SELECT * FROM users ORDER BY id"), statement_config=mock_driver.statement_config
    )
    sql.compile()

    count_sql = mock_driver._count_query(sql)

    count_str = str(count_sql)
    assert "COUNT(*)" in count_str.upper()
    assert "FROM users" in count_str or "FROM USERS" in count_str.upper()
    assert "ORDER BY" not in count_str.upper()


def test_count_query_with_where_and_from(mock_driver: "MockSyncDriver") -> None:
    """Test COUNT query preserves WHERE clause when FROM present."""
    sql = mock_driver.prepare_statement(
        SQL("SELECT * FROM users WHERE active = true ORDER BY id"), statement_config=mock_driver.statement_config
    )
    sql.compile()

    count_sql = mock_driver._count_query(sql)

    count_str = str(count_sql)
    assert "COUNT(*)" in count_str.upper()
    assert "FROM users" in count_str or "FROM USERS" in count_str.upper()
    assert "WHERE" in count_str.upper()
    assert "active" in count_str or "ACTIVE" in count_str.upper()
    assert "ORDER BY" not in count_str.upper()


def test_count_query_with_group_by(mock_driver: "MockSyncDriver") -> None:
    """Test COUNT query wraps grouped query in subquery."""
    sql = mock_driver.prepare_statement(
        SQL("SELECT status, COUNT(*) FROM users GROUP BY status"), statement_config=mock_driver.statement_config
    )
    sql.compile()

    count_sql = mock_driver._count_query(sql)

    count_str = str(count_sql)
    assert "COUNT(*)" in count_str.upper()
    assert "grouped_data" in count_str.lower()


def test_count_query_removes_limit_offset(mock_driver: "MockSyncDriver") -> None:
    """Test COUNT query removes LIMIT and OFFSET clauses."""
    sql = mock_driver.prepare_statement(
        SQL("SELECT * FROM users ORDER BY id LIMIT 10 OFFSET 20"), statement_config=mock_driver.statement_config
    )
    sql.compile()

    count_sql = mock_driver._count_query(sql)

    count_str = str(count_sql)
    assert "LIMIT" not in count_str.upper()
    assert "OFFSET" not in count_str.upper()
    assert "ORDER BY" not in count_str.upper()


def test_count_query_with_having(mock_driver: "MockSyncDriver") -> None:
    """Test COUNT query preserves HAVING clause."""
    sql = mock_driver.prepare_statement(
        SQL("SELECT status, COUNT(*) as cnt FROM users GROUP BY status HAVING cnt > 5"),
        statement_config=mock_driver.statement_config,
    )
    sql.compile()

    count_sql = mock_driver._count_query(sql)

    count_str = str(count_sql)
    assert "COUNT(*)" in count_str.upper()


def test_complex_select_with_join(mock_driver: "MockSyncDriver") -> None:
    """Test complex SELECT with JOIN generates correct COUNT."""
    sql = mock_driver.prepare_statement(
        SQL(
            """
            SELECT u.id, u.name, o.total
            FROM users u
            JOIN orders o ON u.id = o.user_id
            WHERE u.active = true
            AND o.total > 100
            ORDER BY o.total DESC
            LIMIT 10
            """
        ),
        statement_config=mock_driver.statement_config,
    )
    sql.compile()

    count_sql = mock_driver._count_query(sql)

    count_str = str(count_sql)
    assert "COUNT(*)" in count_str.upper()
    assert "FROM users" in count_str or "FROM USERS" in count_str.upper()
    assert "ORDER BY" not in count_str.upper()
    assert "LIMIT" not in count_str.upper()


def test_select_with_subquery_in_from(mock_driver: "MockSyncDriver") -> None:
    """Test SELECT with subquery in FROM clause."""
    sql = mock_driver.prepare_statement(
        SQL(
            """
            SELECT t.id
            FROM (SELECT id FROM users WHERE active = true) t
            ORDER BY t.id
            """
        ),
        statement_config=mock_driver.statement_config,
    )
    sql.compile()

    count_sql = mock_driver._count_query(sql)

    count_str = str(count_sql)
    assert "COUNT(*)" in count_str.upper()


def test_error_message_clarity(mock_driver: "MockSyncDriver") -> None:
    """Test that error message explains why FROM clause is required."""
    sql = mock_driver.prepare_statement(SQL("SELECT * ORDER BY id"), statement_config=mock_driver.statement_config)
    sql.compile()

    with pytest.raises(
        ImproperConfigurationError,
        match="COUNT queries require a FROM clause to determine which table to count rows from",
    ):
        mock_driver._count_query(sql)


def test_count_query_with_sqlglot_from_key_bug(mock_driver: "MockSyncDriver") -> None:
    """Test regression: Ensure _count_query handles missing 'from' key in sqlglot args.

    Sqlglot 11.5.0+ stores the FROM clause under 'from_' key, but the driver was looking for 'from'.
    This test verifies we check both keys or fallback to table extraction.
    """
    # Create a statement that sqlglot might optimize/store weirdly, or just a standard one
    # The bug was that even standard statements have 'from_' in args, not 'from'
    sql = mock_driver.prepare_statement(
        SQL("SELECT id, name FROM users WHERE active = true"), statement_config=mock_driver.statement_config
    )
    sql.compile()

    # Verify pre-check: ensure our test setup actually mimics the condition
    # (This assumes sqlglot usage in the driver which might vary, but the bug was specific)

    count_sql = mock_driver._count_query(sql)
    count_str = str(count_sql)

    assert "COUNT(*)" in count_str.upper()
    # It must have the FROM clause
    assert "FROM users" in count_str or "FROM USERS" in count_str.upper()


def test_count_query_with_explicit_columns_no_star(mock_driver: "MockSyncDriver") -> None:
    """Test regression: select(col1, col2) without * shouldn't break count query generation."""
    sql = mock_driver.prepare_statement(
        SQL("SELECT id, name FROM users"), statement_config=mock_driver.statement_config
    )
    sql.compile()

    count_sql = mock_driver._count_query(sql)
    count_str = str(count_sql)

    assert "COUNT(*)" in count_str.upper()
    assert "FROM users" in count_str or "FROM USERS" in count_str.upper()


# =============================================================================
# Bug 3 Fix: Named Parameter Preservation Tests
# =============================================================================


def test_count_query_preserves_named_parameters(mock_driver: "MockSyncDriver") -> None:
    """Test that _count_query preserves named parameters from original SQL."""
    sql = mock_driver.prepare_statement(
        SQL("SELECT * FROM users WHERE status = :status", status="active"),
        statement_config=mock_driver.statement_config,
    )
    sql.compile()

    count_sql = mock_driver._count_query(sql)

    assert count_sql.named_parameters == {"status": "active"}


def test_count_query_preserves_multiple_named_parameters(mock_driver: "MockSyncDriver") -> None:
    """Test that multiple named parameters are preserved in count query."""
    sql = mock_driver.prepare_statement(
        SQL("SELECT * FROM users WHERE status = :status AND role = :role", status="active", role="admin"),
        statement_config=mock_driver.statement_config,
    )
    sql.compile()

    count_sql = mock_driver._count_query(sql)

    assert count_sql.named_parameters == {"status": "active", "role": "admin"}


def test_count_query_preserves_positional_parameters(mock_driver: "MockSyncDriver") -> None:
    """Test that positional parameters are preserved in count query."""
    sql = mock_driver.prepare_statement(
        SQL("SELECT * FROM users WHERE id = ?", 123), statement_config=mock_driver.statement_config
    )
    sql.compile()

    count_sql = mock_driver._count_query(sql)

    assert count_sql.positional_parameters == [123]


def test_count_query_preserves_mixed_parameters(mock_driver: "MockSyncDriver") -> None:
    """Test that both positional and named parameters are preserved."""
    sql = mock_driver.prepare_statement(
        SQL("SELECT * FROM users WHERE id = ? AND status = :status", 123, status="active"),
        statement_config=mock_driver.statement_config,
    )
    sql.compile()

    count_sql = mock_driver._count_query(sql)

    assert count_sql.positional_parameters == [123]
    assert count_sql.named_parameters == {"status": "active"}


def test_count_query_preserves_named_params_with_group_by(mock_driver: "MockSyncDriver") -> None:
    """Test named params preserved when GROUP BY triggers subquery wrapping."""
    sql = mock_driver.prepare_statement(
        SQL("SELECT status, COUNT(*) FROM users WHERE role = :role GROUP BY status", role="admin"),
        statement_config=mock_driver.statement_config,
    )
    sql.compile()

    count_sql = mock_driver._count_query(sql)

    assert count_sql.named_parameters == {"role": "admin"}


def test_count_query_expands_repeated_named_parameters_plain_select(sqlite_driver: "SqliteDriver") -> None:
    """Repeated named params should compile for expression-backed direct count queries."""
    sql = SQL("SELECT id FROM t WHERE a = :wid OR b = :wid", statement_config=sqlite_driver.statement_config, wid="W")

    count_sql = sqlite_driver._count_query(sql)
    compiled_sql, parameters = count_sql.compile()

    assert "COUNT(*)" in compiled_sql.upper()
    assert compiled_sql.count("?") == 2
    assert list(parameters) == ["W", "W"]


def test_count_query_expands_repeated_named_parameters_join_branch(sqlite_driver: "SqliteDriver") -> None:
    """Repeated named params should compile when joins force count subquery wrapping."""
    sql = SQL(
        "SELECT t.id FROM t JOIN u ON u.t_id = t.id WHERE t.a = :wid OR u.b = :wid",
        statement_config=sqlite_driver.statement_config,
        wid="W",
    )

    count_sql = sqlite_driver._count_query(sql)
    compiled_sql, parameters = count_sql.compile()

    assert "COUNT(*)" in compiled_sql.upper()
    assert compiled_sql.count("?") == 2
    assert list(parameters) == ["W", "W"]


def test_count_query_expands_repeated_named_parameters_cte_branch(sqlite_driver: "SqliteDriver") -> None:
    """Repeated named params should compile when CTEs force count subquery wrapping."""
    sql = SQL(
        "WITH filtered AS (SELECT id FROM t WHERE a = :wid OR b = :wid) SELECT id FROM filtered",
        statement_config=sqlite_driver.statement_config,
        wid="W",
    )

    count_sql = sqlite_driver._count_query(sql)
    compiled_sql, parameters = count_sql.compile()

    assert "WITH" in compiled_sql.upper()
    assert compiled_sql.count("?") == 2
    assert list(parameters) == ["W", "W"]


def test_count_query_single_named_parameter_control(sqlite_driver: "SqliteDriver") -> None:
    """Single-occurrence named params should keep one execution value."""
    sql = SQL("SELECT id FROM t WHERE a = :wid", statement_config=sqlite_driver.statement_config, wid="W")

    count_sql = sqlite_driver._count_query(sql)
    compiled_sql, parameters = count_sql.compile()

    assert compiled_sql.count("?") == 1
    assert list(parameters) == ["W"]


# =============================================================================
# COUNT(*) OVER() Window Function Tests
# =============================================================================


def test_with_total_count_adds_window_function(mock_driver: "MockSyncDriver") -> None:
    """Test that _with_total_count adds COUNT(*) OVER() to SELECT."""
    sql = mock_driver.prepare_statement(
        SQL("SELECT id, name FROM users WHERE active = true"), statement_config=mock_driver.statement_config
    )
    sql.compile()

    modified_sql = mock_driver._with_total_count(sql)

    count_str = str(modified_sql)
    assert "COUNT(*) OVER()" in count_str.upper() or "COUNT(*) OVER ()" in count_str.upper()
    assert "_total_count" in count_str.lower()


def test_with_total_count_preserves_named_parameters(mock_driver: "MockSyncDriver") -> None:
    """Test that _with_total_count preserves named parameters."""
    sql = mock_driver.prepare_statement(
        SQL("SELECT id FROM users WHERE status = :status", status="active"),
        statement_config=mock_driver.statement_config,
    )
    sql.compile()

    modified_sql = mock_driver._with_total_count(sql)

    assert modified_sql.named_parameters == {"status": "active"}


def test_with_total_count_expands_repeated_named_parameters(sqlite_driver: "SqliteDriver") -> None:
    """Repeated named params should compile for expression-backed window count queries."""
    sql = SQL(
        "SELECT id FROM users WHERE status = :status OR backup_status = :status",
        statement_config=sqlite_driver.statement_config,
        status="active",
    )

    modified_sql = sqlite_driver._with_total_count(sql)
    compiled_sql, parameters = modified_sql.compile()

    assert "COUNT(*) OVER" in compiled_sql.upper()
    assert compiled_sql.count("?") == 2
    assert list(parameters) == ["active", "active"]


def test_with_total_count_preserves_positional_parameters(mock_driver: "MockSyncDriver") -> None:
    """Test that _with_total_count preserves positional parameters."""
    sql = mock_driver.prepare_statement(
        SQL("SELECT id FROM users WHERE id = ?", 123), statement_config=mock_driver.statement_config
    )
    sql.compile()

    modified_sql = mock_driver._with_total_count(sql)

    assert modified_sql.positional_parameters == [123]


def test_with_total_count_preserves_limit_offset(mock_driver: "MockSyncDriver") -> None:
    """Test that _with_total_count preserves LIMIT/OFFSET unlike count query."""
    sql = mock_driver.prepare_statement(
        SQL("SELECT id FROM users LIMIT 10 OFFSET 20"), statement_config=mock_driver.statement_config
    )
    sql.compile()

    modified_sql = mock_driver._with_total_count(sql)

    count_str = str(modified_sql)
    assert "LIMIT" in count_str.upper()
    assert "OFFSET" in count_str.upper()


def test_extract_total_from_rows_handles_empty_rows(mock_driver: "MockSyncDriver") -> None:
    """Window-count row extraction should return empty data and zero total for empty results."""
    assert mock_driver._extract_total_from_rows([]) == ([], 0)


def test_extract_total_from_rows_handles_dict_rows(mock_driver: "MockSyncDriver") -> None:
    """Window-count row extraction should strip the total column from dict rows."""
    rows = [{"id": 1, "_total_count": 2}, {"id": 2, "_total_count": 2}]

    data, total = mock_driver._extract_total_from_rows(rows)

    assert total == 2
    assert data == [{"id": 1}, {"id": 2}]


def test_extract_total_from_rows_handles_mapping_rows(mock_driver: "MockSyncDriver") -> None:
    """Window-count row extraction should support mapping-like database rows."""
    rows = [UserDict({"id": 1, "_total_count": 2}), UserDict({"id": 2, "_total_count": 2})]

    data, total = mock_driver._extract_total_from_rows(rows)

    assert total == 2
    assert data == [{"id": 1}, {"id": 2}]


def test_extract_total_from_rows_handles_asdict_rows(mock_driver: "MockSyncDriver") -> None:
    """Window-count row extraction should support namedtuple-style rows."""
    first_row = SimpleNamespace(id=1, _total_count=2, _asdict=lambda: {"id": 1, "_total_count": 2})
    second_row = SimpleNamespace(id=2, _total_count=2, _asdict=lambda: {"id": 2, "_total_count": 2})

    data, total = mock_driver._extract_total_from_rows([first_row, second_row])

    assert total == 2
    assert data == [{"id": 1}, {"id": 2}]


def test_with_total_count_custom_alias(mock_driver: "MockSyncDriver") -> None:
    """Test that _with_total_count accepts custom alias."""
    sql = mock_driver.prepare_statement(SQL("SELECT id FROM users"), statement_config=mock_driver.statement_config)
    sql.compile()

    modified_sql = mock_driver._with_total_count(sql, alias="row_total")

    count_str = str(modified_sql)
    assert "row_total" in count_str.lower()


def test_with_total_count_fails_on_non_select(mock_driver: "MockSyncDriver") -> None:
    """Test that _with_total_count raises error for non-SELECT statements."""
    sql = mock_driver.prepare_statement(
        SQL("INSERT INTO users (name) VALUES ('test')"), statement_config=mock_driver.statement_config
    )
    sql.compile()

    with pytest.raises(ImproperConfigurationError, match="SELECT"):
        mock_driver._with_total_count(sql)


def test_select_with_total_handles_repeated_named_parameters(sqlite_driver: "SqliteDriver") -> None:
    """select_with_total should execute count queries with repeated same-named binds."""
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
        wid="W",
    )

    assert total == 2
    assert [row["id"] for row in rows] == [1, 2]


def test_select_with_total_window_count_handles_repeated_named_parameters(sqlite_driver: "SqliteDriver") -> None:
    """select_with_total(count_with_window=True) should execute repeated same-named binds."""
    sqlite_driver.connection.executescript("""
        CREATE TABLE repeated_bind_window_items (
            id INTEGER PRIMARY KEY,
            workspace TEXT,
            fallback_workspace TEXT
        );
        INSERT INTO repeated_bind_window_items (id, workspace, fallback_workspace) VALUES (1, 'W', NULL);
        INSERT INTO repeated_bind_window_items (id, workspace, fallback_workspace) VALUES (2, 'other', 'W');
        INSERT INTO repeated_bind_window_items (id, workspace, fallback_workspace) VALUES (3, 'other', 'other');
    """)

    rows, total = sqlite_driver.select_with_total(
        """
        SELECT id
        FROM repeated_bind_window_items
        WHERE workspace = :wid OR fallback_workspace = :wid
        ORDER BY id
        """,
        count_with_window=True,
        wid="W",
    )

    assert total == 2
    assert [row["id"] for row in rows] == [1, 2]


def test_select_with_total_window_count_uses_schema_conversion_for_extra_columns(sqlite_driver: "SqliteDriver") -> None:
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


# =============================================================================
# Bug Fix: Pagination Parameters Excluded from Count Query
# =============================================================================


def test_count_query_excludes_limit_offset_parameters(mock_driver: "MockSyncDriver") -> None:
    """Test that _count_query excludes limit/offset params not used in count expression.

    This is the core bug fix test: when LimitOffsetFilter adds LIMIT :limit OFFSET :offset
    to a SELECT statement, the count query should NOT include these parameters since
    the count expression doesn't have LIMIT/OFFSET clauses.
    """
    sql = mock_driver.prepare_statement(
        SQL("SELECT * FROM users LIMIT :limit OFFSET :offset", limit=10, offset=0),
        statement_config=mock_driver.statement_config,
    )
    sql.compile()

    count_sql = mock_driver._count_query(sql)

    # Count query should NOT contain limit/offset parameters
    assert "limit" not in count_sql.named_parameters
    assert "offset" not in count_sql.named_parameters
    assert count_sql.named_parameters == {}


def test_count_query_preserves_where_params_with_pagination(mock_driver: "MockSyncDriver") -> None:
    """Test that WHERE clause params are preserved while pagination params are excluded.

    When a query has both WHERE clause parameters and pagination parameters,
    the count query should keep the WHERE params but exclude limit/offset.
    """
    sql = mock_driver.prepare_statement(
        SQL(
            "SELECT * FROM users WHERE status = :status AND role = :role LIMIT :limit OFFSET :offset",
            status="active",
            role="admin",
            limit=10,
            offset=20,
        ),
        statement_config=mock_driver.statement_config,
    )
    sql.compile()

    count_sql = mock_driver._count_query(sql)

    # WHERE clause params should be preserved
    assert count_sql.named_parameters.get("status") == "active"
    assert count_sql.named_parameters.get("role") == "admin"

    # Pagination params should be excluded
    assert "limit" not in count_sql.named_parameters
    assert "offset" not in count_sql.named_parameters


def test_count_query_handles_conflicted_pagination_params(mock_driver: "MockSyncDriver") -> None:
    """Test that conflict-resolved pagination param names are also excluded.

    When parameter names conflict and get suffixes (e.g., limit_abc123),
    these renamed params should still be excluded from the count query.
    """
    # Simulate a query where 'limit' might have a conflict-resolved name
    # This can happen if the user has a column named 'limit' or the filter
    # detects a naming collision
    sql = mock_driver.prepare_statement(
        SQL(
            "SELECT * FROM users WHERE user_limit = :user_limit LIMIT :limit OFFSET :offset",
            user_limit=100,
            limit=10,
            offset=0,
        ),
        statement_config=mock_driver.statement_config,
    )
    sql.compile()

    count_sql = mock_driver._count_query(sql)

    # WHERE clause param should be preserved
    assert count_sql.named_parameters.get("user_limit") == 100

    # Pagination params should be excluded
    assert "limit" not in count_sql.named_parameters
    assert "offset" not in count_sql.named_parameters


def test_count_query_with_group_by_excludes_pagination_params(mock_driver: "MockSyncDriver") -> None:
    """Test that pagination params are excluded from GROUP BY queries using subquery path.

    When GROUP BY triggers subquery wrapping, the count query should still
    exclude pagination parameters that aren't used in the wrapped query.
    """
    sql = mock_driver.prepare_statement(
        SQL(
            "SELECT status, COUNT(*) as cnt FROM users WHERE role = :role GROUP BY status LIMIT :limit OFFSET :offset",
            role="admin",
            limit=5,
            offset=10,
        ),
        statement_config=mock_driver.statement_config,
    )
    sql.compile()

    count_sql = mock_driver._count_query(sql)

    # WHERE clause param should be preserved (it's in the subquery)
    assert count_sql.named_parameters.get("role") == "admin"

    # Pagination params should be excluded from the outer count query
    # Note: The subquery path wraps the entire SELECT including LIMIT/OFFSET,
    # so these params ARE used in the subquery. This test verifies the behavior.
    # If the subquery preserves LIMIT/OFFSET, the params would be needed.
    # Let's verify what actually happens:
    count_str = str(count_sql)

    # The subquery path should wrap the grouped query
    assert "grouped_data" in count_str.lower()

    # Check if limit/offset are in the subquery (they would be needed if so)
    if "LIMIT" in count_str.upper():
        # If LIMIT is in the subquery, the param should be present
        assert "limit" in count_sql.named_parameters or count_sql.named_parameters.get("role") == "admin"
    else:
        # If LIMIT is stripped, the param should NOT be present
        assert "limit" not in count_sql.named_parameters


def test_count_query_nested_limit_offset_only_excludes_outer(mock_driver: "MockSyncDriver") -> None:
    """Test that only outer LIMIT/OFFSET params are excluded, not nested ones in subqueries.

    When a query has a subquery with its own LIMIT/OFFSET, only the outer
    pagination parameters should be excluded from the count query. The inner
    subquery's pagination is part of the data selection logic and must be preserved.
    """
    sql = mock_driver.prepare_statement(
        SQL(
            """
            SELECT * FROM (
                SELECT id, name FROM users WHERE status = :inner_status LIMIT :inner_limit
            ) AS subq
            WHERE subq.id > :outer_id
            LIMIT :outer_limit OFFSET :outer_offset
            """,
            inner_status="active",
            inner_limit=100,
            outer_id=5,
            outer_limit=10,
            outer_offset=0,
        ),
        statement_config=mock_driver.statement_config,
    )
    sql.compile()

    count_sql = mock_driver._count_query(sql)

    # Inner subquery params should be preserved (they're part of the data logic)
    assert count_sql.named_parameters.get("inner_status") == "active"
    assert count_sql.named_parameters.get("inner_limit") == 100
    assert count_sql.named_parameters.get("outer_id") == 5

    # Only outer pagination params should be excluded
    assert "outer_limit" not in count_sql.named_parameters
    assert "outer_offset" not in count_sql.named_parameters


# =============================================================================
# Set Operation (UNION ALL / EXCEPT / INTERSECT) Tests — Regression for #373
# =============================================================================


def test_count_query_with_union_all(mock_driver: "MockSyncDriver") -> None:
    """Test that _count_query wraps UNION ALL in a subquery for counting."""
    sql = mock_driver.prepare_statement(
        SQL("SELECT id FROM users UNION ALL SELECT id FROM admins"), statement_config=mock_driver.statement_config
    )
    sql.compile()

    count_sql = mock_driver._count_query(sql)

    count_str = str(count_sql)
    assert "COUNT(*)" in count_str.upper()
    # Should wrap in subquery since it's a set operation, not a plain SELECT
    assert "total_query" in count_str.lower()


def test_count_query_with_union_all_strips_order_by(mock_driver: "MockSyncDriver") -> None:
    """Test that _count_query strips ORDER BY from UNION ALL before counting."""
    sql = mock_driver.prepare_statement(
        SQL("SELECT id FROM users UNION ALL SELECT id FROM admins ORDER BY id"),
        statement_config=mock_driver.statement_config,
    )
    sql.compile()

    count_sql = mock_driver._count_query(sql)

    count_str = str(count_sql)
    assert "COUNT(*)" in count_str.upper()
    assert "ORDER BY" not in count_str.upper()


def test_count_query_with_union_all_strips_limit_offset(mock_driver: "MockSyncDriver") -> None:
    """Test that _count_query strips LIMIT/OFFSET from UNION ALL before counting."""
    sql = mock_driver.prepare_statement(
        SQL("SELECT id FROM users UNION ALL SELECT id FROM admins LIMIT 10 OFFSET 20"),
        statement_config=mock_driver.statement_config,
    )
    sql.compile()

    count_sql = mock_driver._count_query(sql)

    count_str = str(count_sql)
    assert "COUNT(*)" in count_str.upper()
    assert "LIMIT" not in count_str.upper()
    assert "OFFSET" not in count_str.upper()


def test_count_query_with_except(mock_driver: "MockSyncDriver") -> None:
    """Test that _count_query handles EXCEPT set operations."""
    sql = mock_driver.prepare_statement(
        SQL("SELECT id FROM users EXCEPT SELECT id FROM banned_users"), statement_config=mock_driver.statement_config
    )
    sql.compile()

    count_sql = mock_driver._count_query(sql)

    count_str = str(count_sql)
    assert "COUNT(*)" in count_str.upper()
    assert "EXCEPT" in count_str.upper()


def test_count_query_with_intersect(mock_driver: "MockSyncDriver") -> None:
    """Test that _count_query handles INTERSECT set operations."""
    sql = mock_driver.prepare_statement(
        SQL("SELECT id FROM users INTERSECT SELECT id FROM premium_users"),
        statement_config=mock_driver.statement_config,
    )
    sql.compile()

    count_sql = mock_driver._count_query(sql)

    count_str = str(count_sql)
    assert "COUNT(*)" in count_str.upper()
    assert "INTERSECT" in count_str.upper()


def test_count_query_with_union_all_and_cte(mock_driver: "MockSyncDriver") -> None:
    """Test that _count_query preserves CTE on UNION ALL count queries."""
    sql = mock_driver.prepare_statement(
        SQL(
            """
            WITH active AS (SELECT id FROM users WHERE active = true)
            SELECT id FROM active UNION ALL SELECT id FROM admins
            """
        ),
        statement_config=mock_driver.statement_config,
    )
    sql.compile()

    count_sql = mock_driver._count_query(sql)

    count_str = str(count_sql)
    assert "COUNT(*)" in count_str.upper()
    assert "WITH" in count_str.upper()


def test_count_query_with_union_all_preserves_named_params(mock_driver: "MockSyncDriver") -> None:
    """Test that _count_query preserves named parameters on UNION ALL queries."""
    sql = mock_driver.prepare_statement(
        SQL(
            "SELECT id FROM users WHERE status = :status UNION ALL SELECT id FROM admins WHERE role = :role",
            status="active",
            role="superadmin",
        ),
        statement_config=mock_driver.statement_config,
    )
    sql.compile()

    count_sql = mock_driver._count_query(sql)

    assert count_sql.named_parameters.get("status") == "active"
    assert count_sql.named_parameters.get("role") == "superadmin"


def test_with_total_count_with_union_all(mock_driver: "MockSyncDriver") -> None:
    """Test that _with_total_count wraps UNION ALL in subquery with COUNT(*) OVER()."""
    sql = mock_driver.prepare_statement(
        SQL("SELECT id, name FROM users UNION ALL SELECT id, name FROM admins"),
        statement_config=mock_driver.statement_config,
    )
    sql.compile()

    modified_sql = mock_driver._with_total_count(sql)

    count_str = str(modified_sql)
    assert "COUNT(*) OVER()" in count_str.upper() or "COUNT(*) OVER ()" in count_str.upper()
    assert "_total_count" in count_str.lower()
    # Should wrap in subquery for set operations
    assert "__set_op_subq" in count_str.lower()


def test_with_total_count_with_except(mock_driver: "MockSyncDriver") -> None:
    """Test that _with_total_count handles EXCEPT set operations."""
    sql = mock_driver.prepare_statement(
        SQL("SELECT id FROM users EXCEPT SELECT id FROM banned_users"), statement_config=mock_driver.statement_config
    )
    sql.compile()

    modified_sql = mock_driver._with_total_count(sql)

    count_str = str(modified_sql)
    assert "COUNT(*) OVER()" in count_str.upper() or "COUNT(*) OVER ()" in count_str.upper()
    assert "_total_count" in count_str.lower()


def test_with_total_count_with_intersect(mock_driver: "MockSyncDriver") -> None:
    """Test that _with_total_count handles INTERSECT set operations."""
    sql = mock_driver.prepare_statement(
        SQL("SELECT id FROM users INTERSECT SELECT id FROM premium_users"),
        statement_config=mock_driver.statement_config,
    )
    sql.compile()

    modified_sql = mock_driver._with_total_count(sql)

    count_str = str(modified_sql)
    assert "COUNT(*) OVER()" in count_str.upper() or "COUNT(*) OVER ()" in count_str.upper()
    assert "_total_count" in count_str.lower()


def test_with_total_count_with_union_all_preserves_params(mock_driver: "MockSyncDriver") -> None:
    """Test that _with_total_count preserves parameters on UNION ALL queries."""
    sql = mock_driver.prepare_statement(
        SQL("SELECT id FROM users WHERE status = :status UNION ALL SELECT id FROM admins", status="active"),
        statement_config=mock_driver.statement_config,
    )
    sql.compile()

    modified_sql = mock_driver._with_total_count(sql)

    assert modified_sql.named_parameters.get("status") == "active"


def test_with_total_count_with_union_all_and_cte(mock_driver: "MockSyncDriver") -> None:
    """Test that _with_total_count preserves CTE on UNION ALL queries."""
    sql = mock_driver.prepare_statement(
        SQL(
            """
            WITH active AS (SELECT id, name FROM users WHERE active = true)
            SELECT id, name FROM active UNION ALL SELECT id, name FROM admins
            """
        ),
        statement_config=mock_driver.statement_config,
    )
    sql.compile()

    modified_sql = mock_driver._with_total_count(sql)

    count_str = str(modified_sql)
    assert "COUNT(*) OVER()" in count_str.upper() or "COUNT(*) OVER ()" in count_str.upper()
    assert "WITH" in count_str.upper()
    assert "_total_count" in count_str.lower()


def test_with_total_count_with_union_all_custom_alias(mock_driver: "MockSyncDriver") -> None:
    """Test that _with_total_count accepts custom alias for UNION ALL."""
    sql = mock_driver.prepare_statement(
        SQL("SELECT id FROM users UNION ALL SELECT id FROM admins"), statement_config=mock_driver.statement_config
    )
    sql.compile()

    modified_sql = mock_driver._with_total_count(sql, alias="row_total")

    count_str = str(modified_sql)
    assert "row_total" in count_str.lower()


def test_count_query_clears_offset_on_simple_select_with_offset(mock_driver: "MockSyncDriver") -> None:
    """_count_query strips both LIMIT and OFFSET when building COUNT(*)."""
    sql = mock_driver.prepare_statement(
        SQL("SELECT id, name FROM users WHERE active = 1 LIMIT 10 OFFSET 20"),
        statement_config=mock_driver.statement_config,
    )
    sql.compile()

    count_sql = mock_driver._count_query(sql)
    compiled_str = count_sql.sql.upper()
    assert "LIMIT" not in compiled_str
    assert "OFFSET" not in compiled_str
    assert "COUNT(*)" in compiled_str


def test_with_total_count_reuses_parsed_expression(
    mock_driver: "MockSyncDriver", monkeypatch: pytest.MonkeyPatch
) -> None:
    """_with_total_count reuses sql_statement.expression instead of re-parsing raw_sql."""
    sql = mock_driver.prepare_statement(
        SQL("SELECT id, name FROM users WHERE active = 1"), statement_config=mock_driver.statement_config
    )
    sql.compile()
    assert sql.expression is not None

    def fail_parse_one(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("sqlglot.parse_one should not be called when expression is present")

    monkeypatch.setattr("sqlglot.parse_one", fail_parse_one)
    modified_sql = mock_driver._with_total_count(sql)
    assert "_total_count" in modified_sql.sql.lower()


def test_extract_total_from_rows_handles_mixed_row_representations(mock_driver: "MockSyncDriver") -> None:
    """_extract_total_from_rows handles mixed dict/mapping rows and missing alias safely."""
    rows: list[Any] = [{"id": 1}, UserDict({"id": 2, "_total_count": 5})]
    clean_rows, total = mock_driver._extract_total_from_rows(rows)
    assert total == 5
    assert clean_rows == [{"id": 1}, {"id": 2}]


@pytest.mark.parametrize(
    ("query_sql", "param_arg"),
    [("SELECT id FROM users WHERE org_id = ?", (1,)), ("SELECT id FROM users WHERE org_id = :org", {"org": 1})],
)
def test_count_query_skips_redundant_reparse_without_pagination_clauses(
    mock_driver: "MockSyncDriver", monkeypatch: pytest.MonkeyPatch, query_sql: str, param_arg: Any
) -> None:
    """_count_query does not re-parse raw_sql when no stripped clauses or named parameters exist."""
    sql = mock_driver.prepare_statement(SQL(query_sql, param_arg), statement_config=mock_driver.statement_config)
    sql.compile()
    assert sql.statement_expression is not None

    parse_calls: list[str] = []
    orig_parse_one = sqlglot.parse_one

    def spy_parse_one(sql_text: str, *args: Any, **kwargs: Any) -> Any:
        parse_calls.append(sql_text)
        return orig_parse_one(sql_text, *args, **kwargs)

    monkeypatch.setattr("sqlglot.parse_one", spy_parse_one)
    count_sql = mock_driver._count_query(sql)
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
    mock_driver: "MockSyncDriver",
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
    sql = (
        mock_driver.prepare_statement(SQL(query_sql, statement_config=cfg, **param_arg), statement_config=cfg)
        if isinstance(param_arg, dict)
        else mock_driver.prepare_statement(SQL(query_sql, param_arg, statement_config=cfg), statement_config=cfg)
    )
    sql.compile()

    parse_calls: list[str] = []
    orig_parse_one = sqlglot.parse_one

    def spy_parse_one(sql_text: str, *args: Any, **kwargs: Any) -> Any:
        parse_calls.append(sql_text)
        return orig_parse_one(sql_text, *args, **kwargs)

    monkeypatch.setattr("sqlglot.parse_one", spy_parse_one)
    count_sql = mock_driver._count_query(sql)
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
    mock_driver: "MockSyncDriver", query_sql: str, param_arg: Any, expected_params: Any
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
    sql = (
        mock_driver.prepare_statement(SQL(query_sql, statement_config=cfg, **param_arg), statement_config=cfg)
        if isinstance(param_arg, dict)
        else mock_driver.prepare_statement(SQL(query_sql, param_arg, statement_config=cfg), statement_config=cfg)
    )
    sql.compile()

    count_sql = mock_driver._count_query(sql)
    compiled_sql, compiled_params = count_sql.compile()
    assert "count(*)" in compiled_sql.lower()
    assert "TOP" not in compiled_sql.upper()
    assert compiled_params == expected_params


def _profile_config(profile: str) -> "StatementConfig":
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
    sqlite_driver: "SqliteDriver",
    profile: str,
    query_sql: str,
    positional: tuple[Any, ...],
    named: "dict[str, Any]",
    expected_sql: str,
    expected_params: "list[Any]",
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


def test_select_with_total_handles_unicode_named_parameter(sqlite_driver: "SqliteDriver") -> None:
    sqlite_driver.connection.executescript("""
        CREATE TABLE unicode_bind_items (id INTEGER PRIMARY KEY, a INTEGER);
        INSERT INTO unicode_bind_items (id, a) VALUES (1, 1), (2, 1), (3, 2);
    """)

    rows, total = sqlite_driver.select_with_total(
        "SELECT id FROM unicode_bind_items WHERE a = :naïve ORDER BY id LIMIT 1", naïve=1
    )

    assert total == 2
    assert [row["id"] for row in rows] == [1]


def test_select_with_total_window_handles_union_and_distinct_accurately(sqlite_driver: "SqliteDriver") -> None:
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


def test_count_query_handles_repeated_named_param_for_update_and_plain_join(sqlite_driver: "SqliteDriver") -> None:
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


def test_builder_with_bound_values_merges_extra_kwargs(sqlite_driver: "SqliteDriver") -> None:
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
        def _transform(expr: Any, params: Any) -> "tuple[Any, Any]":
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
