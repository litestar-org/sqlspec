"""Unit tests for sqlspec.core.statement module."""

import logging
from unittest.mock import MagicMock, patch

import pytest
from sqlglot import expressions as exp

from sqlspec.core import (
    SQL,
    CompiledSQL,
    OperationType,
    ParameterProfile,
    ParameterStyle,
    ParameterStyleConfig,
    ProcessedState,
    StatementConfig,
)
from sqlspec.core.filters import LimitOffsetFilter
from sqlspec.core.hashing import hash_filters
from sqlspec.core.parameters._processor import structural_fingerprint
from sqlspec.typing import Empty
from tests.conftest import requires_interpreted

DEFAULT_PARAMETER_CONFIG = ParameterStyleConfig(
    default_parameter_style=ParameterStyle.QMARK, supported_parameter_styles={ParameterStyle.QMARK}
)


@requires_interpreted
def test_sql_parameters_property_returns_processed_parameters() -> None:
    """Test SQL.parameters property returns processed parameters."""
    stmt = SQL("SELECT * FROM users WHERE id = ?", 1)
    with patch("sqlspec.core._pipeline.compile_with_pipeline") as mock_compile:
        mock_compiled = CompiledSQL(
            compiled_sql="SELECT * FROM users WHERE id = ?",
            execution_parameters=[1],
            operation_type="SELECT",
            expression=exp.select("*").from_("users"),
        )
        mock_compile.return_value = mock_compiled
        params = stmt.parameters
        assert params == [1]


def test_sql_parameters_property_fallback_to_original() -> None:
    """Test SQL.parameters property falls back to original parameters when not processed."""
    stmt = SQL("SELECT * FROM users WHERE id = ?", 1)
    assert stmt._processed_state is Empty
    original_params = stmt._positional_parameters
    assert original_params == [1]


@pytest.mark.parametrize(
    "sql_statement,expected_operation_type",
    [
        ("SELECT * FROM users", "SELECT"),
        ("INSERT INTO users (name) VALUES ('john')", "INSERT"),
        ("UPDATE users SET name = 'jane' WHERE id = 1", "UPDATE"),
        ("DELETE FROM users WHERE id = 1", "DELETE"),
        ("WITH cte AS (SELECT * FROM users) SELECT * FROM cte", "SELECT"),
        ("CREATE TABLE users (id INT)", "DDL"),
        ("DROP TABLE users", "DDL"),
        ("EXECUTE sp_procedure", "EXECUTE"),
    ],
    ids=["select", "insert", "update", "delete", "cte", "create", "drop", "execute"],
)
@requires_interpreted
def test_sql_operation_type_detection(sql_statement: str, expected_operation_type: OperationType) -> None:
    """Test SQL operation type detection for various statement types."""
    stmt = SQL(sql_statement)
    with patch("sqlspec.core._pipeline.compile_with_pipeline") as mock_compile:
        mock_compiled = CompiledSQL(
            compiled_sql=sql_statement,
            execution_parameters={},
            operation_type=expected_operation_type,
            expression=MagicMock(),
        )
        mock_compile.return_value = mock_compiled
        stmt.compile()
        assert stmt.operation_type == expected_operation_type


def test_sql_returns_rows_detection() -> None:
    """Test SQL.returns_rows() method for different operation types."""
    select_stmt = SQL("SELECT * FROM users")
    select_stmt._processed_state = ProcessedState(
        compiled_sql="SELECT * FROM users", execution_parameters=[], operation_type="SELECT"
    )
    assert select_stmt.returns_rows() is True
    insert_stmt = SQL("INSERT INTO users (name) VALUES ('john')")
    insert_stmt._processed_state = ProcessedState(
        compiled_sql="INSERT INTO users (name) VALUES ('john')", execution_parameters=[], operation_type="INSERT"
    )
    assert insert_stmt.returns_rows() is False
    returning_stmt = SQL("INSERT INTO users (name) VALUES (:name) RETURNING id", name="alice")
    returning_stmt.compile()
    assert returning_stmt.returns_rows() is True
    assert returning_stmt.is_modifying_operation() is True
    with_stmt = SQL("WITH cte AS (SELECT * FROM users) SELECT * FROM cte")
    with_stmt._processed_state = ProcessedState(
        compiled_sql="WITH cte AS (SELECT * FROM users) SELECT * FROM cte",
        execution_parameters=[],
        operation_type="SELECT",
    )
    assert with_stmt.returns_rows() is True
    show_stmt = SQL("SHOW TABLES")
    show_stmt._processed_state = ProcessedState(
        compiled_sql="SHOW TABLES", execution_parameters=[], operation_type="SELECT"
    )
    assert show_stmt.returns_rows() is True


@pytest.mark.parametrize(
    "sql_text",
    [
        "SELECT 1 UNION ALL SELECT 2",
        "SELECT 1 EXCEPT SELECT 2",
        "SELECT 1 INTERSECT SELECT 1",
        "WITH cte AS (SELECT 1 AS id) SELECT * FROM cte",
    ],
    ids=["union", "except", "intersect", "cte_select"],
)
def test_sql_set_and_cte_operations_detect_as_select(sql_text: str) -> None:
    """Ensure set operations and CTE queries are detected as SELECT and return rows."""
    stmt = SQL(sql_text)
    stmt.compile()
    assert stmt.operation_type == "SELECT"
    assert stmt.returns_rows() is True
    assert stmt.is_modifying_operation() is False


def test_sql_slots_prevent_new_attributes() -> None:
    """Test SQL __slots__ prevent adding new attributes."""
    stmt = SQL("SELECT * FROM users")
    with pytest.raises(AttributeError):
        stmt.new_attribute = "test"


def test_sql_hash_immutability() -> None:
    """Test SQL hash remains consistent (immutability indicator)."""
    stmt = SQL("SELECT * FROM users WHERE id = ?", 1)
    hash1 = hash(stmt)
    hash2 = hash(stmt)
    assert hash1 == hash2


def test_sql_equality_immutability() -> None:
    """Test SQL equality based on immutable attributes."""
    stmt1 = SQL("SELECT * FROM users WHERE id = ?", 1)
    stmt2 = SQL("SELECT * FROM users WHERE id = ?", 1)
    stmt3 = SQL("SELECT * FROM users WHERE id = ?", 2)
    assert stmt1 == stmt2
    assert hash(stmt1) == hash(stmt2)
    assert stmt1 != stmt3
    assert hash(stmt1) != hash(stmt3)


def test_sql_copy_creates_new_instance() -> None:
    """Test SQL.copy() creates new immutable instance."""
    original = SQL("SELECT * FROM users WHERE id = ?", 1)
    copy_stmt = original.copy(parameters=[2])
    assert copy_stmt is not original
    assert copy_stmt._positional_parameters != original._positional_parameters
    assert copy_stmt._raw_sql == original._raw_sql


def test_sql_copy_preserves_processed_state() -> None:
    """Parameter-only copies should preserve processed state when present."""
    original = SQL("SELECT * FROM users WHERE id = ?", 1)
    state = ProcessedState(
        compiled_sql="SELECT * FROM users WHERE id = ?",
        execution_parameters=[1],
        operation_type="SELECT",
        parsed_expression=exp.select("*").from_("users"),
    )
    original._processed_state = state
    copy_stmt = original.copy(parameters=[2])
    assert copy_stmt._processed_state is state


def test_sql_copy_rebinds_parameters_on_compile() -> None:
    """Cached state should rebind execution parameters for copied SQL."""
    original = SQL("SELECT * FROM users WHERE id = ?", 1)
    state = ProcessedState(
        compiled_sql="SELECT * FROM users WHERE id = ?",
        execution_parameters=[1],
        operation_type="SELECT",
        parsed_expression=exp.select("*").from_("users"),
        parameter_profile=ParameterProfile.empty(),
        parameter_fingerprint=structural_fingerprint([1], is_many=False),
    )
    original._processed_state = state
    copy_stmt = original.copy(parameters=[2])
    with patch("sqlspec.core._pipeline.compile_with_pipeline") as mock_compile:
        (sql, params) = copy_stmt.compile()
    assert sql == "SELECT * FROM users WHERE id = ?"
    assert params == [2]
    mock_compile.assert_not_called()


def test_sql_copy_rebinding_preserves_shared_validator_cache() -> None:
    config = StatementConfig()
    validator = config.parameter_validator
    original = SQL("SELECT :value", {"value": 1}, statement_config=config)
    original.compile()
    validator.set_cache_max_size(7)
    metadata_sql = "SELECT :cached_value"
    validator.extract_parameters(metadata_sql)
    before = validator.cache_stats()

    copied = original.copy(parameters={"value": 2})
    assert copied.compile() == ("SELECT ?", (2,))
    assert validator.cache_stats()["max_size"] == 7
    validator.extract_parameters(metadata_sql)
    after = validator.cache_stats()
    assert after["hits"] == before["hits"] + 1
    assert after["misses"] == before["misses"]


@requires_interpreted
def test_sql_copy_recompiles_on_structure_change() -> None:
    """Cached state should be discarded when parameter structure changes."""
    original = SQL("SELECT * FROM users WHERE id = ?", 1)
    state = ProcessedState(
        compiled_sql="SELECT * FROM users WHERE id = ?",
        execution_parameters=[1],
        operation_type="SELECT",
        parsed_expression=exp.select("*").from_("users"),
        parameter_profile=ParameterProfile.empty(),
        parameter_fingerprint=structural_fingerprint([1], is_many=False),
    )
    original._processed_state = state
    copy_stmt = original.copy(parameters=["x"])
    with patch("sqlspec.core._pipeline.compile_with_pipeline") as mock_compile:
        mock_compile.return_value = CompiledSQL(
            compiled_sql="SELECT * FROM users WHERE id = ?",
            execution_parameters=["x"],
            operation_type="SELECT",
            expression=exp.select("*").from_("users"),
        )
        (sql, params) = copy_stmt.compile()
    assert sql == "SELECT * FROM users WHERE id = ?"
    assert params == ["x"]
    mock_compile.assert_called_once()


@requires_interpreted
def test_sql_copy_recompiles_on_filter_change() -> None:
    """Cached state should be discarded when filters change."""
    original = SQL("SELECT * FROM users WHERE id = ?", 1, LimitOffsetFilter(10, 0))
    state = ProcessedState(
        compiled_sql="SELECT * FROM users WHERE id = ?",
        execution_parameters=[1],
        operation_type="SELECT",
        parsed_expression=exp.select("*").from_("users"),
        parameter_profile=ParameterProfile.empty(),
        parameter_fingerprint=structural_fingerprint([1], is_many=False),
        filter_hash=hash_filters(original._filters),
    )
    original._processed_state = state
    copy_stmt = original.copy(parameters=[2])
    copy_stmt._filters = []
    with patch("sqlspec.core._pipeline.compile_with_pipeline") as mock_compile:
        mock_compile.return_value = CompiledSQL(
            compiled_sql="SELECT * FROM users WHERE id = ?",
            execution_parameters=[2],
            operation_type="SELECT",
            expression=exp.select("*").from_("users"),
        )
        (sql, params) = copy_stmt.compile()
    assert sql == "SELECT * FROM users WHERE id = ?"
    assert params == [2]
    mock_compile.assert_called_once()


@requires_interpreted
def test_sql_copy_recompiles_on_is_many_change() -> None:
    """Cached state should be discarded when is_many changes."""
    original = SQL("SELECT * FROM users WHERE id = ?", 1)
    state = ProcessedState(
        compiled_sql="SELECT * FROM users WHERE id = ?",
        execution_parameters=[1],
        operation_type="SELECT",
        parsed_expression=exp.select("*").from_("users"),
        parameter_profile=ParameterProfile.empty(),
        parameter_fingerprint=structural_fingerprint([1], is_many=False),
        is_many=False,
    )
    original._processed_state = state
    copy_stmt = original.copy(parameters=[2])
    copy_stmt._is_many = True
    with patch("sqlspec.core._pipeline.compile_with_pipeline") as mock_compile:
        mock_compile.return_value = CompiledSQL(
            compiled_sql="SELECT * FROM users WHERE id = ?",
            execution_parameters=[2],
            operation_type="SELECT",
            expression=exp.select("*").from_("users"),
        )
        (sql, params) = copy_stmt.compile()
    assert sql == "SELECT * FROM users WHERE id = ?"
    assert params == [2]
    mock_compile.assert_called_once()


def test_sql_compiled_from_cache_flag_default_false() -> None:
    """New SQL instances should not be marked as compiled from cache."""
    stmt = SQL("SELECT * FROM users WHERE id = ?", 1)
    assert stmt._compiled_from_cache is False


def test_sql_copy_sets_compiled_from_cache_flag_on_processed_state() -> None:
    """Parameter-only copies should mark cache flag when state is present."""
    original = SQL("SELECT * FROM users WHERE id = ?", 1)
    original._processed_state = ProcessedState(
        compiled_sql="SELECT * FROM users WHERE id = ?",
        execution_parameters=[1],
        operation_type="SELECT",
        parsed_expression=exp.select("*").from_("users"),
    )
    copy_stmt = original.copy(parameters=[2])
    assert copy_stmt._compiled_from_cache is True


def test_sql_copy_does_not_set_compiled_from_cache_without_state() -> None:
    """Parameter-only copies should not set cache flag without state."""
    original = SQL("SELECT * FROM users WHERE id = ?", 1)
    copy_stmt = original.copy(parameters=[2])
    assert copy_stmt._compiled_from_cache is False


def test_sql_as_script_creates_new_instance() -> None:
    """Test SQL.as_script() creates new immutable instance."""
    original = SQL("SELECT * FROM users")
    script_stmt = original.as_script()
    assert script_stmt is not original
    assert script_stmt._is_script is True
    assert original._is_script is False


def test_sql_add_named_parameter_creates_new_instance() -> None:
    """Test SQL.add_named_parameter() creates new immutable instance."""
    original = SQL("SELECT * FROM users WHERE id = :id", id=1)
    updated_stmt = original.add_named_parameter("name", "john")
    assert updated_stmt is not original
    assert "name" not in original._named_parameters
    assert updated_stmt._named_parameters["name"] == "john"
    assert updated_stmt._named_parameters["id"] == 1


@requires_interpreted
def test_sql_compile_method_compatibility() -> None:
    """Test SQL.compile() method returns same format as old API."""
    stmt = SQL("SELECT * FROM users WHERE id = ?", 1)
    with patch("sqlspec.core._pipeline.compile_with_pipeline") as mock_compile:
        mock_compiled = CompiledSQL(
            compiled_sql="SELECT * FROM users WHERE id = ?",
            execution_parameters=[1],
            operation_type="SELECT",
            expression=exp.select("*").from_("users"),
        )
        mock_compile.return_value = mock_compiled
        (sql, params) = stmt.compile()
        assert isinstance(sql, str)
        assert sql == "SELECT * FROM users WHERE id = ?"
        assert params == [1]


def test_sql_where_method_compatibility() -> None:
    """Test SQL.where() method creates new SQL with WHERE condition."""
    stmt = SQL("SELECT * FROM users")
    where_stmt = stmt.where("id > 10")
    assert where_stmt is not stmt
    assert "WHERE" not in stmt._raw_sql
    assert "WHERE" in where_stmt.raw_sql or "id > 10" in where_stmt.raw_sql


def test_sql_where_method_with_expression() -> None:
    """Test SQL.where() method works with SQLGlot expressions."""
    stmt = SQL("SELECT * FROM users")
    condition = exp.GT(this=exp.column("id"), expression=exp.Literal.number(10))
    where_stmt = stmt.where(condition)
    assert where_stmt is not stmt
    assert where_stmt.raw_sql != stmt.raw_sql


def test_sql_order_by_method_compatibility() -> None:
    """Test SQL.order_by() method creates new SQL with ORDER BY clause."""
    stmt = SQL("SELECT * FROM users")
    order_stmt = stmt.order_by("id")
    assert order_stmt is not stmt
    assert "ORDER BY" not in stmt._raw_sql
    assert "ORDER BY" in order_stmt.raw_sql or "id" in order_stmt.raw_sql


def test_sql_order_by_method_with_expression() -> None:
    """Test SQL.order_by() method works with SQLGlot expressions."""
    stmt = SQL("SELECT * FROM users")
    order_stmt = stmt.order_by(exp.column("name").desc())
    assert order_stmt is not stmt
    assert order_stmt.raw_sql != stmt.raw_sql


def test_sql_order_by_method_without_parsing() -> None:
    """Test SQL.order_by() when parsing is disabled."""
    config = StatementConfig(parameter_config=DEFAULT_PARAMETER_CONFIG, enable_parsing=False)
    stmt = SQL("SELECT * FROM users", statement_config=config)
    order_stmt = stmt.order_by("id DESC")
    assert "ORDER BY" in order_stmt.raw_sql or "DESC" in order_stmt.raw_sql


def test_sql_where_method_without_parsing() -> None:
    """Test SQL.where() with a string condition when parsing is disabled."""
    config = StatementConfig(parameter_config=DEFAULT_PARAMETER_CONFIG, enable_parsing=False)
    stmt = SQL("SELECT * FROM users", statement_config=config)
    where_stmt = stmt.where("id > 1")
    assert "id > 1" in where_stmt.sql


def test_sql_where_method_with_unparseable_condition() -> None:
    """Test SQL.where() falls back to the raw string when the condition cannot be parsed."""
    stmt = SQL("SELECT * FROM users")
    where_stmt = stmt.where("id !!~ 1 ~!!")
    assert "id !!~ 1 ~!!" in where_stmt.sql


def test_sql_filters_property_compatibility() -> None:
    """Test SQL.filters property returns copy of filters list."""
    stmt = SQL("SELECT * FROM users")
    filters = stmt.filters
    assert filters == []
    assert filters is not stmt._filters


@requires_interpreted
def test_sql_validation_errors_property_compatibility() -> None:
    """Test SQL.validation_errors property compatibility."""
    stmt = SQL("SELECT * FROM users")
    with patch("sqlspec.core._pipeline.compile_with_pipeline") as mock_compile:
        mock_compiled = CompiledSQL(
            compiled_sql="SELECT * FROM users",
            execution_parameters={},
            operation_type="SELECT",
            expression=exp.select("*").from_("users"),
        )
        state = ProcessedState(
            compiled_sql="SELECT * FROM users",
            execution_parameters={},
            operation_type="SELECT",
            validation_errors=["Warning: Missing index"],
        )
        mock_compile.return_value = mock_compiled
        stmt._processed_state = state
        errors = stmt.validation_errors
        assert errors == ["Warning: Missing index"]
        assert errors is not state.validation_errors


def test_sql_has_errors_property_compatibility() -> None:
    """Test SQL.has_errors property compatibility."""
    stmt = SQL("SELECT * FROM users")
    stmt._processed_state = ProcessedState(
        compiled_sql="SELECT * FROM users", execution_parameters={}, operation_type="SELECT", validation_errors=[]
    )
    assert stmt.has_errors is False
    stmt._processed_state = ProcessedState(
        compiled_sql="SELECT * FROM users",
        execution_parameters={},
        operation_type="SELECT",
        validation_errors=["Error: Invalid syntax"],
    )
    assert stmt.has_errors is True


def test_sql_has_errors_does_not_copy_validation_errors() -> None:
    """Test SQL.has_errors reads validation state without copying."""

    class CopyTrackingList(list[str]):
        def __init__(self, values: list[str]) -> None:
            super().__init__(values)
            self.copy_calls = 0

        def copy(self) -> list[str]:
            self.copy_calls += 1
            return super().copy()

    errors = CopyTrackingList(["boom"])
    stmt = SQL("SELECT * FROM invalid")
    stmt._processed_state = ProcessedState(compiled_sql="", execution_parameters=None, validation_errors=errors)
    assert stmt.has_errors is True
    assert errors.copy_calls == 0


def test_handle_compile_failure_no_stderr(capfd: pytest.CaptureFixture[str]) -> None:
    """Test compile failure fallback does not write directly to stderr."""
    stmt = SQL("SELECT 1")
    state = stmt._handle_compile_failure(RuntimeError("simulated pipeline failure"))
    captured = capfd.readouterr()
    assert captured.err == ""
    assert "simulated pipeline failure" in state.validation_errors


def test_handle_compile_failure_logs_at_debug(caplog: pytest.LogCaptureFixture) -> None:
    """Test compile failure fallback logs through the statement logger."""
    stmt = SQL("SELECT 1")
    with caplog.at_level(logging.DEBUG, logger="sqlspec.core.statement"):
        stmt._handle_compile_failure(RuntimeError("check debug log"))
    assert any("check debug log" in record.message for record in caplog.records)


@requires_interpreted
def test_sql_single_parse_guarantee() -> None:
    """Test SQL guarantees single parse operation."""
    stmt = SQL("SELECT * FROM users WHERE id = ?", 1)
    with patch("sqlspec.core._pipeline.compile_with_pipeline") as mock_compile:
        mock_compiled = CompiledSQL(
            compiled_sql="SELECT * FROM users WHERE id = ?",
            execution_parameters=[1],
            operation_type="SELECT",
            expression=exp.select("*").from_("users"),
        )
        mock_compile.return_value = mock_compiled
        _ = stmt.raw_sql
        _ = stmt.operation_type
        _ = stmt.expression
        _ = stmt.parameters
        _ = stmt.compile()
        assert mock_compile.call_count == 1


def test_sql_lazy_evaluation_performance() -> None:
    """Test SQL lazy evaluation avoids unnecessary work."""
    stmt = SQL("SELECT * FROM users")
    assert stmt._processed_state is Empty
    _ = stmt._raw_sql
    _ = stmt.statement_config
    _ = stmt._is_many
    _ = stmt._is_script
    assert stmt._processed_state is Empty


@requires_interpreted
def test_sql_processing_caching_performance() -> None:
    """Test SQL processing result caching for performance."""
    stmt = SQL("SELECT * FROM users")
    with patch("sqlspec.core._pipeline.compile_with_pipeline") as mock_compile:
        mock_compiled = CompiledSQL(
            compiled_sql="SELECT * FROM users",
            execution_parameters={},
            operation_type="SELECT",
            expression=exp.select("*").from_("users"),
        )
        mock_compile.return_value = mock_compiled
        stmt.compile()
        assert stmt._processed_state is not Empty
        result1 = stmt.raw_sql
        result2 = stmt.raw_sql
        assert result1 == result2
        assert mock_compile.call_count == 1


@pytest.mark.parametrize(
    "complex_sql",
    [
        "SELECT * FROM users u JOIN orders o ON u.id = o.user_id WHERE u.active = 1",
        "WITH cte AS (SELECT * FROM users) SELECT * FROM cte",
        "SELECT COUNT(*), MAX(price) FROM orders GROUP BY user_id HAVING COUNT(*) > 5",
        "INSERT INTO users (name, email) VALUES ('test', 'test@example.com')",
        "UPDATE users SET active = 0 WHERE last_login < '2023-01-01'",
        "DELETE FROM orders WHERE status = 'cancelled' AND created_at < '2023-01-01'",
        "\n        SELECT\n            u.name,\n            o.total\n        FROM users u\n        LEFT JOIN orders o ON u.id = o.user_id\n        WHERE u.created_at > '2023-01-01'\n        ORDER BY u.name\n        ",
    ],
    ids=["join", "cte", "group_by", "insert", "update", "delete", "multiline"],
)
def test_sql_complex_queries(complex_sql: str) -> None:
    """Test SQL handles complex queries correctly."""
    stmt = SQL(complex_sql)
    assert stmt._raw_sql == complex_sql
    assert stmt._processed_state is Empty


def test_sql_with_comments_and_literals() -> None:
    """Test SQL handles comments and string literals."""
    sql_with_comments = "\n    -- This is a line comment\n    SELECT\n        name, /* inline comment */\n        'string literal with -- comment inside',\n        \"double quoted string\"\n    FROM users\n    /*\n       Multi-line comment\n    */\n    WHERE name = 'O''Brien' -- escaped quote\n    "
    stmt = SQL(sql_with_comments)
    assert stmt._raw_sql == sql_with_comments


def test_sql_with_complex_parameters() -> None:
    """Test SQL with complex parameter scenarios."""
    sql = "SELECT * FROM users WHERE id = ? AND name = :name AND email = $1"
    stmt = SQL(sql, 1, name="john", email="john@example.com")
    assert stmt._positional_parameters == [1]
    assert stmt._named_parameters == {"name": "john", "email": "john@example.com"}


def test_sql_empty_and_whitespace() -> None:
    """Test SQL handles empty and whitespace-only input."""
    empty_stmt = SQL("")
    assert empty_stmt._raw_sql == ""
    whitespace_stmt = SQL("   \n\t   ")
    assert whitespace_stmt._raw_sql == "   \n\t   "


@requires_interpreted
def test_sql_invalid_syntax_handling() -> None:
    """Test SQL handles invalid syntax gracefully."""
    invalid_stmt = SQL("INVALID SQL SYNTAX !@#$%")
    assert "INVALID" in invalid_stmt._raw_sql
    with patch("sqlspec.core._pipeline.compile_with_pipeline") as mock_compile:
        mock_compile.side_effect = Exception("Parse error")
        sql_result = invalid_stmt.raw_sql
        op_type = invalid_stmt.operation_type
        assert sql_result == "INVALID SQL SYNTAX !@#$%"
        assert op_type == "COMMAND"


def test_sql_special_characters_and_unicode() -> None:
    """Test SQL handles special characters and Unicode."""
    unicode_sql = "SELECT * FROM users WHERE name = 'José' AND city = '北京'"
    stmt = SQL(unicode_sql)
    assert stmt._raw_sql == unicode_sql


def test_sql_very_long_query() -> None:
    """Test SQL handles very long queries."""
    columns = [f"column_{i}" for i in range(100)]
    long_sql = f"SELECT {', '.join(columns)} FROM users"
    stmt = SQL(long_sql)
    assert stmt._raw_sql == long_sql
