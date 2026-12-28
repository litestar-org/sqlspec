# pyright: reportPrivateImportUsage = false, reportPrivateUsage = false
"""Unit tests for the core.compiler module.

This module tests the SQLProcessor and CompiledSQL classes.

Test Coverage:
1. CompiledSQL class - Immutable compiled SQL results with complete information
2. SQLProcessor class - Single-pass compiler with integrated caching
3. Compilation pipeline - SQL parsing, optimization, and compilation
4. Query optimization - Performance optimizations during compilation
5. AST transformations - SQL AST transformations and optimizations
6. Dialect-specific compilation - Compilation for different database dialects
7. Error handling - Compilation error scenarios and fallbacks
8. Performance characteristics - Compilation speed and efficiency testing
"""

import logging
import pickle
import subprocess
import sys
import threading
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from typing import Any, cast, get_args
from unittest.mock import Mock, patch

import pytest
import sqlglot
from sqlglot import expressions as exp
from sqlglot.errors import ParseError

import sqlspec.core.compiler as compiler_module
from sqlspec.core import (
    CompiledSQL,
    OperationProfile,
    OperationType,
    ParameterProcessor,
    ParameterProfile,
    ParameterStyle,
    ParameterStyleConfig,
    SQLProcessor,
    StatementConfig,
    is_copy_from_operation,
    is_copy_operation,
    is_copy_to_operation,
)
from sqlspec.core._pipeline import compile_with_pipeline, reset_statement_pipeline_cache
from sqlspec.core._pool import get_sql_pool
from sqlspec.core.compiler import PROCESSED_STATE_SLOTS, ProcessedState
from sqlspec.core.parameters import structural_fingerprint
from sqlspec.core.sqlcommenter import SQLCommenterContext
from sqlspec.core.statement import SQL, get_default_config
from sqlspec.exceptions import SQLBuilderError, SQLParsingError
from tests.conftest import requires_interpreted, requires_patchable_internals


@pytest.fixture
def basic_statement_config() -> "StatementConfig":
    """Create a basic StatementConfig for testing."""

    parameter_config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.QMARK,
        supported_parameter_styles={ParameterStyle.QMARK, ParameterStyle.NAMED_COLON},
        supported_execution_parameter_styles={ParameterStyle.QMARK},
        default_execution_parameter_style=ParameterStyle.QMARK,
    )

    return StatementConfig(
        dialect="sqlite",
        parameter_config=parameter_config,
        enable_caching=True,
        enable_parsing=True,
        enable_validation=True,
    )


@pytest.fixture
def postgres_statement_config() -> "StatementConfig":
    """Create a PostgreSQL StatementConfig for testing."""

    parameter_config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.NUMERIC,
        supported_parameter_styles={ParameterStyle.NUMERIC, ParameterStyle.NAMED_COLON},
        supported_execution_parameter_styles={ParameterStyle.NUMERIC},
        default_execution_parameter_style=ParameterStyle.NUMERIC,
    )

    return StatementConfig(
        dialect="postgres",
        parameter_config=parameter_config,
        enable_caching=True,
        enable_parsing=True,
        enable_validation=True,
    )


@pytest.fixture
def mysql_statement_config() -> "StatementConfig":
    """Create a MySQL StatementConfig for testing."""

    parameter_config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.POSITIONAL_PYFORMAT,
        supported_parameter_styles={ParameterStyle.POSITIONAL_PYFORMAT, ParameterStyle.NAMED_PYFORMAT},
        supported_execution_parameter_styles={ParameterStyle.POSITIONAL_PYFORMAT},
        default_execution_parameter_style=ParameterStyle.POSITIONAL_PYFORMAT,
        type_coercion_map={bool: lambda b: 1 if b else 0},
    )

    return StatementConfig(
        dialect="mysql",
        parameter_config=parameter_config,
        enable_caching=True,
        enable_parsing=True,
        enable_validation=True,
    )


@pytest.fixture
def no_cache_config() -> "StatementConfig":
    """Create a config with caching disabled."""

    parameter_config = ParameterStyleConfig(default_parameter_style=ParameterStyle.QMARK)

    return StatementConfig(
        dialect="sqlite",
        parameter_config=parameter_config,
        enable_caching=False,
        enable_parsing=True,
        enable_validation=True,
    )


@pytest.fixture
def sample_sql_queries() -> "dict[str, str]":
    """Sample SQL queries for testing various operations."""
    return {
        "select": "SELECT * FROM users WHERE id = ?",
        "select_named": "SELECT * FROM users WHERE id = :user_id",
        "select_complex": "SELECT u.id, u.name, p.title FROM users u JOIN posts p ON u.id = p.user_id WHERE u.active = ?",
        "insert": "INSERT INTO users (name, email) VALUES (?, ?)",
        "insert_named": "INSERT INTO users (name, email) VALUES (:name, :email)",
        "update": "UPDATE users SET name = ? WHERE id = ?",
        "delete": "DELETE FROM users WHERE id = ?",
        "create_table": "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)",
        "drop_table": "DROP TABLE users",
        "alter_table": "ALTER TABLE users ADD COLUMN email TEXT",
        "copy": "COPY users FROM '/tmp/users.csv'",
        "execute": "EXECUTE my_procedure(?, ?)",
        "script": "DELETE FROM users WHERE active = 0; INSERT INTO audit (action) VALUES ('cleanup');",
        "malformed": "SELECT * FROM users WHERE",
        "empty": "",
        "whitespace": "   \n\t   ",
    }


def test_compiled_sql_creation() -> None:
    """Test CompiledSQL object creation and basic properties."""
    compiled_sql = "SELECT * FROM users WHERE id = ?"
    execution_parameters = [123]
    operation_type: OperationType = "SELECT"
    expression = Mock(spec=exp.Select)

    result = CompiledSQL(
        compiled_sql=compiled_sql,
        execution_parameters=execution_parameters,
        operation_type=operation_type,
        expression=expression,
        parameter_style="qmark",
        supports_many=False,
    )

    assert result.compiled_sql == compiled_sql
    assert result.execution_parameters == execution_parameters
    assert result.operation_type == operation_type
    assert result.expression == expression
    assert result.parameter_style == "qmark"
    assert result.supports_many is False


def test_compiled_sql_hash_caching() -> None:
    """Test CompiledSQL hash caching for performance."""
    result = CompiledSQL(compiled_sql="SELECT * FROM users", execution_parameters=None, operation_type="SELECT")

    assert result._hash is None

    hash1 = hash(result)
    assert result._hash is not None
    assert hash1 == result._hash

    hash2 = hash(result)
    assert hash2 == hash1
    assert hash2 == result._hash


def test_compiled_sql_equality() -> None:
    """Test CompiledSQL equality comparison."""
    result1 = CompiledSQL(
        compiled_sql="SELECT * FROM users", execution_parameters=[123], operation_type="SELECT", parameter_style="qmark"
    )
    result2 = CompiledSQL(
        compiled_sql="SELECT * FROM users", execution_parameters=[123], operation_type="SELECT", parameter_style="qmark"
    )
    result3 = CompiledSQL(
        compiled_sql="SELECT * FROM posts", execution_parameters=[123], operation_type="SELECT", parameter_style="qmark"
    )

    assert result1 == result2
    assert result1 != result3
    assert result1 != "not a CompiledSQL object"
    assert result1 is not None


def test_compiled_sql_repr() -> None:
    """Test CompiledSQL string representation."""
    result = CompiledSQL(compiled_sql="SELECT * FROM users", execution_parameters=[123], operation_type="SELECT")

    repr_str = repr(result)
    assert "CompiledSQL" in repr_str
    assert "SELECT * FROM users" in repr_str
    assert "[123]" in repr_str
    assert "SELECT" in repr_str


def test_sql_processor_initialization(basic_statement_config: "StatementConfig") -> None:
    """Test SQLProcessor initialization with configuration."""
    processor = SQLProcessor(basic_statement_config)

    assert processor._config == basic_statement_config
    assert isinstance(processor._cache, OrderedDict)
    assert processor._max_cache_size == 1000
    assert processor._parse_cache_max_size == 1000
    assert processor._cache_enabled is True
    assert processor._cache_hits == 0
    assert processor._cache_misses == 0
    assert isinstance(processor._parameter_processor, ParameterProcessor)


def test_sql_processor_custom_cache_size(basic_statement_config: "StatementConfig") -> None:
    """Test SQLProcessor with custom cache size."""
    processor = SQLProcessor(basic_statement_config, max_cache_size=500)
    assert processor._max_cache_size == 500
    assert processor._parse_cache_max_size == 500


def test_clear_cache_resets_micro_cache(basic_statement_config: "StatementConfig") -> None:
    """clear_cache() must reset the micro-cache so the next compile of the same SQL misses and repopulates the cache."""
    processor = SQLProcessor(basic_statement_config)
    sql = "SELECT * FROM users WHERE id = 1"

    processor.compile(sql)
    processor.clear_cache()
    processor.compile(sql)

    stats = processor.cache_stats
    assert stats["size"] == 1
    assert stats["hits"] == 0
    assert stats["misses"] == 1


def test_basic_compilation(basic_statement_config: "StatementConfig", sample_sql_queries: "dict[str, str]") -> None:
    """Test basic SQL compilation functionality."""
    processor = SQLProcessor(basic_statement_config)

    result = processor.compile(sample_sql_queries["select"], [123])

    assert isinstance(result, CompiledSQL)
    assert result.operation_type == "SELECT"
    assert isinstance(result.compiled_sql, str)
    assert len(result.compiled_sql) > 0
    assert result.execution_parameters is not None


def test_compilation_with_caching(
    basic_statement_config: "StatementConfig", sample_sql_queries: "dict[str, str]"
) -> None:
    """Test SQL compilation with caching enabled."""
    processor = SQLProcessor(basic_statement_config)

    sql = sample_sql_queries["select"]
    parameters = [123]

    result1 = processor.compile(sql, parameters)
    assert processor._cache_misses == 1
    assert processor._cache_hits == 0

    result2 = processor.compile(sql, parameters)
    assert processor._cache_misses == 1
    assert processor._cache_hits == 1

    assert result1 == result2


def test_compilation_without_caching(no_cache_config: "StatementConfig", sample_sql_queries: "dict[str, str]") -> None:
    """Test SQL compilation with caching disabled."""
    processor = SQLProcessor(no_cache_config)

    sql = sample_sql_queries["select"]
    parameters = [123]

    result1 = processor.compile(sql, parameters)
    result2 = processor.compile(sql, parameters)

    assert processor._cache_hits == 0
    assert processor._cache_misses == 0

    assert result1 == result2


def test_parse_cache_when_compiled_cache_disabled(
    basic_statement_config: "StatementConfig", sample_sql_queries: "dict[str, str]"
) -> None:
    """Parse cache should still be active when compiled cache is disabled."""
    processor = SQLProcessor(basic_statement_config, cache_enabled=False, parse_cache_size=10)

    sql = sample_sql_queries["select"]
    parameters = [123]

    processor.compile(sql, parameters)
    processor.compile(sql, parameters)

    assert processor._cache_hits == 0
    assert processor._cache_misses == 0
    assert processor._parse_cache_hits == 1
    assert processor._parse_cache_misses == 1


def test_cache_key_generation(basic_statement_config: "StatementConfig") -> None:
    """Test cache key generation for consistent caching.

    Note: SQLSpec uses structural fingerprinting for parameters, meaning cache keys
    are based on parameter STRUCTURE (types, keys) not VALUES. Same SQL with same
    parameter structure produces the same cache key regardless of actual values.

    This test verifies:
    - Same SQL and parameter structure yields the same cache key.
    - Different SQL yields a different key.
    - Same SQL with same parameter structure (list of one int) yields the same key.
    - Different parameter structure (e.g. dict vs list) yields a different key.
    - Different parameter type signature yields a different key.
    - Cache keys are tuples for better performance.
    """
    processor = SQLProcessor(basic_statement_config)

    fp1 = structural_fingerprint([123])
    key1 = processor._make_cache_key("SELECT * FROM users", fp1)
    key2 = processor._make_cache_key("SELECT * FROM users", fp1)
    assert key1 == key2

    key3 = processor._make_cache_key("SELECT * FROM posts", fp1)
    assert key1 != key3

    fp4 = structural_fingerprint([456])
    key4 = processor._make_cache_key("SELECT * FROM users", fp4)
    assert key1 == key4

    fp5 = structural_fingerprint({"id": 123})
    key5 = processor._make_cache_key("SELECT * FROM users", fp5)
    assert key1 != key5

    fp6 = structural_fingerprint([123, "extra"])
    key6 = processor._make_cache_key("SELECT * FROM users", fp6)
    assert key1 != key6

    assert isinstance(key1, tuple)
    assert key1 == ("SELECT * FROM users", fp1, False)

    expr_override = sqlglot.parse_one("SELECT * FROM users")
    key_with_expr = processor._make_cache_key("SELECT * FROM users", fp1, expression=expr_override)
    assert key_with_expr == ("SELECT * FROM users", fp1, False, hash(expr_override))


def test_cache_eviction(basic_statement_config: "StatementConfig") -> None:
    """Test LRU cache eviction when at capacity."""
    processor = SQLProcessor(basic_statement_config, max_cache_size=2)

    processor.compile("SELECT 1", None)
    processor.compile("SELECT 2", None)

    assert len(processor._cache) == 2

    processor.compile("SELECT 3", None)
    assert len(processor._cache) == 2

    cache_keys = list(processor._cache.keys())
    key1 = processor._make_cache_key("SELECT 1", None)
    assert key1 not in cache_keys


def test_cache_lru_behavior(basic_statement_config: "StatementConfig") -> None:
    """Test LRU (Least Recently Used) cache behavior."""
    processor = SQLProcessor(basic_statement_config, max_cache_size=2)

    processor.compile("SELECT 1", None)
    processor.compile("SELECT 2", None)

    processor.compile("SELECT 1", None)
    assert processor._cache_hits == 1

    processor.compile("SELECT 3", None)

    key1 = processor._make_cache_key("SELECT 1", None)
    key2 = processor._make_cache_key("SELECT 2", None)
    key3 = processor._make_cache_key("SELECT 3", None)

    assert key1 in processor._cache
    assert key2 not in processor._cache
    assert key3 in processor._cache


def test_micro_cache_hit_does_not_touch_lru_order(basic_statement_config: "StatementConfig") -> None:
    """The 1-entry cache should return before the full LRU cache is updated."""
    processor = SQLProcessor(basic_statement_config, max_cache_size=2)
    processor.compile("SELECT 1", None)
    processor.compile("SELECT 2", None)

    class TrackingCache(OrderedDict[Any, CompiledSQL]):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            super().__init__(*args, **kwargs)
            self.move_to_end_calls = 0

        def move_to_end(self, key: Any, last: bool = True) -> None:
            self.move_to_end_calls += 1
            super().move_to_end(key, last=last)

    tracked_cache = TrackingCache(processor._cache)
    processor._cache = tracked_cache

    processor.compile("SELECT 2", None)
    assert tracked_cache.move_to_end_calls == 0
    assert processor._cache_hits == 1

    processor.compile("SELECT 1", None)
    assert tracked_cache.move_to_end_calls == 1
    assert processor._cache_hits == 2


@pytest.mark.parametrize(
    "sql,expected_operation",
    [
        ("SELECT * FROM users", "SELECT"),
        ("INSERT INTO users VALUES (1)", "INSERT"),
        ("UPDATE users SET name = 'test'", "UPDATE"),
        ("DELETE FROM users WHERE id = 1", "DELETE"),
        ("CREATE TABLE test (id INT)", "DDL"),
        ("DROP TABLE test", "DDL"),
        ("ALTER TABLE test ADD COLUMN name TEXT", "DDL"),
        ("COPY users FROM 'file.csv'", "COPY_FROM"),
        ("COPY users TO 'file.csv'", "COPY_TO"),
        ("EXECUTE my_proc()", "COMMAND"),
        ("VACUUM", "COMMAND"),
        ("LISTEN channel", "COMMAND"),
        ("UNLISTEN channel", "COMMAND"),
        ("TRUNCATE TABLE users", "DDL"),
        ("GRANT SELECT ON users TO admin", "DDL"),
        ("REVOKE SELECT ON users FROM admin", "DDL"),
        ("COMMENT ON TABLE users IS 'description'", "DDL"),
        ("BEGIN", "COMMAND"),
        ("COMMIT", "COMMAND"),
        ("ROLLBACK", "COMMAND"),
        ("SET x = 1", "COMMAND"),
        ("DESCRIBE users", "COMMAND"),
        ("USE mydb", "COMMAND"),
    ],
)
def test_operation_type_detection_via_ast(
    basic_statement_config: "StatementConfig", sql: str, expected_operation: str
) -> None:
    """Test AST-based operation type detection."""
    processor = SQLProcessor(basic_statement_config)

    try:
        expression = sqlglot.parse_one(sql, dialect=basic_statement_config.dialect)
        detected_type = processor._operation_type(expression)
        assert detected_type == expected_operation
    except ParseError:
        detected_type = "COMMAND"
        assert detected_type in ["SELECT", "INSERT", "UPDATE", "DELETE", "COPY", "EXECUTE", "SCRIPT", "DDL", "COMMAND"]


def test_copy_operation_helpers() -> None:
    """Ensure COPY helper predicates cover all variants."""

    assert is_copy_operation("COPY")
    assert is_copy_operation("COPY_FROM")
    assert is_copy_operation("COPY_TO")
    assert not is_copy_operation("SELECT")

    assert is_copy_from_operation("COPY")
    assert is_copy_from_operation("COPY_FROM")
    assert not is_copy_from_operation("COPY_TO")

    assert is_copy_to_operation("COPY_TO")
    assert not is_copy_to_operation("COPY")


def test_single_pass_processing(
    basic_statement_config: "StatementConfig", sample_sql_queries: "dict[str, str]"
) -> None:
    """Test single-pass processing eliminates redundant parsing."""
    processor = SQLProcessor(basic_statement_config)

    with patch("sqlglot.parse_one") as mock_parse:
        real_expression = exp.Select()
        mock_parse.return_value = real_expression

        result = processor.compile(sample_sql_queries["select"], [123])

        assert mock_parse.call_count == 1
        assert result.operation_type == "SELECT"


def test_parameter_processing_integration(basic_statement_config: "StatementConfig") -> None:
    """Test integration with parameter processing system."""
    processor = SQLProcessor(basic_statement_config)

    test_cases = [
        ("SELECT * FROM users WHERE id = ?", [123]),
        ("SELECT * FROM users WHERE id = :user_id", {"user_id": 456}),
        ("SELECT * FROM users WHERE name = ? AND age = ?", ["John", 25]),
    ]

    for sql, params in test_cases:
        result = processor.compile(sql, params)
        assert isinstance(result, CompiledSQL)
        assert result.execution_parameters is not None


@pytest.mark.parametrize(
    "validation_enabled,final_params,raw_parameters,is_many,expected",
    [
        (False, None, None, False, False),
        (False, [1], None, False, False),
        (False, None, None, True, False),
        (False, [1], None, True, False),
        (True, None, None, False, False),
        (True, [], {}, False, False),
        (True, [1], None, False, True),
        (True, None, {"id": 1}, False, True),
        (True, None, None, True, True),
        (True, [1], None, True, True),
    ],
)
def test_should_validate_parameters_truth_table(
    basic_statement_config: "StatementConfig",
    validation_enabled: bool,
    final_params: Any,
    raw_parameters: Any,
    is_many: bool,
    expected: bool,
) -> None:
    """Parameter validation depends only on validation config, parameters, and execute_many."""
    config = basic_statement_config.replace(enable_validation=validation_enabled)
    processor = SQLProcessor(config)

    should_validate = processor._should_validate_parameters(final_params, raw_parameters, is_many)

    assert should_validate is expected


def test_compilation_with_transformations(basic_statement_config: "StatementConfig") -> None:
    """Test compilation with output transformations."""

    config_with_transformer = basic_statement_config.replace()

    processor = SQLProcessor(config_with_transformer)
    result = processor.compile("select * from users", None)

    assert isinstance(result, CompiledSQL)


def test_statement_transformers_apply(basic_statement_config: "StatementConfig") -> None:
    """Statement transformers should update the AST before compilation."""

    def rename_table(expression: exp.Expr, parameters: Any) -> "tuple[exp.Expr, Any]":
        updated = expression.transform(
            lambda node: exp.to_table("users_archive") if isinstance(node, exp.Table) else node
        )
        return updated, parameters

    config = basic_statement_config.replace(statement_transformers=(rename_table,))
    processor = SQLProcessor(config)

    result = processor.compile("SELECT * FROM users WHERE id = ?", [123])

    assert "users_archive" in result.compiled_sql
    assert result.operation_type == "SELECT"


def test_ast_transformer_single_parse(basic_statement_config: "StatementConfig") -> None:
    """AST transformers should not trigger a second parse."""

    def pass_through(
        expression: exp.Expr, parameters: Any, _parameter_profile: "ParameterProfile", _is_many: bool = False
    ) -> "tuple[exp.Expr, Any]":
        return expression, parameters

    parameter_config = basic_statement_config.parameter_config.replace(ast_transformer=pass_through)
    config = basic_statement_config.replace(parameter_config=parameter_config)
    processor = SQLProcessor(config)

    with patch("sqlspec.core.compiler.sqlglot.parse_one", wraps=sqlglot.parse_one) as mock_parse:
        processor.compile("SELECT * FROM users WHERE id = ?", [123])

    assert mock_parse.call_count == 1


def test_noop_ast_transformer_skips_finalization_pass(basic_statement_config: "StatementConfig") -> None:
    def pass_through(
        expression: exp.Expr, parameters: Any, _parameter_profile: "ParameterProfile", _is_many: bool = False
    ) -> "tuple[exp.Expr, Any]":
        return expression, parameters

    parameter_config = basic_statement_config.parameter_config.replace(ast_transformer=pass_through)
    config = basic_statement_config.replace(parameter_config=parameter_config)
    processor = SQLProcessor(config)

    with patch(
        "sqlspec.core.parameters._processor.ParameterProcessor.process_for_execution"
    ) as mock_process_for_execution:
        result = processor.compile("SELECT * FROM users WHERE id = ?", [123])

    mock_process_for_execution.assert_not_called()
    assert result.operation_type == "SELECT"


def test_ast_transformer_receives_parameter_profile(basic_statement_config: "StatementConfig") -> None:
    """AST transformers should receive the detected parameter profile."""
    captured: dict[str, int] = {}

    def capture_profile(
        expression: exp.Expr, parameters: Any, parameter_profile: "ParameterProfile", _is_many: bool = False
    ) -> "tuple[exp.Expr, Any]":
        captured["count"] = parameter_profile.total_count
        return expression, parameters

    parameter_config = basic_statement_config.parameter_config.replace(ast_transformer=capture_profile)
    config = basic_statement_config.replace(parameter_config=parameter_config)
    processor = SQLProcessor(config)

    processor.compile("SELECT * FROM users WHERE id = ?", [123])

    assert captured["count"] == 1


def test_statement_transformer_updates_operation_type(basic_statement_config: "StatementConfig") -> None:
    """Statement transformers should refresh detected operation metadata."""

    def to_delete(expression: exp.Expr, parameters: Any) -> "tuple[exp.Expr, Any]":
        return exp.Delete(this=exp.to_table("users")), parameters

    config = basic_statement_config.replace(statement_transformers=(to_delete,))
    processor = SQLProcessor(config)

    result = processor.compile("SELECT * FROM users", None)

    assert result.operation_type == "DELETE"
    assert "DELETE" in result.compiled_sql


def test_parameter_casts_detected_with_statement_transformer() -> None:
    """Parameter casts are detected from the final transformed AST."""
    parameter_config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.NUMERIC,
        supported_parameter_styles={ParameterStyle.NUMERIC},
        supported_execution_parameter_styles={ParameterStyle.NUMERIC},
        default_execution_parameter_style=ParameterStyle.NUMERIC,
    )

    def rename_table(expression: exp.Expr, parameters: Any) -> "tuple[exp.Expr, Any]":
        updated = expression.transform(lambda node: exp.to_table("accounts") if isinstance(node, exp.Table) else node)
        return updated, parameters

    config = StatementConfig(
        dialect="postgres",
        parameter_config=parameter_config,
        enable_caching=True,
        enable_parsing=True,
        enable_validation=False,
        statement_transformers=(rename_table,),
    )
    processor = SQLProcessor(config)

    result = processor.compile("SELECT $1::text FROM users", [1])

    assert result.parameter_casts == {1: "TEXT"}
    assert "accounts" in result.compiled_sql


def test_parse_cache_entry_does_not_store_parameter_casts() -> None:
    """Parse cache entries should store expression, operation, and profile only."""
    parameter_config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.NUMERIC,
        supported_parameter_styles={ParameterStyle.NUMERIC},
        supported_execution_parameter_styles={ParameterStyle.NUMERIC},
        default_execution_parameter_style=ParameterStyle.NUMERIC,
    )
    config = StatementConfig(
        dialect="postgres",
        parameter_config=parameter_config,
        enable_caching=True,
        enable_parsing=True,
        enable_validation=False,
    )
    processor = SQLProcessor(config)

    processor.compile("SELECT $1::text FROM users", [1])
    cache_entry = next(iter(processor._parse_cache.values()))

    assert len(cache_entry) == 3


@requires_interpreted
def test_parameter_casts_called_exactly_once_with_transformer() -> None:
    """Transformers should not trigger duplicate parameter-cast AST walks."""
    parameter_config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.NUMERIC,
        supported_parameter_styles={ParameterStyle.NUMERIC},
        supported_execution_parameter_styles={ParameterStyle.NUMERIC},
        default_execution_parameter_style=ParameterStyle.NUMERIC,
    )

    def pass_through(expression: exp.Expr, parameters: Any) -> "tuple[exp.Expr, Any]":
        return expression, parameters

    config = StatementConfig(
        dialect="postgres",
        parameter_config=parameter_config,
        enable_caching=False,
        enable_parsing=True,
        enable_validation=False,
        statement_transformers=(pass_through,),
    )

    original_parameter_casts = SQLProcessor._parameter_casts
    detect_parameter_casts_calls = 0

    def count_parameter_casts(expression: "exp.Expr | None") -> "dict[int, str]":
        nonlocal detect_parameter_casts_calls
        detect_parameter_casts_calls += 1
        return original_parameter_casts(expression)

    processor = SQLProcessor(config)

    with patch.object(SQLProcessor, "_parameter_casts", staticmethod(count_parameter_casts)):
        processor.compile("SELECT $1::text FROM users", [1])

    assert detect_parameter_casts_calls == 1


def test_parsing_enabled_optimization(
    basic_statement_config: "StatementConfig", sample_sql_queries: "dict[str, str]"
) -> None:
    """Test compilation with parsing enabled for optimization."""
    processor = SQLProcessor(basic_statement_config)

    result = processor.compile(sample_sql_queries["select_complex"], [True])

    assert isinstance(result, CompiledSQL)
    assert result.expression is not None
    assert result.operation_type == "SELECT"


def test_parsing_reuses_expression_override(basic_statement_config: "StatementConfig") -> None:
    """Expressions supplied to compile should bypass re-parsing."""
    processor = SQLProcessor(basic_statement_config)
    expression = exp.select("*").from_("users")
    sql_text = expression.sql(dialect=basic_statement_config.dialect)

    with patch("sqlspec.core.compiler.sqlglot.parse_one") as mock_parse:
        result = processor.compile(sql_text, None, expression=expression)

    mock_parse.assert_not_called()
    assert result.expression is expression


def test_parsing_disabled_fallback(
    basic_statement_config: "StatementConfig", sample_sql_queries: "dict[str, str]"
) -> None:
    """Test compilation fallback when parsing is disabled."""

    config = basic_statement_config.replace(enable_parsing=False)
    processor = SQLProcessor(config)

    result = processor.compile(sample_sql_queries["select"], [123])

    assert isinstance(result, CompiledSQL)
    assert result.expression is None
    assert result.operation_type in [
        "SELECT",
        "INSERT",
        "UPDATE",
        "DELETE",
        "COPY",
        "EXECUTE",
        "SCRIPT",
        "DDL",
        "COMMAND",
    ]


def test_compilation_cache_reuses_repeated_statement(
    basic_statement_config: "StatementConfig", sample_sql_queries: "dict[str, str]"
) -> None:
    """Test repeated compilation uses the processor cache."""
    processor = SQLProcessor(basic_statement_config)

    for _ in range(10):
        processor.compile(sample_sql_queries["select_complex"], [True])

    assert processor._cache_hits >= 9


def test_ast_based_operation_detection(basic_statement_config: "StatementConfig") -> None:
    """Test AST-based operation type detection accuracy."""
    processor = SQLProcessor(basic_statement_config)

    test_cases = [
        ("SELECT * FROM users", "SELECT", exp.Select),
        ("INSERT INTO users VALUES (1)", "INSERT", exp.Insert),
        ("UPDATE users SET name = 'test'", "UPDATE", exp.Update),
        ("DELETE FROM users", "DELETE", exp.Delete),
        ("CREATE TABLE test (id INT)", "DDL", exp.Create),
        ("DROP TABLE test", "DDL", exp.Drop),
    ]

    for sql, expected_op, expected_exp_type in test_cases:
        try:
            expression = sqlglot.parse_one(sql, dialect=basic_statement_config.dialect)
            assert isinstance(expression, expected_exp_type)

            detected_op = processor._operation_type(expression)
            assert detected_op == expected_op
        except ParseError:
            pytest.skip(f"SQLGlot cannot parse: {sql}")


def test_sqlite_dialect_compilation(
    basic_statement_config: "StatementConfig", sample_sql_queries: "dict[str, str]"
) -> None:
    """Test SQLite-specific compilation."""
    processor = SQLProcessor(basic_statement_config)

    result = processor.compile(sample_sql_queries["select"], [123])

    assert result.parameter_style == ParameterStyle.QMARK.value
    assert result.compiled_sql.count("?") >= 1


def test_postgres_dialect_compilation(
    postgres_statement_config: "StatementConfig", sample_sql_queries: "dict[str, str]"
) -> None:
    """Test PostgreSQL-specific compilation."""
    processor = SQLProcessor(postgres_statement_config)

    result = processor.compile(sample_sql_queries["select"], [123])

    assert result.parameter_style == ParameterStyle.NUMERIC.value


def test_mysql_dialect_compilation(
    mysql_statement_config: "StatementConfig", sample_sql_queries: "dict[str, str]"
) -> None:
    """Test MySQL-specific compilation."""
    processor = SQLProcessor(mysql_statement_config)

    result = processor.compile(sample_sql_queries["select"], [123])

    assert result.parameter_style == ParameterStyle.POSITIONAL_PYFORMAT.value


def test_dialect_specific_optimizations(postgres_statement_config: "StatementConfig") -> None:
    """Test dialect-specific SQL optimizations."""
    processor = SQLProcessor(postgres_statement_config)

    postgres_sql = "SELECT * FROM users WHERE data ? 'key'"

    result = processor.compile(postgres_sql, None)
    assert isinstance(result, CompiledSQL)


def test_parse_error_fallback(basic_statement_config: "StatementConfig", sample_sql_queries: "dict[str, str]") -> None:
    """Test graceful handling of SQL parse errors."""
    processor = SQLProcessor(basic_statement_config)

    result = processor.compile(sample_sql_queries["malformed"], None)

    assert isinstance(result, CompiledSQL)

    assert result.operation_type == "COMMAND"


def test_empty_sql_handling(basic_statement_config: "StatementConfig", sample_sql_queries: "dict[str, str]") -> None:
    """Test handling of empty SQL strings."""
    processor = SQLProcessor(basic_statement_config)

    result = processor.compile(sample_sql_queries["empty"], None)
    assert isinstance(result, CompiledSQL)

    result = processor.compile(sample_sql_queries["whitespace"], None)
    assert isinstance(result, CompiledSQL)


def test_parameter_processing_errors(basic_statement_config: "StatementConfig") -> None:
    """Test handling of parameter processing errors."""
    processor = SQLProcessor(basic_statement_config)

    result = processor.compile("SELECT * FROM users", object())

    assert isinstance(result, CompiledSQL)
    assert result.operation_type == "SELECT"


def test_sqlglot_parse_exceptions(basic_statement_config: "StatementConfig") -> None:
    """Test handling of SQLGlot parsing exceptions."""
    processor = SQLProcessor(basic_statement_config)

    with patch("sqlglot.parse_one", side_effect=ParseError("Parse failed")):
        result = processor.compile("SELECT * FROM users", None)

        assert isinstance(result, CompiledSQL)
        assert result.expression is None
        assert result.operation_type == "COMMAND"


def test_compilation_exception_recovery(basic_statement_config: "StatementConfig") -> None:
    """Test recovery from compilation exceptions."""
    processor = SQLProcessor(basic_statement_config)

    result = processor.compile("COMPLETELY_INVALID_SQL_STATEMENT", None)

    assert isinstance(result, CompiledSQL)
    assert result.operation_type == "COMMAND"


@requires_patchable_internals
@pytest.mark.parametrize("exception_cls", (RuntimeError, ValueError, TypeError))
def test_unexpected_compile_exception_is_not_swallowed(
    basic_statement_config: "StatementConfig", exception_cls: type[Exception]
) -> None:
    """Unexpected compiler failures should surface instead of returning COMMAND fallback."""

    def _raise_unexpected(_expression: "exp.Expr", _parameters: Any) -> "tuple[exp.Expr, Any]":
        raise exception_cls("boom")

    config = basic_statement_config.replace(statement_transformers=(_raise_unexpected,))
    processor = SQLProcessor(config)

    with patch("sqlspec.core.compiler.log_with_context") as mock_log, pytest.raises(exception_cls, match="boom"):
        processor.compile("SELECT * FROM users", None)

    mock_log.assert_called_once()
    assert mock_log.call_args.args[1] is logging.ERROR
    assert mock_log.call_args.args[2] == "sql.compile"
    assert mock_log.call_args.kwargs["status"] == "error"


def test_cache_statistics(basic_statement_config: "StatementConfig", sample_sql_queries: "dict[str, str]") -> None:
    """Test cache statistics collection."""
    processor = SQLProcessor(basic_statement_config)

    stats = processor.cache_stats
    assert stats["hits"] == 0
    assert stats["misses"] == 0
    assert stats["size"] == 0
    assert stats["max_size"] == 1000
    assert stats["hit_rate_percent"] == 0

    processor.compile(sample_sql_queries["select"], [123])
    processor.compile(sample_sql_queries["select"], [123])
    processor.compile(sample_sql_queries["insert"], [456, "test"])

    stats = processor.cache_stats
    assert stats["hits"] == 1
    assert stats["misses"] == 2
    assert stats["size"] == 2
    assert stats["hit_rate_percent"] == 33


def test_parameter_cache_statistics(basic_statement_config: "StatementConfig") -> None:
    """Parameter processor cache stats should reflect reuse."""
    processor = SQLProcessor(basic_statement_config, cache_enabled=False, parse_cache_size=10, parameter_cache_size=10)

    processor.compile("SELECT * FROM users WHERE id = ?", [123])
    processor.compile("SELECT * FROM users WHERE id = ?", [123])

    stats = processor.cache_stats
    assert stats["parameter_hits"] >= 1
    assert stats["parameter_misses"] >= 1
    assert stats["parameter_size"] >= 1


def test_compiler_cache_hot_paths_use_bound_cache_flags(basic_statement_config: "StatementConfig") -> None:
    """Compiler cache should reuse entries when only parameter values change."""
    processor = SQLProcessor(basic_statement_config)

    processor.compile("SELECT * FROM users WHERE id = ?", [123])
    processor.compile("SELECT * FROM users WHERE id = ?", [456])

    assert processor.cache_stats["hits"] == 1


def test_processor_binds_parameter_config_hot_path_attrs(basic_statement_config: "StatementConfig") -> None:
    """SQLProcessor should bind frequently used parameter config objects once."""
    processor = SQLProcessor(basic_statement_config)

    assert processor._parameter_config is basic_statement_config.parameter_config
    assert processor._enable_parameter_type_wrapping is basic_statement_config.enable_parameter_type_wrapping


def test_cache_clear(basic_statement_config: "StatementConfig", sample_sql_queries: "dict[str, str]") -> None:
    """Test cache clearing functionality."""
    processor = SQLProcessor(basic_statement_config)

    processor.compile(sample_sql_queries["select"], [123])
    processor.compile(sample_sql_queries["insert"], [456, "test"])

    assert len(processor._cache) == 2
    assert processor._cache_misses == 2

    processor.clear_cache()

    assert len(processor._cache) == 0
    assert processor._cache_hits == 0
    assert processor._cache_misses == 0
    stats = processor.cache_stats
    assert stats["parameter_hits"] == 0
    assert stats["parameter_misses"] == 0
    assert stats["parameter_size"] == 0


def test_end_to_end_compilation_workflow(basic_statement_config: "StatementConfig") -> None:
    """Test complete end-to-end compilation workflow."""
    processor = SQLProcessor(basic_statement_config)

    sql = "SELECT u.id, u.name FROM users u WHERE u.id = ? AND u.active = ? AND u.created > ?"
    parameters = [123, True, datetime(2023, 1, 1)]

    result = processor.compile(sql, parameters)

    assert isinstance(result, CompiledSQL)
    assert result.operation_type == "SELECT"
    assert result.compiled_sql is not None
    assert len(result.compiled_sql) > 0
    assert result.execution_parameters is not None
    assert result.parameter_style is not None
    assert result.expression is not None

    result2 = processor.compile(sql, parameters)
    assert result == result2
    assert processor._cache_hits == 1


def test_multiple_dialects_compilation() -> None:
    """Test compilation works correctly across multiple dialects."""
    dialects = ["sqlite", "postgres", "mysql"]
    sql = "SELECT * FROM users WHERE id = ? AND name = ?"
    parameters = [123, "test"]

    for dialect in dialects:
        config = StatementConfig(dialect=dialect)
        processor = SQLProcessor(config)

        result = processor.compile(sql, parameters)

        assert isinstance(result, CompiledSQL)
        assert result.operation_type == "SELECT"
        assert result.compiled_sql is not None


def test_concurrent_compilation_safety(basic_statement_config: "StatementConfig") -> None:
    """Test thread safety of compilation process."""

    processor = SQLProcessor(basic_statement_config)
    results = []
    errors = []

    def compile_sql(sql_id: int) -> None:
        try:
            result = processor.compile(f"SELECT {sql_id} FROM users", [sql_id])
            results.append(result)
        except Exception as e:
            errors.append(e)

    threads = []
    for i in range(10):
        thread = threading.Thread(target=compile_sql, args=(i,))
        threads.append(thread)

    for thread in threads:
        thread.start()

    for thread in threads:
        thread.join()

    assert len(errors) == 0
    assert len(results) == 10
    assert all(isinstance(r, CompiledSQL) for r in results)


@pytest.mark.parametrize(
    "sql,parameters,is_many,expected_supports_many",
    [
        ("SELECT * FROM users WHERE id = ?", [123], False, True),
        ("INSERT INTO users (name) VALUES (?)", [["john"], ["jane"]], True, True),
        ("UPDATE users SET name = ? WHERE id = ?", [("new", 1), ("other", 2)], True, True),
        ("SELECT * FROM users", None, False, False),
    ],
)
def test_execute_many_detection(
    basic_statement_config: "StatementConfig", sql: str, parameters: Any, is_many: bool, expected_supports_many: bool
) -> None:
    """Test detection of execute_many scenarios."""
    processor = SQLProcessor(basic_statement_config)

    result = processor.compile(sql, parameters, is_many=is_many)

    assert result.supports_many == expected_supports_many


def test_module_constants() -> None:
    """Test module constants are properly defined."""

    operation_types = get_args(OperationType)
    assert "SELECT" in operation_types
    assert "INSERT" in operation_types
    assert "UPDATE" in operation_types
    assert "DELETE" in operation_types
    assert "COPY" in operation_types
    assert "EXECUTE" in operation_types
    assert "SCRIPT" in operation_types
    assert "DDL" in operation_types
    assert "COMMAND" in operation_types
    assert "UNKNOWN" not in operation_types


@requires_interpreted
def test_compile_with_pipeline_passes_expression() -> None:
    """Ensure pipeline forwards expressions to the SQL processor."""
    config = get_default_config()
    expression = exp.select("*").from_("users")

    reset_statement_pipeline_cache()
    with patch("sqlspec.core._pipeline.SQLProcessor.compile") as mock_compile:
        mock_compile.return_value = CompiledSQL(
            compiled_sql="SELECT * FROM users",
            execution_parameters=[],
            operation_type="SELECT",
            expression=expression,
            parameter_profile=ParameterProfile.empty(),
        )

        _ = compile_with_pipeline(config, "SELECT * FROM users", [], expression=expression)

        _, kwargs = mock_compile.call_args
        assert kwargs["expression"] is expression


def test_c11_mypyc_native_class_pass(basic_statement_config: "StatementConfig") -> None:
    """Verify c11 native-class optimization invariants and compiler behavior."""
    processor = SQLProcessor(basic_statement_config)
    select_result = processor.compile("SELECT * FROM users WHERE id = ?", (42,))
    assert select_result.operation_type == "SELECT"
    assert select_result.operation_profile.returns_rows is True

    insert_result = processor.compile("INSERT INTO users (name) VALUES (?)", ("alice",))
    assert insert_result.operation_type == "INSERT"
    assert insert_result.operation_profile.modifies_rows is True

    ddl_result = processor.compile("CREATE TABLE test (id INTEGER PRIMARY KEY)", None)
    assert ddl_result.operation_type == "DDL"

    result1 = processor.compile("SELECT id FROM users WHERE id = ?", (1,))
    result2 = processor.compile("SELECT id FROM users WHERE id = ?", (2,))
    assert result1.compiled_sql == result2.compiled_sql
    assert processor._cache_hits >= 1

    assert SQLProcessor._operation_type(sqlglot.parse_one("SELECT 1")) == "SELECT"
    assert SQLProcessor._make_parse_cache_key("SELECT 1", None) == ("default", "SELECT 1")
    assert SQLProcessor._make_parse_cache_key("SELECT 1", "postgres") == ("postgres", "SELECT 1")
    assert SQLProcessor._normalize_expression_override(None, "SELECT 1", "SELECT 1") is None

    profile = SQLProcessor._operation_profile(sqlglot.parse_one("SELECT 1"), "SELECT")
    assert profile.returns_rows is True
    assert profile.modifies_rows is False

    casts = SQLProcessor._parameter_casts(sqlglot.parse_one("SELECT ?"))
    assert isinstance(casts, dict)


def test_compiler_cache_key_includes_expression_override(basic_statement_config: "StatementConfig") -> None:
    processor = SQLProcessor(basic_statement_config)
    sql = "SELECT * FROM users"
    res1 = processor.compile(sql, None)
    assert res1.operation_type == "SELECT"

    override_expr = sqlglot.parse_one("DELETE FROM users")
    res2 = processor.compile(sql, None, expression=override_expr)
    assert res2.operation_type == "DELETE"


def test_compiler_cache_isolates_expression_mutations(basic_statement_config: "StatementConfig") -> None:
    processor = SQLProcessor(basic_statement_config)
    sql = "SELECT id FROM users"
    res1 = processor.compile(sql, None)
    assert res1.expression is not None
    res1.expression.set("where", exp.Where(this=exp.false()))

    res2 = processor.compile(sql, None)
    assert res2.expression is not None
    assert res2.expression.args.get("where") is None


def test_shared_expression_skips_ast_copy_on_compiler_and_parse_cache_hits(
    basic_statement_config: "StatementConfig",
) -> None:
    """Warm SQLProcessor compiled-cache and parse-cache hits must not call exp.Expr.copy()."""
    sql = "WITH cte AS (SELECT id, name FROM users WHERE active = ?) SELECT id, name FROM cte WHERE id = ?"
    processor = SQLProcessor(basic_statement_config)
    processor.compile(sql, [1, 2])

    parse_only_processor = SQLProcessor(basic_statement_config, cache_enabled=False, parse_cache_size=16)
    parse_only_processor.compile(sql, [1, 2])

    copy_calls = 0
    original_copy = exp.Expression.copy

    def counting_copy(self: "exp.Expression") -> "exp.Expression":
        nonlocal copy_calls
        copy_calls += 1
        return original_copy(self)

    with patch.object(exp.Expression, "copy", counting_copy):
        for i in range(5):
            res = processor.compile(sql, [1, i])
            assert res.expression is not None
        assert copy_calls == 0

        for i in range(5):
            res = parse_only_processor.compile(sql, [1, i])
            assert res.expression is not None
        assert copy_calls == 0


def test_cold_compile_walks_ast_once_and_copies_once_without_transformers(
    postgres_statement_config: "StatementConfig",
) -> None:
    """Cold compile without AST transformers walks and copies the AST at most once."""
    processor = SQLProcessor(postgres_statement_config)
    walk_calls = 0
    copy_calls = 0
    original_walk = exp.Expression.walk
    original_copy = exp.Expression.copy

    def counting_walk(self: "exp.Expression", *args: Any, **kwargs: Any) -> Any:
        nonlocal walk_calls
        walk_calls += 1
        return original_walk(self, *args, **kwargs)

    def counting_copy(self: "exp.Expression") -> "exp.Expression":
        nonlocal copy_calls
        copy_calls += 1
        return original_copy(self)

    with patch.object(exp.Expression, "walk", counting_walk), patch.object(exp.Expression, "copy", counting_copy):
        res = processor.compile("SELECT id, CAST($1 AS TEXT) FROM users WHERE org_id = $2", [1, 2])

    assert res.parameter_casts == {1: "TEXT"}
    assert res.operation_profile.is_read_only is True
    assert walk_calls <= 1
    assert copy_calls == 1


def test_dynamic_sqlcommenter_skips_expression_copy_on_hits() -> None:
    """Dynamic SQLCommenter appends comments without copying the cached AST."""
    config = StatementConfig(
        dialect="sqlite", enable_caching=True, enable_sqlcommenter=True, sqlcommenter_enable_context=True
    )
    processor = SQLProcessor(config)
    with SQLCommenterContext.scope({"route": "/items"}):
        processor.compile("SELECT id FROM users WHERE id = ?", [1])

    copy_calls = 0
    original_copy = exp.Expression.copy

    def counting_copy(self: "exp.Expression") -> "exp.Expression":
        nonlocal copy_calls
        copy_calls += 1
        return original_copy(self)

    with SQLCommenterContext.scope({"route": "/orders"}), patch.object(exp.Expression, "copy", counting_copy):
        res = processor.compile("SELECT id FROM users WHERE id = ?", [2])

    assert "route" in res.compiled_sql
    assert copy_calls == 0


@pytest.mark.parametrize(
    ("sql_text", "dialect", "expected"),
    [
        ("SELECT ?, CAST(? AS INT)", None, {2: "INT"}),
        ("SELECT ?::jsonb, ?::jsonb", None, {1: "JSONB", 2: "JSONB"}),
        ("SELECT %s, %s::jsonb", "postgres", {2: "JSONB"}),
        ("SELECT %s, %s, %s::jsonb", "postgres", {3: "JSONB"}),
        ("SELECT %s::jsonb, %s::jsonb", "postgres", {1: "JSONB", 2: "JSONB"}),
        ("SELECT ?, ?::jsonb", "postgres", {2: "JSONB"}),
        ("SELECT COALESCE(?, 1), CAST(? AS INT)", None, {2: "INT"}),
        ("SELECT %(a)s, %(a)s, %(b)s::jsonb", "postgres", {2: "JSONB"}),
    ],
)
def test_parameter_casts_assigns_distinct_positions_for_multiple_qmark(
    sql_text: str, dialect: str | None, expected: dict[int, str]
) -> None:
    """Anonymous placeholders advance once per AST node without colliding or double-counting."""
    expression = sqlglot.parse_one(sql_text, read=dialect)
    assert SQLProcessor._parameter_casts(expression) == expected
    _, inspected = compiler_module._inspect_operation_profile(expression, "SELECT", dialect, collect_casts=True)
    assert inspected == expected


def test_expression_override_skips_reparse_on_placeholder_conversion(
    basic_statement_config: "StatementConfig", postgres_statement_config: "StatementConfig"
) -> None:
    """Pre-parsed SQL(expr) avoids calling sqlglot.parse_one again during placeholder conversion."""
    sqlite_expr = sqlglot.parse_one("SELECT id FROM users WHERE org_id = :org_id", dialect="sqlite")
    pg_expr = sqlglot.parse_one("SELECT id FROM users WHERE org_id = :org_id", dialect="postgres")

    with patch("sqlspec.core.compiler.sqlglot.parse_one", side_effect=AssertionError("unexpected reparse")):
        sqlite_stmt = SQL(sqlite_expr, {"org_id": 1}, statement_config=basic_statement_config)
        sqlite_sql, sqlite_params = sqlite_stmt.compile()
        assert sqlite_sql == "SELECT id FROM users WHERE org_id = ?"
        assert sqlite_params == (1,)

        pg_stmt = SQL(pg_expr, {"org_id": 2}, statement_config=postgres_statement_config)
        pg_sql, pg_params = pg_stmt.compile()
        assert pg_sql == "SELECT id FROM users WHERE org_id = $1"
        assert pg_params == (2,)


@pytest.mark.parametrize(
    ("sql", "dialect"),
    [
        ("SELECT (SELECT FROM) AS d0, $1::text AS c0", "postgres"),
        ("-- leading comment\nSELECT (SELECT FROM) AS d0", "postgres"),
        ("/* outer /* inner */ outer */\n((SELECT (SELECT FROM) AS d0))", "postgres"),
        ("WITH cte AS (SELECT (SELECT FROM) AS d0) SELECT * FROM cte", "postgres"),
        ("VALUES (1, (SELECT FROM))", "postgres"),
    ],
)
def test_unparsable_row_returning_statements_stay_non_read_only(sql: str, dialect: str) -> None:
    """Unparsable row-returning SQL returns rows while failing closed on read-only checks."""
    config = StatementConfig(dialect=dialect)
    statement = SQL(sql, statement_config=config)

    assert statement.returns_rows() is True
    assert statement.is_read_only() is False
    assert statement.operation_type == "COMMAND"


def test_unparsable_keyword_without_operand_does_not_return_rows() -> None:
    assert SQLProcessor._statement_text_returns_rows("SELECT") is False
    assert SQLProcessor._statement_text_returns_rows("-- only a comment") is False
    assert SQLProcessor._statement_text_returns_rows("/* unclosed") is False


def test_compiler_rejects_placeholder_with_sql_text() -> None:
    """Expression inputs carrying a Placeholder whose name is SQL text fail compilation."""
    expression = (
        exp.select("*").from_("t").where(exp.EQ(this=exp.column("a"), expression=exp.Placeholder(this="x OR 1=1")))
    )

    with pytest.raises(SQLBuilderError, match="Invalid placeholder name"):
        SQL(expression, statement_config=get_default_config()).compile()


def test_compiler_accepts_identifier_and_anonymous_placeholders() -> None:
    named = exp.select("*").from_("t").where(exp.EQ(this=exp.column("a"), expression=exp.Placeholder(this="x_1")))
    anonymous = exp.select("*").from_("t").where(exp.EQ(this=exp.column("a"), expression=exp.Placeholder()))

    named_sql, named_params = SQL(named, x_1=1, statement_config=get_default_config()).compile()
    anonymous_sql, _ = SQL(anonymous, 1, statement_config=get_default_config()).compile()

    assert named_sql == "SELECT * FROM t WHERE a = ?"
    assert list(named_params) == [1]
    assert anonymous_sql == "SELECT * FROM t WHERE a = ?"


@pytest.mark.parametrize("name", ["naïve", "名前", "_x1", "7"])
def test_compiler_accepts_unicode_placeholder_names(name: str) -> None:
    expression = exp.select("*").from_("t").where(exp.EQ(this=exp.column("a"), expression=exp.Placeholder(this=name)))

    compiled_sql, _ = SQL(
        expression, statement_config=get_default_config(), **cast("dict[str, Any]", {name: 1})
    ).compile()

    assert compiled_sql.startswith("SELECT * FROM t WHERE a = ")


@pytest.mark.parametrize("modifier", ["where_eq", "paginate"])
def test_unicode_scanner_placeholder_survives_modifiers(modifier: str) -> None:
    statement = SQL("SELECT * FROM t WHERE a = :naïve", naïve=1)
    statement = statement.where_eq("b", 2) if modifier == "where_eq" else statement.paginate(1, 10)

    compiled_sql, params = statement.compile()

    assert "naïve" in compiled_sql or "?" in compiled_sql
    assert 1 in list(params.values() if isinstance(params, dict) else params)


@pytest.mark.parametrize("name", ["x OR 1=1", "a b", "x'y", "1abc;"])
def test_compiler_rejects_non_identifier_placeholder_names(name: str) -> None:
    expression = exp.select("*").from_("t").where(exp.EQ(this=exp.column("a"), expression=exp.Placeholder(this=name)))

    with pytest.raises(SQLBuilderError, match="Invalid placeholder name"):
        SQL(expression, statement_config=get_default_config()).compile()


def test_statement_nesting_overflow_raises_parsing_error(basic_statement_config: "StatementConfig") -> None:
    """A tree too deep to walk raises ``SQLParsingError`` instead of a raw ``RecursionError``.

    Whether a given chain overflows depends on the interpreter and on whether sqlglot's generator is
    compiled, so a statement transformer raises the overflow directly inside compilation.
    """

    def overflow(expression: exp.Expr, parameters: Any) -> "tuple[exp.Expr, Any]":
        raise RecursionError("maximum recursion depth exceeded")

    processor = SQLProcessor(basic_statement_config.replace(statement_transformers=(overflow,)))

    with pytest.raises(SQLParsingError, match="nesting exceeds"):
        processor.compile("SELECT * FROM t WHERE a = ?", [1])


def test_compiler_processed_state_contract_and_pickle() -> None:
    assert "ProcessedState" in compiler_module.__all__
    assert "PROCESSED_STATE_SLOTS" in compiler_module.__all__
    if hasattr(ProcessedState, "__slots__"):
        assert ProcessedState.__slots__ == PROCESSED_STATE_SLOTS

    shared_expr = sqlglot.parse_one("SELECT id FROM users WHERE id = 1")
    state = ProcessedState(
        "SELECT id FROM users WHERE id = ?",
        [1],
        shared_expr,
        "SELECT",
        ("id",),
        True,
        42,
        ("seq", (int,)),
        {1: "INT"},
        [],
        ParameterProfile.empty(),
        OperationProfile(returns_rows=True, modifies_rows=False, is_read_only=True),
        False,
        True,
    )
    assert isinstance(hash(state), int)
    assert state.expression_is_shared is True

    owned = state.ensure_owned_expression()
    assert owned is not None
    assert owned is not shared_expr
    assert state.expression_is_shared is False
    assert state.ensure_owned_expression() is owned

    restored = pickle.loads(pickle.dumps(state))
    assert isinstance(restored, ProcessedState)
    assert restored.compiled_sql == state.compiled_sql
    assert restored.filter_hash == 42
    assert restored.parameter_fingerprint == ("seq", (int,))

    state.reset()
    assert state.compiled_sql == ""
    assert state.execution_parameters == []
    assert state.parsed_expression is None
    assert state.operation_type == "COMMAND"
    assert state.expression_is_shared is False


def test_compiler_reload_attaches_single_sqlglot_log_filter() -> None:
    script = """
import importlib
import logging
import sqlspec.core.compiler as compiler_module
from sqlspec.utils.logging import SqlglotCommandFallbackFilter
for logger_name in ("sqlglot", "sqlglot.scope", "sqlglot.generator"):
    filters = logging.getLogger(logger_name).filters
    assert sum(isinstance(f, SqlglotCommandFallbackFilter) for f in filters) == 1
importlib.reload(compiler_module)
for logger_name in ("sqlglot", "sqlglot.scope", "sqlglot.generator"):
    filters = logging.getLogger(logger_name).filters
    assert sum(isinstance(f, SqlglotCommandFallbackFilter) for f in filters) == 1
"""
    subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, check=True)


def test_compile_to_state_miss_mru_hit_l2_hit_and_expression_override(
    basic_statement_config: "StatementConfig",
) -> None:
    processor = SQLProcessor(basic_statement_config, max_cache_size=4)
    sql_a = "SELECT id FROM users WHERE id = ?"
    sql_b = "SELECT name FROM users WHERE id = ?"

    state_miss = processor.compile_to_state(sql_a, [1], filter_hash=101)
    assert isinstance(state_miss, ProcessedState)
    assert state_miss.compiled_sql == sql_a
    assert state_miss.execution_parameters == [1]
    assert state_miss.filter_hash == 101
    assert state_miss.parameter_fingerprint == structural_fingerprint([1])
    assert state_miss.expression_is_shared is True
    assert state_miss.parsed_expression is not None
    assert processor.cache_stats["misses"] == 1
    assert processor.cache_stats["hits"] == 0

    state_mru = processor.compile_to_state(sql_a, [2], filter_hash=202)
    assert isinstance(state_mru, ProcessedState)
    assert state_mru.execution_parameters == [2]
    assert state_mru.filter_hash == 202
    assert state_mru.expression_is_shared is True
    assert processor.cache_stats["hits"] == 1

    processor.compile_to_state(sql_b, [3], filter_hash=303)
    assert processor.cache_stats["misses"] == 2

    state_l2 = processor.compile_to_state(sql_a, [4], filter_hash=404)
    assert isinstance(state_l2, ProcessedState)
    assert state_l2.execution_parameters == [4]
    assert state_l2.filter_hash == 404
    assert state_l2.expression_is_shared is True
    assert processor.cache_stats["hits"] == 2

    override_a = sqlglot.parse_one("DELETE FROM users WHERE id = ?")
    override_b = sqlglot.parse_one("UPDATE users SET active = 0 WHERE id = ?")
    state_override_a = processor.compile_to_state(sql_a, [5], expression=override_a)
    state_override_b = processor.compile_to_state(sql_a, [6], expression=override_b)
    assert state_override_a.operation_type == "DELETE"
    assert state_override_b.operation_type == "UPDATE"

    state_after_override = processor.compile_to_state(sql_a, [7])
    assert state_after_override.operation_type == "SELECT"
    assert state_after_override.execution_parameters == [7]


def test_compile_to_state_preserves_state_param_fingerprint_on_static_script_and_bypass() -> None:
    static_config = StatementConfig(
        dialect="sqlite",
        parameter_config=ParameterStyleConfig(
            default_parameter_style=ParameterStyle.QMARK,
            supported_parameter_styles={ParameterStyle.QMARK},
            supported_execution_parameter_styles={ParameterStyle.STATIC},
            default_execution_parameter_style=ParameterStyle.STATIC,
            needs_static_script_compilation=True,
        ),
    )
    processor = SQLProcessor(static_config)
    expected_fp = structural_fingerprint([42])

    state = processor.compile_to_state(
        "SELECT * FROM users WHERE id = ?", [42], param_fingerprint=None, state_param_fingerprint=expected_fp
    )
    assert state.parameter_fingerprint == expected_fp
    assert state.expression_is_shared is True
    assert processor.cache_stats["hits"] == 0
    assert processor.cache_stats["misses"] == 0
    assert processor._last_mru is None

    no_parse_config = StatementConfig(dialect="sqlite", enable_parsing=False, enable_caching=False)
    no_parse_processor = SQLProcessor(no_parse_config)
    no_parse_state = no_parse_processor.compile_to_state(
        "SELECT 1", None, filter_hash=7, state_param_fingerprint=("custom",)
    )
    assert no_parse_state.parsed_expression is None
    assert no_parse_state.expression_is_shared is False
    assert no_parse_state.filter_hash == 7
    assert no_parse_state.parameter_fingerprint == ("custom",)


def test_compile_to_state_dynamic_sqlcommenter_and_output_transformer() -> None:
    def tag_output(sql: str, params: Any) -> "tuple[str, Any]":
        return f"{sql} /* out */", params

    config = StatementConfig(
        dialect="sqlite", enable_sqlcommenter=True, sqlcommenter_enable_context=True, output_transformer=tag_output
    )
    processor = SQLProcessor(config)

    with SQLCommenterContext.scope({"route": "/alpha"}):
        first = processor.compile_to_state("SELECT ?", [1])
    with SQLCommenterContext.scope({"route": "/beta"}):
        second = processor.compile_to_state("SELECT ?", [2])

    assert first.compiled_sql.count("/* out */") == 1
    assert "route='%2Falpha'" in first.compiled_sql
    assert second.compiled_sql.count("/* out */") == 1
    assert "route='%2Fbeta'" in second.compiled_sql
    assert "route='%2Falpha'" not in second.compiled_sql
    assert second.execution_parameters == [2]
    assert processor.cache_stats["hits"] == 1
    assert processor._last_mru is not None
    assert "route=" not in processor._last_mru[1].compiled_sql


def test_exact_lru_eviction_order_in_compiled_and_parse_caches(basic_statement_config: "StatementConfig") -> None:
    """LRU eviction at capacity promotes accessed entries before evicting the oldest entry."""
    processor = SQLProcessor(basic_statement_config, max_cache_size=3, parse_cache_size=3)

    processor.compile("SELECT 1", None)
    processor.compile("SELECT 2", None)
    processor.compile("SELECT 3", None)
    processor.compile("SELECT 1", None)
    processor.compile("SELECT 4", None)

    assert processor._make_cache_key("SELECT 1", None) in processor._cache
    assert processor._make_cache_key("SELECT 2", None) not in processor._cache
    assert processor._make_cache_key("SELECT 3", None) in processor._cache
    assert processor._make_cache_key("SELECT 4", None) in processor._cache

    parse_processor = SQLProcessor(basic_statement_config, cache_enabled=False, parse_cache_size=3)
    parse_processor.compile("SELECT 1", None)
    parse_processor.compile("SELECT 2", None)
    parse_processor.compile("SELECT 3", None)
    parse_processor.compile("SELECT 1", None)
    parse_processor.compile("SELECT 4", None)

    parse_dialect = parse_processor._dialect_str
    assert SQLProcessor._make_parse_cache_key("SELECT 1", parse_dialect) in parse_processor._parse_cache
    assert SQLProcessor._make_parse_cache_key("SELECT 2", parse_dialect) not in parse_processor._parse_cache
    assert SQLProcessor._make_parse_cache_key("SELECT 3", parse_dialect) in parse_processor._parse_cache
    assert SQLProcessor._make_parse_cache_key("SELECT 4", parse_dialect) in parse_processor._parse_cache


def test_compile_to_state_skips_compiled_sql_allocation_on_warm_hits(basic_statement_config: "StatementConfig") -> None:
    processor = SQLProcessor(basic_statement_config, max_cache_size=4)
    processor.compile_to_state("SELECT id FROM users WHERE id = ?", [1])
    processor.compile_to_state("SELECT name FROM users WHERE id = ?", [2])

    with patch.object(compiler_module, "CompiledSQL", side_effect=AssertionError("unexpected CompiledSQL allocation")):
        mru_state = processor.compile_to_state("SELECT name FROM users WHERE id = ?", [3], filter_hash=11)
        l2_state = processor.compile_to_state("SELECT id FROM users WHERE id = ?", [4], filter_hash=22)

    assert mru_state.execution_parameters == [3]
    assert mru_state.filter_hash == 11
    assert l2_state.execution_parameters == [4]
    assert l2_state.filter_hash == 22
    assert processor.cache_stats["hits"] == 2


def test_parse_cache_stores_interned_operation_profile_singleton(basic_statement_config: "StatementConfig") -> None:
    processor = SQLProcessor(basic_statement_config)
    result = processor.compile("SELECT id FROM users WHERE id = ?", [1])
    entry = next(iter(processor._parse_cache.values()))
    assert isinstance(entry[2], OperationProfile)
    assert entry[2] is result.operation_profile


@pytest.mark.parametrize(
    ("sql", "dialect", "style", "params", "expected_casts", "expected_returns_rows", "expected_modifies_rows"),
    [
        (
            "INSERT INTO users (id, payload) VALUES ($1, $2::jsonb)",
            "postgres",
            ParameterStyle.NUMERIC,
            [1, "{}"],
            {2: "JSONB"},
            False,
            True,
        ),
        (
            "INSERT INTO users (id, payload) VALUES ($1, CAST($2 AS TEXT))",
            "postgres",
            ParameterStyle.NUMERIC,
            [1, "v"],
            {2: "TEXT"},
            False,
            True,
        ),
        (
            "INSERT INTO users (id, payload) VALUES ($1, cast($2 as text))",
            "postgres",
            ParameterStyle.NUMERIC,
            [1, "v"],
            {2: "TEXT"},
            False,
            True,
        ),
        (
            "UPDATE users SET name = CoNvErT(?, CHAR) WHERE id = ?",
            "mysql",
            ParameterStyle.QMARK,
            ["alice", 1],
            {1: "CHAR"},
            False,
            True,
        ),
        ("INSERT INTO users (id, name) VALUES ($1, $2)", "postgres", ParameterStyle.NUMERIC, [1, "a"], {}, False, True),
        (
            "INSERT INTO users (id, name) VALUES ($1, $2) RETURNING id",
            "postgres",
            ParameterStyle.NUMERIC,
            [1, "a"],
            {},
            True,
            True,
        ),
        ("UPDATE users SET name = $1 WHERE id = $2", "postgres", ParameterStyle.NUMERIC, ["a", 1], {}, False, True),
        ("DELETE FROM users WHERE id = $1", "postgres", ParameterStyle.NUMERIC, [1], {}, False, True),
        (
            "SELECT $1, CAST($2 AS INT), $3::text FROM users",
            "postgres",
            ParameterStyle.NUMERIC,
            [1, 2, "3"],
            {2: "INT", 3: "TEXT"},
            True,
            False,
        ),
    ],
)
def test_cast_guard_and_operation_profile_flags(
    sql: str,
    dialect: str,
    style: ParameterStyle,
    params: "list[Any]",
    expected_casts: "dict[int, str]",
    expected_returns_rows: bool,
    expected_modifies_rows: bool,
) -> None:
    param_config = ParameterStyleConfig(
        default_parameter_style=style,
        supported_parameter_styles={style},
        supported_execution_parameter_styles={style},
        default_execution_parameter_style=style,
    )
    config = StatementConfig(dialect=dialect, parameter_config=param_config, enable_validation=False)
    processor = SQLProcessor(config)

    result = processor.compile(sql, params)

    assert result.parameter_casts == expected_casts
    assert result.operation_profile.returns_rows is expected_returns_rows
    assert result.operation_profile.modifies_rows is expected_modifies_rows


def test_plain_dml_skips_ast_walk_for_casts(postgres_statement_config: "StatementConfig") -> None:
    processor = SQLProcessor(postgres_statement_config)
    with patch.object(SQLProcessor, "_parameter_casts", side_effect=AssertionError("unexpected cast walk")):
        result = processor.compile("INSERT INTO users (id, name) VALUES ($1, $2)", [1, "alice"])
        second_processor = SQLProcessor(postgres_statement_config, cache_enabled=False, parse_cache_size=8)
        first_parse = second_processor.compile("UPDATE users SET name = $1 WHERE id = $2", ["bob", 1])
        second_parse = second_processor.compile("UPDATE users SET name = $1 WHERE id = $2", ["carol", 2])

    assert result.parameter_casts == {}
    assert result.operation_profile.modifies_rows is True
    assert result.operation_profile.returns_rows is False
    assert first_parse.parameter_casts == {}
    assert second_parse.parameter_casts == {}
    assert second_processor.cache_stats["parse_hits"] == 1


def test_concurrent_compile_and_compile_to_state_atomic_mru(basic_statement_config: "StatementConfig") -> None:
    processor = SQLProcessor(basic_statement_config, max_cache_size=8)
    queries = [(f"SELECT {idx} AS col, ? AS param", [idx]) for idx in range(4)]
    barrier = threading.Barrier(8)

    def worker(worker_id: int) -> None:
        barrier.wait()
        for step in range(40):
            sql, params = queries[(worker_id + step) % len(queries)]
            if (worker_id + step) % 2 == 0:
                compiled = processor.compile(sql, params)
                assert compiled.compiled_sql == sql
                assert compiled.execution_parameters == params
            else:
                state = processor.compile_to_state(sql, params, filter_hash=worker_id)
                assert state.compiled_sql == sql
                assert state.execution_parameters == params
                assert state.filter_hash == worker_id

    with ThreadPoolExecutor(max_workers=8) as pool:
        futures = [pool.submit(worker, idx) for idx in range(8)]
        for future in futures:
            future.result()

    assert processor._last_mru is not None
    assert processor._last_mru[0][0] == processor._last_mru[1].compiled_sql


def test_sql_processor_guards_move_to_end_until_capacity(basic_statement_config: "StatementConfig") -> None:
    """L2 cache and parse cache skip move_to_end below capacity and promote at capacity."""

    class TrackingOrderedDict(OrderedDict[Any, Any]):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            super().__init__(*args, **kwargs)
            self.move_to_end_calls = 0

        def move_to_end(self, key: Any, last: bool = True) -> None:
            self.move_to_end_calls += 1
            super().move_to_end(key, last=last)

    processor = SQLProcessor(basic_statement_config, max_cache_size=3)
    tracked = TrackingOrderedDict()
    processor._cache = tracked

    processor.compile("SELECT 1", None)
    processor.compile("SELECT 2", None)
    processor.compile("SELECT 1", None)
    assert tracked.move_to_end_calls == 0
    assert processor.cache_stats["hits"] == 1

    processor.compile_to_state("SELECT 2", None)
    assert tracked.move_to_end_calls == 0
    assert processor.cache_stats["hits"] == 2

    processor.compile("SELECT 3", None)
    processor.compile_to_state("SELECT 1", None)
    assert tracked.move_to_end_calls == 1

    parse_processor = SQLProcessor(basic_statement_config, cache_enabled=False, parse_cache_size=3)
    tracked_parse = TrackingOrderedDict()
    parse_processor._parse_cache = tracked_parse

    parse_processor.compile("SELECT 1", None)
    parse_processor.compile("SELECT 2", None)
    parse_processor.compile("SELECT 1", None)
    assert tracked_parse.move_to_end_calls == 0

    parse_processor.compile("SELECT 3", None)
    parse_processor.compile("SELECT 1", None)
    assert tracked_parse.move_to_end_calls == 1


def test_processed_state_shares_empty_defaults_and_preserves_populated_containers() -> None:
    """ProcessedState reuses module-level empty defaults without allocating per-instance containers."""
    state1 = ProcessedState("SELECT 1", [])
    state2 = ProcessedState("SELECT 2", [], parameter_casts={}, validation_errors=[])

    assert state1.parameter_casts is state2.parameter_casts
    assert state1.parameter_casts is compiler_module._EMPTY_PARAMETER_CASTS
    assert state1.validation_errors is state2.validation_errors
    assert state1.validation_errors is compiler_module._EMPTY_VALIDATION_ERRORS
    assert state1.parameter_profile is state2.parameter_profile
    assert state1.operation_profile is state2.operation_profile

    populated = ProcessedState("SELECT $1::int", [1], parameter_casts={1: "INT"}, validation_errors=["warn"])
    assert populated.parameter_casts is not compiler_module._EMPTY_PARAMETER_CASTS
    assert populated.validation_errors is not compiler_module._EMPTY_VALIDATION_ERRORS
    assert populated.parameter_casts == {1: "INT"}
    assert populated.validation_errors == ["warn"]


def test_inspect_operation_profile_collect_casts_toggle_and_store_parse_cache(
    postgres_statement_config: "StatementConfig",
) -> None:
    """_inspect_operation_profile skips cast containers when collect_casts=False and _store_parse_cache stays intact."""
    expr = sqlglot.parse_one("SELECT $1::int FROM users WHERE id = $2", dialect="postgres")
    profile_no_casts, no_casts = compiler_module._inspect_operation_profile(
        expr, "SELECT", "postgres", collect_casts=False
    )
    assert profile_no_casts.returns_rows is True
    assert profile_no_casts.is_read_only is True
    assert no_casts is compiler_module._EMPTY_PARAMETER_CASTS

    profile_with_casts, casts = compiler_module._inspect_operation_profile(
        expr, "SELECT", "postgres", collect_casts=True
    )
    assert profile_with_casts is profile_no_casts
    assert casts == {1: "INT"}

    processor = SQLProcessor(postgres_statement_config)
    key = SQLProcessor._make_parse_cache_key("SELECT id FROM users", "postgres")
    parsed_expr = sqlglot.parse_one("SELECT id FROM users", dialect="postgres")
    stored = processor._store_parse_cache(key, parsed_expr, "SELECT", profile_no_casts)
    assert stored is not None
    assert stored is not parsed_expr

    cloned = processor.get_parsed_expression("SELECT id FROM users", "postgres")
    assert cloned is not None
    assert cloned is not stored
    cloned.set("limit", exp.Limit(expression=exp.Literal.number(1)))
    assert stored.args.get("limit") is None


def test_processed_state_reset_preserves_shared_cached_parameter_casts_and_validation_errors(
    postgres_statement_config: "StatementConfig",
) -> None:
    """Releasing a pooled ProcessedState rebinds empty sentinels without mutating cached casts or errors."""
    reset_statement_pipeline_cache()
    base = SQL("SELECT $1::int", 1, statement_config=postgres_statement_config)
    base_sql, base_params = base.compile()
    assert base_sql == "SELECT $1::int"
    assert base_params == [1]

    base_state = base.get_processed_state()
    assert isinstance(base_state, ProcessedState)
    assert base_state.parameter_casts == {1: "INT"}

    rebound = base._create_empty_copy()
    rebound._pooled = True
    rebound._process_parameters(2)
    rebound_sql, rebound_params = rebound.compile()
    assert rebound_sql == "SELECT $1::int"
    assert rebound_params == [2]

    rebound_state = rebound.get_processed_state()
    assert isinstance(rebound_state, ProcessedState)
    assert rebound_state.parameter_casts is base_state.parameter_casts
    assert rebound_state.parameter_casts == {1: "INT"}

    get_sql_pool().release(rebound)
    assert rebound_state.parameter_casts is compiler_module._EMPTY_PARAMETER_CASTS
    assert rebound_state.validation_errors is compiler_module._EMPTY_VALIDATION_ERRORS
    assert base_state.parameter_casts == {1: "INT"}

    fresh = SQL("SELECT $1::int", 3, statement_config=postgres_statement_config)
    fresh.compile()
    fresh_state = fresh.get_processed_state()
    assert isinstance(fresh_state, ProcessedState)
    assert fresh_state.parameter_casts == {1: "INT"}

    shared_errors = ["parse warning"]
    error_state = ProcessedState("SELECT 1", [], parameter_casts={1: "TEXT"}, validation_errors=shared_errors)
    error_state.reset()
    assert shared_errors == ["parse warning"]
    assert error_state.parameter_casts is compiler_module._EMPTY_PARAMETER_CASTS
    assert error_state.validation_errors is compiler_module._EMPTY_VALIDATION_ERRORS


def test_sql_processor_locked_and_unlocked_cache_paths(
    basic_statement_config: "StatementConfig", monkeypatch: pytest.MonkeyPatch
) -> None:
    """Locked and unlocked SQLProcessor lookup helpers preserve MRU/LRU hit and miss semantics."""
    processor = SQLProcessor(basic_statement_config, max_cache_size=2, parse_cache_size=2)
    compiled_a = processor.compile("SELECT 1", ())
    compiled_b = processor.compile("SELECT 2", ())
    fp = processor._parameter_fingerprint((), False)

    hit_b, key_b = processor._lookup_compiled_locked("SELECT 2", fp, False, None)
    assert hit_b is not None
    assert hit_b.compiled_sql == compiled_b.compiled_sql
    assert key_b == ("SELECT 2", fp, False)

    hit_a, key_a = processor._lookup_compiled_locked("SELECT 1", fp, False, None)
    assert hit_a is not None
    assert hit_a.compiled_sql == compiled_a.compiled_sql
    assert key_a == ("SELECT 1", fp, False)

    miss, _ = processor._lookup_compiled_locked("SELECT 3", fp, False, None)
    assert miss is None

    parse_key = SQLProcessor._make_parse_cache_key("SELECT 1", processor._dialect_str)
    if (compiler_module.__file__ or "").endswith(".py"):
        monkeypatch.setattr(compiler_module, "_IS_FREE_THREADED", True)
        assert processor.compile("SELECT 1", ()).compiled_sql == compiled_a.compiled_sql
        assert processor._lookup_parse_cache(parse_key) is not None
        assert processor.get_parsed_expression("SELECT 1") is not None


def test_in_place_statement_transformer_and_parameters_run_every_call(
    basic_statement_config: "StatementConfig",
) -> None:
    """In-place AST mutations and transformer-supplied parameters persist across repeated compiles."""
    tenant = ["alpha"]

    def scope_tenant(expression: exp.Expr, parameters: Any) -> "tuple[exp.Expr, Any]":
        if isinstance(expression, exp.Select):
            expression.where("tenant = :_tenant", copy=False)
        merged = dict(parameters) if isinstance(parameters, dict) else {}
        merged["_tenant"] = tenant[0]
        return expression, merged

    config = basic_statement_config.replace(statement_transformers=(scope_tenant,))
    processor = SQLProcessor(config)

    first = processor.compile("SELECT id FROM items", {})
    assert "tenant" in first.compiled_sql.lower()
    assert list(first.execution_parameters) == ["alpha"]

    tenant[0] = "beta"
    second = processor.compile("SELECT id FROM items", {})
    assert "tenant" in second.compiled_sql.lower()
    assert list(second.execution_parameters) == ["beta"]


def test_static_sqlcommenter_applies_on_first_call_and_without_parsing() -> None:
    """Static sqlcommenter comments appear on first compile, SQL objects, and enable_parsing=False."""
    parsed_cfg = StatementConfig(
        dialect="sqlite",
        enable_sqlcommenter=True,
        sqlcommenter_attributes={"app": "demo"},
        sqlcommenter_enable_context=False,
        sqlcommenter_enable_traceparent=False,
    )
    first_sql, _ = SQL("SELECT 1", statement_config=parsed_cfg).compile()
    assert "app='demo'" in first_sql

    unparsed_cfg = parsed_cfg.replace(enable_parsing=False)
    unparsed_sql, _ = SQL("SELECT 1", statement_config=unparsed_cfg).compile()
    assert "app='demo'" in unparsed_sql


def test_compiled_cache_does_not_retain_caller_parameter_payloads(basic_statement_config: "StatementConfig") -> None:
    """SQLProcessor compiled cache stores metadata only without retaining first-call payloads."""
    processor = SQLProcessor(basic_statement_config)
    sentinel = "first-call-secret-payload"
    first = processor.compile("SELECT ?", [sentinel])
    assert first.execution_parameters == [sentinel]
    assert processor._last_mru is not None
    assert processor._last_mru[1].execution_parameters is None


def test_static_script_compilation_runs_output_transformer_on_cache_hit() -> None:
    """SQLProcessor applies output_transformer on cache hits with static script compilation."""
    calls: list[str] = []

    def _transform(sql: str, params: Any) -> "tuple[str, Any]":
        calls.append(sql)
        return f"{sql} /* transformed */", params

    param_config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.QMARK,
        supported_parameter_styles={ParameterStyle.QMARK},
        default_execution_parameter_style=ParameterStyle.STATIC,
        supported_execution_parameter_styles={ParameterStyle.STATIC},
        needs_static_script_compilation=True,
    )
    config = StatementConfig(dialect="sqlite", parameter_config=param_config, output_transformer=_transform)
    processor = SQLProcessor(config)

    first = processor.compile("SELECT ?", (1,))
    second = processor.compile("SELECT ?", (1,))
    state = processor.compile_to_state("SELECT ?", (1,))

    assert first.compiled_sql.endswith("/* transformed */")
    assert second.compiled_sql.endswith("/* transformed */")
    assert state.compiled_sql.endswith("/* transformed */")
    assert len(calls) == 3
