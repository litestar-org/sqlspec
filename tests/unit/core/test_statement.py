# pyright: reportAttributeAccessIssue=false
"""Unit tests for sqlspec.core.statement module.

This test module validates the SQL class and StatementConfig implementations.

Key Test Coverage:
1. SQL class single-pass processing - Verify SQL is parsed exactly once
2. Expression caching and reuse - Test that expressions are cached properly
3. Parameter integration - Test integration with the 2-phase parameter system
4. Operation type detection - Test detection of SELECT, INSERT, UPDATE, DELETE, etc.
5. Immutability guarantees - Ensure SQL objects are immutable
6. API compatibility - Ensure the same public API as the old architecture
7. Performance characteristics - Validate parse-once semantics
8. Edge cases - Complex queries, comments, string literals
"""

import copy
import importlib.util
import logging
import pickle
from dataclasses import dataclass
from functools import partial
from typing import Any, cast
from unittest.mock import MagicMock, patch

import pytest
from sqlglot import expressions as exp
from sqlglot.dialects.postgres import Postgres

import sqlspec.core._pipeline as pipeline_module
from sqlspec.core import (
    SQL,
    CompiledSQL,
    OperationProfile,
    OperationType,
    ParameterProfile,
    ParameterStyle,
    ParameterStyleConfig,
    ProcessedState,
    StatementConfig,
    get_default_config,
    get_default_parameter_config,
    get_pipeline_metrics,
    reset_pipeline_registry,
)
from sqlspec.core._pipeline import reset_statement_pipeline_cache
from sqlspec.core._pool import get_processed_state_pool, get_sql_pool
from sqlspec.core.filters import BeforeAfterFilter, InCollectionFilter, LimitOffsetFilter, OrderByFilter, SearchFilter
from sqlspec.core.hashing import hash_filters
from sqlspec.core.metrics import StackExecutionMetrics
from sqlspec.core.parameters import ParameterDeclaration, ParameterProcessor
from sqlspec.core.parameters._processor import structural_fingerprint, value_fingerprint
from sqlspec.core.result._base import SQLResult, StackResult
from sqlspec.core.splitter import (
    BigQueryDialectConfig,
    DuckDBDialectConfig,
    GenericDialectConfig,
    MySQLDialectConfig,
    SQLiteDialectConfig,
    split_sql_script,
)
from sqlspec.core.stack import StackOperation, StatementStack
from sqlspec.core.statement import SQL_SLOTS
from sqlspec.data_dictionary import ColumnMetadata, ForeignKeyMetadata, IndexMetadata, TableMetadata, VersionInfo
from sqlspec.exceptions import SQLParsingError, SQLSpecError
from sqlspec.typing import Empty
from sqlspec.utils.correlation import CorrelationExtractor
from tests.conftest import is_compiled, requires_interpreted, requires_patchable_internals

DEFAULT_PARAMETER_CONFIG = ParameterStyleConfig(
    default_parameter_style=ParameterStyle.QMARK, supported_parameter_styles={ParameterStyle.QMARK}
)
TEST_CONFIG = StatementConfig(parameter_config=DEFAULT_PARAMETER_CONFIG)


@pytest.mark.parametrize(
    "config_kwargs,expected_values",
    [
        (
            {"parameter_config": DEFAULT_PARAMETER_CONFIG},
            {"dialect": None, "enable_caching": True, "enable_parsing": True, "enable_validation": True},
        ),
        (
            {
                "parameter_config": DEFAULT_PARAMETER_CONFIG,
                "dialect": "sqlite",
                "enable_caching": False,
                "execution_mode": "COPY",
            },
            {"dialect": "sqlite", "enable_caching": False, "execution_mode": "COPY"},
        ),
    ],
    ids=["defaults", "custom"],
)
def test_statement_config_initialization(config_kwargs: "dict[str, Any]", expected_values: "dict[str, Any]") -> None:
    """Test StatementConfig initialization with different parameters."""
    config = StatementConfig(**config_kwargs)
    for attr, expected in expected_values.items():
        assert getattr(config, attr) == expected
    assert config.parameter_converter is not None
    assert config.parameter_validator is not None


def test_rebind_processor_is_reused_across_cache_rebinds() -> None:
    """Cache-hit parameter rebinds should reuse one no-cache processor instance."""
    reset_pipeline_registry()
    config = StatementConfig(
        parameter_config=ParameterStyleConfig(
            default_parameter_style=ParameterStyle.NAMED_COLON, supported_parameter_styles={ParameterStyle.NAMED_COLON}
        )
    )
    statement = SQL("SELECT :id", statement_config=config, id=1)
    statement.compile()
    assert statement._rebind_processor is None
    statement._compiled_from_cache = True
    statement.compile()
    processor = statement._rebind_processor
    assert processor is not None
    statement._compiled_from_cache = True
    statement.compile()
    assert statement._rebind_processor is processor


def test_rebind_processor_is_cleared_on_reset() -> None:
    """reset() clears the cached processor because reset also replaces the config."""
    statement = SQL("SELECT :id", id=1)
    statement._rebind_processor = ParameterProcessor(cache_max_size=0, validator_cache_max_size=0)
    statement.reset()
    assert statement._rebind_processor is None


def test_parse_order_item_is_owned_by_sql_and_order_by_still_compiles() -> None:
    """ORDER BY string parsing should work through the extracted helper."""
    order_expr = SQL._parse_order_item("name DESC", None, True)
    assert isinstance(order_expr, exp.Ordered)
    statement = SQL("SELECT id, name FROM users").order_by("name", "id DESC")
    (compiled_sql, _) = statement.compile()
    assert "ORDER BY" in compiled_sql.upper()
    assert "DESC" in compiled_sql.upper()


def test_statement_config_replace_immutable_update() -> None:
    """Test StatementConfig.replace() method for immutable updates."""
    original_config = StatementConfig(parameter_config=DEFAULT_PARAMETER_CONFIG, dialect="sqlite", enable_caching=True)
    updated_config = original_config.replace(dialect="postgres", enable_caching=False)
    assert original_config.dialect == "sqlite"
    assert original_config.enable_caching is True
    assert updated_config.dialect == "postgres"
    assert updated_config.enable_caching is False
    assert updated_config.parameter_config is original_config.parameter_config


def test_statement_config_replace_invalid_attribute() -> None:
    """Test StatementConfig.replace() with invalid attribute raises TypeError."""
    config = StatementConfig(parameter_config=DEFAULT_PARAMETER_CONFIG)
    with pytest.raises(TypeError, match="'invalid_attr' is not a field"):
        config.replace(invalid_attr="value")


@pytest.mark.parametrize("private_field", ["_fingerprint_cache", "_hash_cache", "_is_frozen"])
def test_statement_config_replace_rejects_private_fields(private_field: str) -> None:
    """Test StatementConfig.replace() rejects private cache fields."""
    config = StatementConfig(parameter_config=DEFAULT_PARAMETER_CONFIG)
    with pytest.raises(TypeError, match=f"{private_field!r} is not a field"):
        config.replace(**{private_field: "value"})


def test_statement_config_hash_equality() -> None:
    """Test StatementConfig hash and equality methods."""
    config1 = StatementConfig(parameter_config=DEFAULT_PARAMETER_CONFIG, dialect="sqlite")
    config2 = StatementConfig(parameter_config=DEFAULT_PARAMETER_CONFIG, dialect="sqlite")
    config3 = StatementConfig(parameter_config=DEFAULT_PARAMETER_CONFIG, dialect="postgres")
    assert config1.dialect == config2.dialect
    assert config1.enable_caching == config2.enable_caching
    assert config1.parameter_config == config2.parameter_config
    assert config1.dialect != config3.dialect
    hash1_a = hash(config1)
    hash1_b = hash(config1)
    assert hash1_a == hash1_b


def test_statement_config_driver_required_attributes() -> None:
    """Test that all attributes required by drivers are available."""
    config = StatementConfig(
        parameter_config=DEFAULT_PARAMETER_CONFIG,
        dialect="postgres",
        execution_mode="COPY",
        execution_args={"format": "csv"},
    )
    assert hasattr(config, "dialect")
    assert hasattr(config, "parameter_config")
    assert hasattr(config, "execution_mode")
    assert hasattr(config, "execution_args")
    assert hasattr(config, "enable_caching")
    assert hasattr(config.parameter_config, "default_parameter_style")
    assert hasattr(config.parameter_config, "supported_parameter_styles")
    assert hasattr(config.parameter_config, "type_coercion_map")
    assert hasattr(config.parameter_config, "output_transformer")
    assert isinstance(hash(config.parameter_config), int)


def test_processed_state_initialization() -> None:
    """Test ProcessedState initialization with all parameters."""
    compiled_sql = "SELECT * FROM users WHERE id = ?"
    execution_params = [1]
    operation_type: OperationType = "SELECT"
    state = ProcessedState(
        compiled_sql=compiled_sql, execution_parameters=execution_params, operation_type=operation_type, is_many=False
    )
    assert state.compiled_sql == compiled_sql
    assert state.execution_parameters == execution_params
    assert state.operation_type == operation_type
    assert state.validation_errors == []
    assert state.is_many is False


def test_processed_state_hash_equality() -> None:
    """Test ProcessedState hash and equality."""
    state1 = ProcessedState("SELECT * FROM users", [], operation_type="SELECT")
    state2 = ProcessedState("SELECT * FROM users", [], operation_type="SELECT")
    state3 = ProcessedState("SELECT * FROM orders", [], operation_type="SELECT")
    assert hash(state1) == hash(state2)
    assert hash(state1) != hash(state3)


def test_processed_state_reset_clears_state() -> None:
    """ProcessedState.reset() should clear mutable data for reuse."""
    state = ProcessedState(
        compiled_sql="SELECT * FROM users WHERE id = ?",
        execution_parameters=[1],
        parsed_expression=exp.select("*").from_("users"),
        operation_type="SELECT",
        input_named_parameters=("id",),
        applied_wrap_types=True,
        filter_hash=123,
        parameter_fingerprint="fingerprint",
        parameter_casts={0: "int"},
        validation_errors=["err"],
        parameter_profile=ParameterProfile.empty(),
        operation_profile=OperationProfile.empty(),
        is_many=True,
    )
    casts_ref = state.parameter_casts
    errors_ref = state.validation_errors
    state.reset()
    assert state.compiled_sql == ""
    assert state.execution_parameters == []
    assert state.parsed_expression is None
    assert state.operation_type == "COMMAND"
    assert state.input_named_parameters == ()
    assert state.applied_wrap_types is False
    assert state.filter_hash == 0
    assert state.parameter_fingerprint is None
    assert state.parameter_casts is not casts_ref
    assert state.parameter_casts == {}
    assert casts_ref == {0: "int"}
    assert state.validation_errors is not errors_ref
    assert state.validation_errors == []
    assert errors_ref == ["err"]
    assert state.parameter_profile.is_empty()
    assert state.operation_profile.returns_rows is False


def test_sql_builder_reuses_processed_state_expression_after_compile() -> None:
    stmt = SQL("SELECT * FROM users")
    stmt.compile()
    with patch("sqlspec.core.statement.sqlglot.parse_one") as parse_one:
        builder = stmt.builder()
    parse_one.assert_not_called()
    assert builder.build().sql.upper().startswith("SELECT")


def test_sql_where_preserves_generated_parameter_counters() -> None:
    stmt = SQL("SELECT * FROM users").where_eq("id", 1)
    filtered = stmt.where("active = TRUE")
    assert filtered._sql_param_counters == stmt._sql_param_counters


def test_sql_order_by_preserves_generated_parameter_counters() -> None:
    stmt = SQL("SELECT * FROM users").where_eq("id", 1)
    ordered = stmt.order_by("name")
    assert ordered._sql_param_counters == stmt._sql_param_counters


def test_processed_state_pool_resets_on_release() -> None:
    """ProcessedState pool should reset state before reuse."""
    pool = get_processed_state_pool()
    state = pool.acquire()
    state.compiled_sql = "SELECT 1"
    state.execution_parameters = [1]
    state.operation_type = "SELECT"
    state.parameter_casts = {0: "v"}
    state.validation_errors = ["err"]
    pool.release(state)
    reused = pool.acquire()
    assert reused.compiled_sql == ""
    assert reused.execution_parameters == []
    assert reused.operation_type == "COMMAND"
    assert reused.parameter_casts == {}
    assert reused.validation_errors == []
    assert state.is_many is False


def test_sql_reset_clears_state() -> None:
    """SQL.reset() should clear mutable state and drop references."""
    config = StatementConfig(dialect="sqlite")
    expression = exp.select("*").from_("users")
    stmt = SQL(expression, LimitOffsetFilter(1, 0), statement_config=config, is_many=True, is_script=True, user_id=1)
    stmt._compiled_from_cache = True
    stmt._hash = 123
    stmt._next_parameter_name("user_id")
    stmt._processed_state = ProcessedState("SELECT 1", [1], operation_type="SELECT")
    filters_ref = stmt._filters
    named_ref = stmt._named_parameters
    positional_ref = stmt._positional_parameters
    counters_ref = stmt._sql_param_counters
    stmt.reset()
    assert stmt._compiled_from_cache is False
    assert stmt.is_processed is False
    assert stmt._hash is None
    assert stmt._filters is filters_ref
    assert stmt._filters == []
    assert stmt._named_parameters is named_ref
    assert stmt._named_parameters == {}
    assert stmt._positional_parameters is positional_ref
    assert stmt._positional_parameters == []
    assert stmt._sql_param_counters is counters_ref
    assert stmt._sql_param_counters == {}
    assert stmt._original_parameters == ()
    assert stmt._raw_sql == ""
    assert stmt._raw_expression is None
    assert stmt._is_many is False
    assert stmt._is_script is False
    assert stmt._statement_config is get_default_config()
    assert stmt._dialect is None


def test_sql_pooled_flag_defaults_false() -> None:
    """SQL should default to non-pooled state."""
    stmt = SQL("SELECT 1")
    assert stmt._pooled is False


def test_sql_copy_uses_pool_for_parameter_only_change() -> None:
    """Parameter-only copy should use pooled SQL object."""
    stmt = SQL("SELECT * FROM users WHERE id = ?", 1)
    copied = stmt.copy(parameters=(2,))
    assert copied._pooled is True


def test_sql_initialization_with_string() -> None:
    """Test SQL initialization with string input."""
    sql_str = "SELECT * FROM users"
    stmt = SQL(sql_str)
    assert stmt._raw_sql == sql_str
    assert stmt._processed_state is Empty
    assert stmt.statement_config is not None
    assert isinstance(stmt.statement_config, StatementConfig)


def test_sql_initialization_with_parameters() -> None:
    """Test SQL initialization with parameters."""
    sql_str = "SELECT * FROM users WHERE id = :id"
    parameters: dict[str, Any] = {"id": 1}
    stmt = SQL(sql_str, **parameters)
    assert stmt._raw_sql == sql_str
    assert stmt._named_parameters == parameters
    assert stmt._positional_parameters == []


def test_sql_initialization_with_positional_parameters() -> None:
    """Test SQL initialization with positional parameters."""
    sql_str = "SELECT * FROM users WHERE id = ?"
    stmt = SQL(sql_str, 1, "john")
    assert stmt._raw_sql == sql_str
    assert stmt._positional_parameters == [1, "john"]
    assert stmt._named_parameters == {}


def test_sql_initialization_with_expression() -> None:
    """Test SQL initialization with sqlglot expression."""
    expr = exp.select("*").from_("users")
    stmt = SQL(expr)
    assert stmt._raw_sql == ""
    assert stmt._raw_expression is expr


def test_lazy_raw_sql_property_materializes_once() -> None:
    """Accessing raw_sql materializes a deferred expression once."""
    expr = exp.select("*").from_("users")
    stmt = SQL(expr)
    raw_sql = stmt.raw_sql
    assert "SELECT" in raw_sql
    assert "users" in raw_sql
    assert stmt._raw_sql == raw_sql
    assert stmt.raw_sql == raw_sql


@requires_interpreted
def test_lazy_raw_sql_chain_defers_expression_serialization() -> None:
    """Chained expression modifiers defer SQL serialization until raw_sql access."""
    expr = exp.select("*").from_("users")
    sql_call_count = 0
    original_sql = exp.Expression.sql

    def tracking_sql(self: "exp.Expression", *args: Any, **kwargs: Any) -> str:
        nonlocal sql_call_count
        sql_call_count += 1
        return original_sql(self, *args, **kwargs)

    with patch.object(exp.Expression, "sql", tracking_sql):
        stmt = SQL(expr).where_eq("id", 1).limit(10).offset(5)
        assert sql_call_count == 0
        materialized = stmt.raw_sql
        assert sql_call_count == 1
        assert "LIMIT" in materialized
        assert "OFFSET" in materialized
        assert stmt.raw_sql == materialized
        assert sql_call_count == 1


def test_lazy_raw_sql_compile_materializes_deferred_expression() -> None:
    """compile() materializes deferred raw SQL before entering the pipeline."""
    expr = exp.select("id", "name").from_("products").where("active = 1")
    stmt = SQL(expr)
    (compiled_sql, params) = stmt.compile()
    assert "SELECT" in compiled_sql
    assert "products" in compiled_sql
    assert params == []


def test_lazy_raw_sql_pickle_and_deepcopy_roundtrip() -> None:
    """Deferred SQL objects materialize correctly for pickle and deepcopy."""
    stmt = SQL(exp.select("*").from_("items").where("price > 0"))
    restored = pickle.loads(pickle.dumps(stmt))
    copied = copy.deepcopy(stmt)
    assert restored.raw_sql == stmt.raw_sql
    assert copied.raw_sql == stmt.raw_sql
    assert "items" in restored.raw_sql


def test_lazy_raw_sql_repr_hash_and_equality_materialize_consistently() -> None:
    """repr, hash, and equality use materialized raw SQL for deferred expressions."""
    stmt1 = SQL(exp.select("*").from_("users").where("active = 1"))
    stmt2 = SQL(exp.select("*").from_("users").where("active = 1"))
    assert stmt1 == stmt2
    assert hash(stmt1) == hash(stmt2)
    assert "users" in repr(stmt1)


def test_sql_initialization_with_custom_config() -> None:
    """Test SQL initialization with custom config."""
    config = StatementConfig(parameter_config=DEFAULT_PARAMETER_CONFIG, dialect="sqlite")
    stmt = SQL("SELECT * FROM users", statement_config=config)
    assert stmt.statement_config is config
    assert stmt.statement_config.dialect == "sqlite"


@pytest.mark.parametrize(
    ("dialect", "expected"), [("postgres", "postgres"), (Postgres, "postgres"), (Postgres(), "postgres"), (None, None)]
)
def test_sql_normalizes_postgres_dialect_inputs(dialect, expected) -> None:
    """StatementConfig.dialect should accept sqlglot dialect names, classes, and instances."""
    stmt = SQL("SELECT 1", statement_config=StatementConfig(dialect=dialect))

    assert stmt.dialect == expected


def test_sql_initialization_from_sql_object() -> None:
    """Test SQL initialization from existing SQL object."""
    original = SQL("SELECT * FROM users", id=1)
    copy_stmt = SQL(original)
    assert copy_stmt._raw_sql == original._raw_sql
    assert copy_stmt._named_parameters == original._named_parameters
    assert copy_stmt._is_many == original._is_many


def test_sql_auto_detect_many_from_parameters() -> None:
    """Test SQL auto-detection of is_many from parameter structure."""
    stmt1 = SQL("SELECT * FROM users WHERE id IN (?)", [1, 2, 3])
    assert stmt1._is_many is False
    stmt2 = SQL("INSERT INTO users (id, name) VALUES (?, ?)", [(1, "john"), (2, "jane")])
    assert stmt2._is_many is True
    stmt3 = SQL("SELECT * FROM users WHERE id = ?", [(1,), (2,)], is_many=False)
    assert stmt3._is_many is False


def test_sql_lazy_processing_not_triggered_initially() -> None:
    """Test SQL processing is done lazily - not triggered on initialization."""
    stmt = SQL("SELECT * FROM users")
    assert stmt._processed_state is Empty


@requires_interpreted
def test_raw_sql_access_does_not_trigger_processing() -> None:
    """Test accessing raw_sql returns raw SQL without processing."""
    stmt = SQL("SELECT * FROM users")
    with patch("sqlspec.core._pipeline.compile_with_pipeline") as mock_compile:
        mock_compiled = CompiledSQL(
            compiled_sql="SELECT * FROM users",
            execution_parameters=[],
            operation_type="SELECT",
            expression=exp.select("*").from_("users"),
        )
        mock_compile.return_value = mock_compiled
        sql_result = stmt.raw_sql
        mock_compile.assert_not_called()
        assert sql_result == "SELECT * FROM users"
        assert stmt._processed_state is Empty
        (compiled_sql, params) = stmt.compile()
        mock_compile.assert_called_once_with(
            stmt._statement_config,
            stmt._raw_sql,
            [],
            is_many=False,
            expression=None,
            param_fingerprint=structural_fingerprint([], is_many=False),
        )
        assert compiled_sql == "SELECT * FROM users"
        assert params == []


@requires_interpreted
def test_sql_compilation_uses_raw_expression() -> None:
    """Ensure raw expressions are reused when provided."""
    expression = exp.select("*").from_("users")
    stmt = SQL(expression)
    with patch("sqlspec.core._pipeline.compile_with_pipeline") as mock_compile:
        mock_compiled = CompiledSQL(
            compiled_sql="SELECT * FROM users", execution_parameters=[], operation_type="SELECT", expression=expression
        )
        mock_compile.return_value = mock_compiled
        (compiled_sql, params) = stmt.compile()
        mock_compile.assert_called_once_with(
            stmt._statement_config,
            stmt._raw_sql,
            [],
            is_many=False,
            expression=expression,
            param_fingerprint=structural_fingerprint([], is_many=False),
        )
        assert compiled_sql == "SELECT * FROM users"
        assert params == []


@requires_interpreted
def test_sql_single_pass_processing_triggered_by_parameters_property() -> None:
    """Test accessing .parameters property returns original parameters."""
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
        mock_compile.assert_not_called()
        assert params == [1]
        assert stmt._processed_state is Empty


@requires_interpreted
def test_sql_single_pass_processing_triggered_by_operation_type_property() -> None:
    """Test accessing .operation_type property returns COMMAND without processing."""
    stmt = SQL("INSERT INTO users (name) VALUES ('john')")
    with patch("sqlspec.core._pipeline.compile_with_pipeline") as mock_compile:
        mock_compiled = CompiledSQL(
            compiled_sql="INSERT INTO users (name) VALUES ('john')",
            execution_parameters={},
            operation_type="INSERT",
            expression=MagicMock(),
        )
        mock_compile.return_value = mock_compiled
        op_type = stmt.operation_type
        mock_compile.assert_not_called()
        assert op_type == "COMMAND"
        assert stmt._processed_state is Empty


@requires_interpreted
def test_sql_processing_fallback_on_error() -> None:
    """Test SQL processing fallback when SQLProcessor fails."""
    stmt = SQL("INVALID SQL SYNTAX")
    with patch("sqlspec.core._pipeline.compile_with_pipeline") as mock_compile:
        mock_compile.side_effect = Exception("Processing failed")
        sql_result = stmt.raw_sql
        assert sql_result == "INVALID SQL SYNTAX"
        assert stmt._processed_state is Empty
        (compiled_sql, params) = stmt.compile()
        assert compiled_sql == "INVALID SQL SYNTAX"
        assert params == []
        assert stmt.operation_type == "COMMAND"
        assert stmt._processed_state is not Empty


@requires_interpreted
def test_sql_expression_caching_enabled() -> None:
    """Test SQL expression caching when enabled."""
    config = StatementConfig(parameter_config=DEFAULT_PARAMETER_CONFIG, enable_caching=True)
    stmt = SQL("SELECT * FROM users", statement_config=config)
    with patch("sqlspec.core._pipeline.compile_with_pipeline") as mock_compile:
        expr = exp.select("*").from_("users")
        mock_compiled = CompiledSQL(
            compiled_sql="SELECT * FROM users", execution_parameters={}, operation_type="SELECT", expression=expr
        )
        mock_compile.return_value = mock_compiled
        assert stmt.expression is None
        stmt.compile()
        expr1 = stmt.expression
        expr2 = stmt.expression
        assert expr1 is expr2
        assert mock_compile.call_count == 1


@requires_interpreted
def test_sql_expression_caching_disabled() -> None:
    """Test SQL expression behavior when caching is disabled."""
    config = StatementConfig(parameter_config=DEFAULT_PARAMETER_CONFIG, enable_caching=False)
    stmt = SQL("SELECT * FROM users", statement_config=config)
    with patch("sqlspec.core._pipeline.compile_with_pipeline") as mock_compile:
        expr = exp.select("*").from_("users")
        mock_compiled = CompiledSQL(
            compiled_sql="SELECT * FROM users", execution_parameters={}, operation_type="SELECT", expression=expr
        )
        mock_compile.return_value = mock_compiled
        expr1 = stmt.expression
        expr2 = stmt.expression
        assert expr1 is expr2


def test_sql_parameter_processing_named_parameters() -> None:
    """Test SQL parameter processing with named parameters."""
    stmt = SQL("SELECT * FROM users WHERE id = :id AND name = :name", id=1, name="john")
    assert stmt._named_parameters == {"id": 1, "name": "john"}
    assert stmt._positional_parameters == []


def test_sql_parameter_processing_positional_parameters() -> None:
    """Test SQL parameter processing with positional parameters."""
    stmt = SQL("SELECT * FROM users WHERE id = ? AND name = ?", 1, "john")
    assert stmt._positional_parameters == [1, "john"]
    assert stmt._named_parameters == {}


def test_sql_parameter_processing_mixed_args_kwargs() -> None:
    """Test SQL parameter processing with mixed args and kwargs."""
    stmt = SQL("SELECT * FROM users WHERE id = ? AND name = :name", 1, name="john")
    assert stmt._positional_parameters == [1]
    assert stmt._named_parameters == {"name": "john"}


def test_sql_parameter_processing_dict_parameter() -> None:
    """Test SQL parameter processing with dict parameter."""
    params = {"id": 1, "name": "john"}
    stmt = SQL("SELECT * FROM users WHERE id = :id AND name = :name", params)
    assert stmt._named_parameters == params
    assert stmt._positional_parameters == []


def test_sql_parameter_processing_list_parameter() -> None:
    """Test SQL parameter processing with list parameter."""
    params = [1, "john"]
    stmt = SQL("SELECT * FROM users WHERE id = ? AND name = ?", params)
    assert stmt._positional_parameters == params
    assert stmt._named_parameters == {}


def test_sql_parameter_processing_execute_many_detection() -> None:
    """Test SQL parameter processing detects execute_many scenarios."""
    params = [(1, "john"), (2, "jane")]
    stmt = SQL("INSERT INTO users (id, name) VALUES (?, ?)", params)
    assert stmt._is_many is True
    assert stmt._positional_parameters == params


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


def test_sql_repr_format() -> None:
    """Test SQL __repr__ provides useful debugging information."""
    stmt1 = SQL("SELECT * FROM users")
    repr1 = repr(stmt1)
    assert "SQL(" in repr1
    assert "SELECT * FROM users" in repr1
    stmt2 = SQL("SELECT * FROM users WHERE id = ?", 1)
    repr2 = repr(stmt2)
    assert "params=[1]" in repr2
    stmt3 = SQL("SELECT * FROM users WHERE id = :id", id=1)
    repr3 = repr(stmt3)
    assert "named_params={'id': 1}" in repr3
    stmt4 = SQL("SELECT * FROM users", is_many=True)
    stmt4_script = stmt4.as_script()
    repr4 = repr(stmt4_script)
    assert "is_script" in repr4


def test_get_default_config() -> None:
    """Test get_default_config() returns valid StatementConfig."""
    config = get_default_config()
    assert isinstance(config, StatementConfig)
    assert config.enable_parsing is True
    assert config.enable_validation is True
    assert config.enable_caching is True
    assert config.parameter_config is not None


def test_get_default_parameter_config() -> None:
    """Test get_default_parameter_config() returns valid ParameterStyleConfig."""
    param_config = get_default_parameter_config()
    assert isinstance(param_config, ParameterStyleConfig)
    assert param_config.default_parameter_style == ParameterStyle.QMARK
    assert ParameterStyle.QMARK in param_config.supported_parameter_styles


@pytest.fixture
def sample_sqls() -> "list[str]":
    """Sample SQL statements for performance testing."""
    return [
        "SELECT * FROM users",
        "SELECT * FROM users WHERE id = ?",
        "INSERT INTO users (name, email) VALUES (?, ?)",
        "UPDATE users SET name = ? WHERE id = ?",
        "DELETE FROM users WHERE id = ?",
        "SELECT u.*, o.* FROM users u JOIN orders o ON u.id = o.user_id",
        "WITH cte AS (SELECT * FROM users WHERE active = 1) SELECT * FROM cte",
    ]


def test_sql_consistent_behavior_across_multiple_instances(sample_sqls: "list[str]") -> None:
    """Test SQL behavior is consistent across multiple instances."""
    statements = [SQL(sql) for sql in sample_sqls]
    assert len(statements) == len(sample_sqls)
    for stmt in statements:
        assert stmt._processed_state is Empty
        assert isinstance(stmt.statement_config, StatementConfig)
        assert stmt._hash is None


def test_sql_immutable_after_creation() -> None:
    """Test SQL objects are effectively immutable after creation."""
    stmt = SQL("SELECT * FROM users WHERE id = ?", 1)
    original_raw_sql = stmt._raw_sql
    original_params = stmt._positional_parameters
    original_config = stmt.statement_config
    _ = stmt.raw_sql
    _ = stmt.operation_type
    assert stmt._raw_sql is original_raw_sql
    assert stmt._positional_parameters is original_params
    assert stmt.statement_config is original_config


@requires_interpreted
def test_sql_processing_state_stability() -> None:
    """Test SQL processing state remains stable after first access."""
    stmt = SQL("SELECT * FROM users")
    with patch("sqlspec.core._pipeline.compile_with_pipeline") as mock_compile:
        mock_compiled = CompiledSQL(
            compiled_sql="SELECT * FROM users",
            execution_parameters={},
            operation_type="SELECT",
            expression=exp.select("*").from_("users"),
        )
        mock_compile.return_value = mock_compiled
        _ = stmt.raw_sql
        first_state = stmt._processed_state
        _ = stmt.operation_type
        _ = stmt.expression
        assert stmt._processed_state is first_state


def test_processed_state_parameter_profile_exposed() -> None:
    """Processed state exposes parameter metadata for downstream adapters."""
    sql_instance = SQL("SELECT :id::int", {"id": 7})
    sql_instance.compile()
    processed_state = sql_instance.get_processed_state()
    profile = processed_state.parameter_profile
    assert profile.total_count == 1
    assert profile.styles == (ParameterStyle.QMARK.value,)
    assert profile.placeholder_count("?") == 1


@pytest.mark.skipif(is_compiled(), reason="module globals cannot be patched on a mypyc-compiled module")
def test_shared_pipeline_metrics_respects_debug_flag() -> None:
    """Shared pipeline metrics emit data only when debug flag is enabled."""
    with patch.object(pipeline_module, "_RECORD_PIPELINE_METRICS", True):
        reset_pipeline_registry()
        SQL("SELECT 1").compile()
        SQL("SELECT 1").compile()
        metrics = get_pipeline_metrics()
        total_hits = sum(entry.get("hits", 0) for entry in metrics)
        assert total_hits >= 1
    reset_pipeline_registry()


def test_sql_builder_from_named_parameters() -> None:
    """SQL.builder returns a builder seeded with named parameters."""
    stmt = SQL("SELECT * FROM users WHERE id = :id", id=1)
    builder = stmt.builder()
    built_query = builder.build()
    assert built_query.parameters == {"id": 1}
    assert ":id" in built_query.sql


def test_sql_builder_from_positional_parameters() -> None:
    """SQL.builder normalizes positional parameters to named placeholders."""
    stmt = SQL("SELECT * FROM users WHERE id = ?", 42)
    builder = stmt.builder()
    built_query = builder.build()
    assert built_query.parameters == {"param_0": 42}
    assert ":param_0" in built_query.sql


def test_sql_builder_handles_cte_statement() -> None:
    """SQL.builder preserves WITH clauses."""
    stmt = SQL("WITH cte AS (SELECT 1) SELECT * FROM cte")
    builder = stmt.builder()
    built_query = builder.build()
    assert "WITH" in built_query.sql.upper()


def test_sql_builder_handles_ddl_statement() -> None:
    """SQL.builder returns a builder for DDL statements."""
    stmt = SQL("CREATE TABLE test_table (id INT)")
    builder = stmt.builder()
    built_query = builder.build()
    assert "CREATE TABLE" in built_query.sql.upper()


def test_select_only_with_prune_columns_select_only_basic() -> None:
    """Test basic select_only without pruning."""
    stmt = SQL("SELECT * FROM users WHERE active = 1")
    narrow = stmt.select_only("id", "name", "email")
    (compiled_sql, _) = narrow.compile()
    assert "id" in compiled_sql
    assert "name" in compiled_sql
    assert "email" in compiled_sql


def test_select_only_with_prune_columns_select_only_with_prune_columns_explicit() -> None:
    """Test select_only with explicit prune_columns=True."""
    stmt = SQL("SELECT * FROM (SELECT id, name, email, created_at FROM users) AS u")
    narrow = stmt.select_only("id", "name", prune_columns=True)
    (compiled_sql, _) = narrow.compile()
    assert "id" in compiled_sql
    assert "name" in compiled_sql


def test_select_only_with_prune_columns_select_only_respects_config_enable_column_pruning() -> None:
    """Test that select_only respects config.enable_column_pruning."""
    config = StatementConfig(parameter_config=DEFAULT_PARAMETER_CONFIG, enable_column_pruning=True)
    stmt = SQL("SELECT * FROM (SELECT id, name, email FROM users) AS u", statement_config=config)
    narrow = stmt.select_only("id", "name")
    (compiled_sql, _) = narrow.compile()
    assert "id" in compiled_sql
    assert "name" in compiled_sql


def test_select_only_with_prune_columns_select_only_override_config_with_explicit_false() -> None:
    """Test that explicit prune_columns=False overrides config."""
    config = StatementConfig(parameter_config=DEFAULT_PARAMETER_CONFIG, enable_column_pruning=True)
    stmt = SQL("SELECT * FROM (SELECT id, name, email FROM users) AS u", statement_config=config)
    narrow = stmt.select_only("id", "name", prune_columns=False)
    (compiled_sql, _) = narrow.compile()
    assert "id" in compiled_sql
    assert "name" in compiled_sql


def test_select_only_with_prune_columns_select_only_with_cte_and_pruning() -> None:
    """Test select_only with CTE and column pruning."""
    stmt = SQL("WITH base AS (SELECT id, name, email, status FROM users) SELECT * FROM base WHERE status = 'active'")
    narrow = stmt.select_only("id", "name", prune_columns=True)
    (compiled_sql, _) = narrow.compile()
    assert "WITH" in compiled_sql.upper()
    assert "id" in compiled_sql
    assert "name" in compiled_sql


def test_select_only_with_prune_columns_select_only_empty_columns() -> None:
    """Test select_only with no columns returns self."""
    stmt = SQL("SELECT * FROM users")
    result = stmt.select_only()
    assert result is stmt


def test_select_only_with_prune_columns_statement_config_enable_column_pruning_default() -> None:
    """Test StatementConfig has enable_column_pruning=False by default."""
    config = StatementConfig(parameter_config=DEFAULT_PARAMETER_CONFIG)
    assert config.enable_column_pruning is False


def test_select_only_with_prune_columns_statement_config_replace_enable_column_pruning() -> None:
    """Test StatementConfig.replace() works with enable_column_pruning."""
    config = StatementConfig(parameter_config=DEFAULT_PARAMETER_CONFIG, enable_column_pruning=False)
    updated = config.replace(enable_column_pruning=True)
    assert config.enable_column_pruning is False
    assert updated.enable_column_pruning is True


def test_select_only_with_prune_columns_statement_config_hash_includes_column_pruning() -> None:
    """Test StatementConfig hash changes with enable_column_pruning."""
    config1 = StatementConfig(parameter_config=DEFAULT_PARAMETER_CONFIG, enable_column_pruning=False)
    config2 = StatementConfig(parameter_config=DEFAULT_PARAMETER_CONFIG, enable_column_pruning=True)
    assert hash(config1) != hash(config2)


def test_select_only_with_prune_columns_statement_config_eq_includes_column_pruning() -> None:
    """Test StatementConfig equality includes enable_column_pruning."""
    config1 = StatementConfig(parameter_config=DEFAULT_PARAMETER_CONFIG, enable_column_pruning=False)
    config2 = StatementConfig(parameter_config=DEFAULT_PARAMETER_CONFIG, enable_column_pruning=True)
    config3 = StatementConfig(parameter_config=DEFAULT_PARAMETER_CONFIG, enable_column_pruning=False)
    assert config1 != config2
    assert config1 == config3


@pytest.fixture(autouse=True)
def fingerprint_call_count_reset_pipeline() -> None:
    reset_statement_pipeline_cache()


def _make_config(*, needs_static_script_compilation: bool = False) -> StatementConfig:
    return StatementConfig(
        parameter_config=ParameterStyleConfig(
            default_parameter_style=ParameterStyle.NAMED_COLON,
            supported_parameter_styles={ParameterStyle.NAMED_COLON},
            default_execution_parameter_style=ParameterStyle.NAMED_COLON,
            supported_execution_parameter_styles={ParameterStyle.NAMED_COLON},
            needs_static_script_compilation=needs_static_script_compilation,
        )
    )


@requires_patchable_internals
def test_fingerprint_call_count_structural_fingerprint_called_once_per_fresh_compile() -> None:
    config = _make_config()
    statement = SQL("SELECT * FROM users WHERE id = :id", statement_config=config, id=1)
    call_count = 0

    def counting_fingerprint(parameters: Any, is_many: bool = False) -> Any:
        nonlocal call_count
        call_count += 1
        return structural_fingerprint(parameters, is_many=is_many)

    with patch("sqlspec.core.statement.structural_fingerprint", side_effect=counting_fingerprint):
        with patch("sqlspec.core.compiler.structural_fingerprint", side_effect=counting_fingerprint):
            statement.compile()
    assert call_count == 1


def test_fingerprint_call_count_static_script_path_skips_fingerprinting_embedded_parameters() -> None:
    config = _make_config(needs_static_script_compilation=True)
    statement = SQL("SELECT :id", statement_config=config, id=1)
    value_fingerprint_calls = 0

    def counting_value_fingerprint(parameters: Any) -> Any:
        nonlocal value_fingerprint_calls
        value_fingerprint_calls += 1
        return value_fingerprint(parameters)

    with patch("sqlspec.core.compiler.value_fingerprint", side_effect=counting_value_fingerprint):
        statement.compile()
    assert value_fingerprint_calls == 0


def test_native_layout_wave3_stack_and_correlation_classes_keep_normal_runtime_behavior() -> None:
    """@mypyc_attr must not change interpreted construction or isinstance behavior."""
    operation = StackOperation("execute", "SELECT 1")
    stack = StatementStack().push_execute("SELECT 1")
    metrics = StackExecutionMetrics("sqlite", 1, continue_on_error=False, native_pipeline=False, forced_disable=False)
    extractor = CorrelationExtractor(primary_header="x-request-id", auto_trace_headers=False)
    result = StackResult(SQLResult(statement=SQL("SELECT 1"), data=[{"x": 1}], rows_affected=1))
    assert isinstance(operation, StackOperation)
    assert isinstance(stack, StatementStack)
    assert isinstance(metrics, StackExecutionMetrics)
    assert isinstance(extractor, CorrelationExtractor)
    assert isinstance(result, StackResult)
    assert result.rows_affected == 1
    assert extractor.extract(lambda header: "abc" if header == "x-request-id" else None) == "abc"


def test_native_layout_wave3_internal_splitter_dialects_remain_instantiable_after_final() -> None:
    """Internal dialect configs are still usable after adding @final."""
    configs = (
        GenericDialectConfig(),
        MySQLDialectConfig(),
        SQLiteDialectConfig(),
        DuckDBDialectConfig(),
        BigQueryDialectConfig(),
    )
    assert [config.name for config in configs] == ["generic", "mysql", "sqlite", "duckdb", "bigquery"]
    assert split_sql_script("SELECT 1; SELECT 2;", dialect="mysql", strip_trailing_terminator=True) == [
        "SELECT 1",
        "SELECT 2",
    ]


def test_native_layout_wave3_result_io_module_is_inlined() -> None:
    """The result conversion helper module should no longer exist as a call boundary."""
    assert importlib.util.find_spec("sqlspec.core.result._io") is None


def test_value_objects_metadata_typed_dicts_share_data_dictionary_module() -> None:
    assert ColumnMetadata.__module__ == "sqlspec.data_dictionary._types"
    assert IndexMetadata.__module__ == "sqlspec.data_dictionary._types"
    assert TableMetadata.__module__ == "sqlspec.data_dictionary._types"


def test_value_objects_foreign_key_metadata_equality_hash_and_pickle() -> None:
    metadata = ForeignKeyMetadata(
        table_name="orders",
        column_name="customer_id",
        referenced_table="customers",
        referenced_column="id",
        constraint_name="fk_orders_customers",
        schema="public",
        referenced_schema="public",
    )
    restored = pickle.loads(pickle.dumps(metadata))
    assert restored == metadata
    assert hash(restored) == hash(metadata)


def test_value_objects_version_info_comparison_hash_and_pickle() -> None:
    version = VersionInfo(16, 1, 2)
    restored = pickle.loads(pickle.dumps(version))
    assert restored == version
    assert version > VersionInfo(15)
    assert version >= VersionInfo(16, 1, 2)
    assert hash(restored) == hash(version)


@pytest.mark.parametrize("raw", ["", "   ", "-- c", "SELEC foo bar (", "select 1 from", ")"])
def test_modifier_on_unparseable_sql_raises_sql_parsing_error(raw: str) -> None:
    from sqlspec.exceptions import SQLParsingError

    with pytest.raises(SQLParsingError):
        SQL(raw).limit(1)


def test_modifier_after_reset_raises_sql_parsing_error() -> None:
    from sqlspec.exceptions import SQLParsingError

    statement = SQL("SELECT 1")
    statement.reset()
    with pytest.raises(SQLParsingError):
        statement.limit(1)


def test_filter_on_unparsed_statement_wraps_with_projection() -> None:
    statement = SQL("SELECT 1 AS v", statement_config=StatementConfig(enable_parsing=False)).limit(1)
    assert statement.raw_sql.startswith("SELECT * FROM (SELECT 1 AS v) AS filtered")


@pytest.mark.parametrize(
    ("text", "values", "named", "expected"),
    [
        ("SELECT ? AS a, :x AS b", (7,), {"x": 8}, (7, 8)),
        ("SELECT $1 AS a, $2 AS b, $1 AS c, :x AS d", (7, 8), {"x": 9}, (7, 8, 7, 9)),
        ("SELECT %s AS a, %s AS b, :x AS c", (7, 8), {"x": 9}, (7, 8, 9)),
        ("SELECT ? AS a, :param_0 AS b", (7,), {"param_0": 8}, (7, 8)),
        ("SELECT :a AS a, :a AS b, :x AS c", (7,), {"x": 8}, (7, 7, 8)),
    ],
)
def test_compile_mixed_parameter_inputs(
    text: str, values: tuple[int, ...], named: dict[str, Any], expected: tuple[int, ...]
) -> None:
    statement = SQL(text, *values, **named, statement_config=StatementConfig(dialect="postgres"))
    for _ in range(3):
        assert tuple(statement.compile()[1]) == expected


def test_qmark_escape_survives_filter_round_trip() -> None:
    from sqlspec.adapters.asyncpg.core import default_statement_config

    statement = SQL("SELECT data ?? other_col FROM t WHERE id = $1", 5, statement_config=default_statement_config)
    sql, params = statement.limit(2).compile()
    assert "data ? other_col" in sql
    assert "COALESCE" not in sql
    assert tuple(params) == (5,)
    assert "LIMIT 2" in sql


def test_qmark_escape_survives_unparsed_fallback() -> None:
    from sqlspec.adapters.asyncpg.core import default_statement_config

    statement = SQL(
        "SELECT data FROM t WHERE data ?? other_col",
        statement_config=default_statement_config.replace(enable_parsing=False),
    ).limit(2)
    rendered, _ = statement.compile()
    assert "data ? other_col" in rendered
    assert "COALESCE" not in rendered


@pytest.mark.parametrize("dialect", ["postgres", "sqlite"])
@pytest.mark.parametrize("compiled", [False, True])
def test_statement_builder_owns_its_expression(dialect: str, compiled: bool) -> None:
    statement = SQL("WITH source AS (SELECT id FROM items) SELECT id FROM source", dialect=dialect)
    if compiled:
        statement.compile()
    builder = statement.builder()
    builder.enable_optimization = False
    expected = builder.build().sql
    expression = cast("exp.Expr", builder.get_expression())
    expression.set("limit", exp.Limit(expression=exp.Literal.number(2)))
    nested = next(expression.find_all(exp.CTE))
    nested.this.set("where", exp.Where(this=exp.false()))

    fresh = statement.builder()
    fresh.enable_optimization = False
    assert fresh.build().sql == expected
    assert "FALSE" in builder.build().sql
    assert "LIMIT 2" in builder.build().sql


def test_sql_mixed_positional_and_named_mismatch_raises_error() -> None:
    stmt = SQL("SELECT * FROM users WHERE name = :name", 1, name="alice")
    with pytest.raises(SQLSpecError, match="Cannot combine positional and named parameters"):
        stmt.compile()


def test_sql_post_compile_modifier_preserves_positional_placeholder_under_numeric_driver() -> None:
    numeric_config = StatementConfig(
        dialect="postgres",
        parameter_config=ParameterStyleConfig(
            default_parameter_style=ParameterStyle.QMARK,
            supported_parameter_styles={ParameterStyle.QMARK, ParameterStyle.NAMED_COLON, ParameterStyle.NUMERIC},
            default_execution_parameter_style=ParameterStyle.NUMERIC,
            supported_execution_parameter_styles={ParameterStyle.NUMERIC},
        ),
    )
    stmt = SQL("SELECT * FROM users WHERE a = ?", 1, statement_config=numeric_config)
    compiled_sql, compiled_params = stmt.compile()
    assert "$1" in compiled_sql
    assert tuple(compiled_params) == (1,)

    modified = stmt.where_eq("b", 2)
    mod_sql, mod_params = modified.compile()
    assert "$1" in mod_sql
    assert "$2" in mod_sql
    assert tuple(mod_params) == (1, 2)


def test_sql_hash_and_eq_include_dialect_and_filters() -> None:
    stmt_pg = SQL("SELECT * FROM users", dialect="postgres")
    stmt_sqlite = SQL("SELECT * FROM users", dialect="sqlite")
    assert stmt_pg != stmt_sqlite
    assert hash(stmt_pg) != hash(stmt_sqlite)

    stmt_filtered = SQL("SELECT * FROM users", LimitOffsetFilter(10, 0), dialect="postgres")
    assert stmt_pg != stmt_filtered
    assert hash(stmt_pg) != hash(stmt_filtered)


def test_statement_config_equality_checks_all_parameter_config_fields() -> None:
    cfg1 = StatementConfig(
        parameter_config=ParameterStyleConfig(
            default_parameter_style=ParameterStyle.NAMED_COLON, strict_named_parameters=True
        )
    )
    cfg2 = StatementConfig(
        parameter_config=ParameterStyleConfig(
            default_parameter_style=ParameterStyle.NAMED_COLON, strict_named_parameters=False
        )
    )
    assert cfg1 != cfg2


@requires_interpreted
def test_shared_expression_skips_ast_copy_on_cache_hit_and_rebind() -> None:
    """Warm compiler cache hits and parameter rebinds must not deep-copy the sqlglot AST."""
    reset_statement_pipeline_cache()
    config = StatementConfig(dialect="sqlite", parameter_config=DEFAULT_PARAMETER_CONFIG)
    cte_sql = (
        "WITH filtered AS (SELECT id, name FROM users WHERE id >= ?) "
        "SELECT f.id, f.name FROM filtered f WHERE f.id <= ?"
    )
    warm_stmt = SQL(cte_sql, 1, 10, statement_config=config)
    warm_stmt.compile()

    copy_calls = 0
    original_copy = exp.Expression.copy

    def counting_copy(self: "exp.Expression") -> "exp.Expression":
        nonlocal copy_calls
        copy_calls += 1
        return original_copy(self)

    with patch.object(exp.Expression, "copy", counting_copy):
        for i in range(5):
            hit_stmt = SQL(cte_sql, i, i + 10, statement_config=config)
            hit_stmt.compile()
            assert hit_stmt._get_shared_expression() is not None
        assert copy_calls == 0

        for i in range(5):
            rebound = warm_stmt.copy(parameters=(i, i + 20))
            rebound.compile()
            assert rebound._get_shared_expression() is not None
        assert copy_calls == 0


def test_copy_on_access_expression_isolates_cached_and_rebound_statements() -> None:
    """Public expression accessors must copy once on first access and isolate mutations."""
    reset_statement_pipeline_cache()
    config = StatementConfig(dialect="sqlite", parameter_config=DEFAULT_PARAMETER_CONFIG)
    sql = "SELECT id, name FROM users WHERE id = ?"

    SQL(sql, 0, statement_config=config).compile()
    stmt1 = SQL(sql, 1, statement_config=config)
    stmt1.compile()
    stmt2 = SQL(sql, 2, statement_config=config)
    stmt2.compile()
    rebound = stmt1.copy(parameters=(3,))
    rebound.compile()

    assert stmt1._get_shared_expression() is stmt2._get_shared_expression()
    assert stmt1._get_shared_expression() is rebound._get_shared_expression()

    owned1 = stmt1.expression
    assert owned1 is not None
    assert stmt1.expression is owned1
    assert stmt1.statement_expression is owned1
    assert owned1 is not stmt2._get_shared_expression()

    owned1.set("limit", exp.Limit(expression=exp.Literal.number(1)))

    owned2 = stmt2.expression
    assert owned2 is not None
    assert owned2.args.get("limit") is None

    rebound_expr = rebound.statement_expression
    assert rebound_expr is not None
    assert rebound_expr is rebound.expression
    assert rebound_expr.args.get("limit") is None


def test_snowflake_builder_sequence_params_and_disabled_parsing_where() -> None:
    """SQL.builder preserves Snowflake stage ordinals for sequence params and where() wraps raw SQL when parsing is disabled."""
    seq_config = StatementConfig(dialect="snowflake", parameter_config=ParameterStyleConfig(ParameterStyle.QMARK))
    stage_only = SQL("SELECT $1 FROM stage_tbl", "unused_stage_arg", statement_config=seq_config).builder().build()
    assert stage_only.parameters == {}

    built = SQL("SELECT $1 FROM stage_tbl WHERE region = ?", "us-west", statement_config=seq_config).builder().build()
    assert built.parameters == {"param_0": "us-west"}

    unparsed_config = StatementConfig(
        dialect="snowflake", parameter_config=ParameterStyleConfig(ParameterStyle.QMARK), enable_parsing=False
    )
    filtered = SQL("SELECT payload ?? 'region' AS has_region FROM events", statement_config=unparsed_config).where_eq(
        "id", 7
    )
    compiled_sql, compiled_params = filtered.compile()
    assert "WHERE" in compiled_sql
    assert compiled_params == (7,)


def test_statement_dialects_on_shared_default_config_stay_independent() -> None:
    """Statements with different dialects on the default config compile with their own dialect rules."""
    for _ in range(2):
        snowflake_sql, snowflake_params = SQL("SELECT ? || ?", "a", "b", dialect="snowflake").compile()
        postgres_sql, _ = SQL("SELECT :x::int", {"x": 1}, dialect="postgres").compile()

        assert snowflake_sql == "SELECT ? || ?"
        assert list(snowflake_params) == ["a", "b"]
        assert "::" in postgres_sql


@pytest.mark.parametrize(
    ("column", "value", "expected_sql"),
    [
        ("first-name", "Ada", 'SELECT * FROM t WHERE "first-name" = ?'),
        ("u.first-name", "Ada", 'SELECT * FROM t WHERE u."first-name" = ?'),
        ("2fa", 7, 'SELECT * FROM t WHERE "2fa" = ?'),
    ],
)
def test_sql_where_eq_binds_non_identifier_column_names(column: str, value: Any, expected_sql: str) -> None:
    """Columns that are not identifiers still produce bindable parameter names."""
    sql, parameters = SQL("SELECT * FROM t").where_eq(column, value).compile()

    assert sql == expected_sql
    assert tuple(parameters) == (value,)


@pytest.mark.parametrize(
    "condition",
    [
        "",
        "   ",
        "id = 1\x00",
        "id !!~ 1; DELETE FROM t",
        "a = 1 /* ' */ ; DROP TABLE t",
        "a = 1 -- it's\n; DROP TABLE t",
        "DROP TABLE t",
        "DELETE FROM t",
    ],
)
def test_sql_where_rejects_conditions_that_are_not_single_expressions(condition: str) -> None:
    """Empty conditions, statements, and fragments holding a statement separator are rejected."""
    with pytest.raises(SQLParsingError):
        SQL("SELECT * FROM t").where(condition)


@pytest.mark.parametrize(
    "condition", ["note !!~ 'a;b'", "[a;b] = 1", "a = 1 /* ; */", "a = 1 -- note; fine", "a = $$;$$", "a = 'it\\'s; x'"]
)
def test_sql_where_keeps_separator_inside_comments_and_quotes_of_unparsed_condition(condition: str) -> None:
    """A separator inside a comment, quote, dollar quote, or bracket identifier does not split a condition."""
    stmt = SQL("SELECT * FROM t", statement_config=StatementConfig(enable_parsing=False)).where(condition)

    assert condition in stmt.sql


def test_sql_where_rejects_statement_expressions() -> None:
    """A statement expression is not a condition."""
    with pytest.raises(SQLParsingError):
        SQL("SELECT * FROM t").where(exp.Delete(this=exp.to_table("t")))


def test_sql_order_by_rejects_nul_characters() -> None:
    """ORDER BY items must not contain NUL characters."""
    with pytest.raises(SQLParsingError):
        SQL("SELECT * FROM t").order_by("id\x00")


def test_static_script_compilation_does_not_cache_embedded_parameter_values() -> None:
    """Scripts compiled with embedded values leave compile and parse caches unchanged."""
    reset_pipeline_registry()
    statement_config = get_default_config()
    observed: set[tuple[tuple[int, int], ...]] = set()
    for value in range(25):
        script = SQL("UPDATE t SET a = :a WHERE id = 1", statement_config=statement_config, a=value).as_script()
        sql, parameters = script.compile()
        assert sql == f"UPDATE t SET a = {value} WHERE id = 1"
        assert parameters is None
        observed.add(tuple((entry["size"], entry["parse_size"]) for entry in get_pipeline_metrics()))
    assert len(observed) == 1


@pytest.mark.parametrize(
    ("text", "args", "kwargs", "dialect", "explain_kwargs", "expected_params", "expected_tokens"),
    [
        (
            "SELECT * FROM users WHERE id = ? AND status = ?",
            (42, "active"),
            {},
            "sqlite",
            {},
            (42, "active"),
            ("EXPLAIN QUERY PLAN", "?"),
        ),
        (
            "SELECT * FROM users WHERE id = $1",
            ([42],),
            {},
            "postgres",
            {"analyze": True, "format": "json"},
            (42,),
            ("EXPLAIN", "ANALYZE", "FORMAT JSON", "$1"),
        ),
        (
            "SELECT * FROM users WHERE id = ? AND org = :org",
            (7,),
            {"org": "acme"},
            "postgres",
            {},
            (7, "acme"),
            ("EXPLAIN", "$1", "$2"),
        ),
    ],
)
def test_sql_explain_preserves_positional_and_mixed_parameters(
    text: str,
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
    dialect: str,
    explain_kwargs: dict[str, Any],
    expected_params: tuple[Any, ...],
    expected_tokens: tuple[str, ...],
) -> None:
    numeric_config = StatementConfig(
        dialect=dialect,
        parameter_config=ParameterStyleConfig(
            default_parameter_style=ParameterStyle.NUMERIC if dialect == "postgres" else ParameterStyle.QMARK,
            supported_parameter_styles={ParameterStyle.QMARK, ParameterStyle.NAMED_COLON, ParameterStyle.NUMERIC},
            default_execution_parameter_style=ParameterStyle.NUMERIC if dialect == "postgres" else ParameterStyle.QMARK,
            supported_execution_parameter_styles={
                ParameterStyle.NUMERIC if dialect == "postgres" else ParameterStyle.QMARK
            },
        ),
    )
    stmt = SQL(text, *args, statement_config=numeric_config, **kwargs)
    explained = stmt.explain(**explain_kwargs)
    compiled_sql, compiled_params = explained.compile()
    assert tuple(compiled_params) == expected_params
    assert all(token in compiled_sql for token in expected_tokens)


def test_sql_explain_preserves_execute_many_positional_parameters() -> None:
    stmt = SQL("INSERT INTO t (a, b) VALUES (?, ?)", [(1, 2), (3, 4)], is_many=True)
    explained = stmt.explain()
    compiled_sql, compiled_params = explained.compile()
    assert compiled_sql.startswith("EXPLAIN")
    assert compiled_params == [(1, 2), (3, 4)]


def test_statement_config_with_script_mode_caches_frozen_variant() -> None:
    """Frozen StatementConfig caches its static script compilation variant across SQL.as_script() calls."""
    frozen = StatementConfig(dialect="sqlite")
    frozen.freeze()
    script_cfg_1 = frozen._with_script_mode()
    script_cfg_2 = frozen._with_script_mode()
    assert script_cfg_1 is script_cfg_2
    assert script_cfg_1 is not frozen
    assert script_cfg_1._is_frozen is True
    assert script_cfg_1.parameter_config.needs_static_script_compilation is True
    assert script_cfg_1._with_script_mode() is script_cfg_1

    stmt_1 = SQL("SELECT ?", 1, statement_config=frozen).as_script()
    stmt_2 = SQL("SELECT ?", 2, statement_config=frozen).as_script()
    assert stmt_1.statement_config is script_cfg_1
    assert stmt_2.statement_config is script_cfg_1

    unfrozen = StatementConfig(dialect="sqlite")
    unfrozen_script_1 = unfrozen._with_script_mode()
    unfrozen_script_2 = unfrozen._with_script_mode()
    assert unfrozen_script_1 is not unfrozen
    assert unfrozen_script_1 is not unfrozen_script_2
    assert unfrozen_script_1._is_frozen is False
    assert unfrozen_script_1.parameter_config.needs_static_script_compilation is True


def _static_output_transformer(sql: str, params: Any) -> tuple[str, Any]:
    return sql, params


def _static_stmt_transformer(expr: exp.Expr, params: Any) -> tuple[exp.Expr, Any]:
    return expr, params


def test_statement_config_precomputes_uncacheable_transformers() -> None:
    """StatementConfig._has_uncacheable_transformers reflects AST and dynamic transformers at init."""
    static_cfg = StatementConfig(
        output_transformer=_static_output_transformer, statement_transformers=(_static_stmt_transformer,)
    )
    assert static_cfg._has_uncacheable_transformers is False

    def local_output(sql: str, params: Any) -> tuple[str, Any]:
        return sql, params

    def local_stmt(expr: exp.Expr, params: Any) -> tuple[exp.Expr, Any]:
        return expr, params

    def ast_transformer(expr: exp.Expr, params: Any, _profile: Any, _is_many: bool) -> tuple[exp.Expr, Any]:
        return expr, params

    assert StatementConfig(output_transformer=local_output)._has_uncacheable_transformers is True
    assert StatementConfig(statement_transformers=(local_stmt,))._has_uncacheable_transformers is True
    assert (
        StatementConfig(
            parameter_config=ParameterStyleConfig(ParameterStyle.QMARK, output_transformer=local_output)
        )._has_uncacheable_transformers
        is True
    )
    assert (
        StatementConfig(
            parameter_config=ParameterStyleConfig(ParameterStyle.QMARK, ast_transformer=ast_transformer)
        )._has_uncacheable_transformers
        is True
    )


class _DefaultHashTransformer:
    def transform(self, sql: str, params: Any) -> tuple[str, Any]:
        return sql, params


@dataclass(frozen=True)
class _ValueHashTransformer:
    tag: str

    def transform(self, sql: str, params: Any) -> tuple[str, Any]:
        return f"{sql} {self.tag}", params


def test_statement_config_blocks_bound_method_on_default_hash_and_partial() -> None:
    """Bound methods of default-hashed instances and functools.partial are treated as uncacheable."""
    assert StatementConfig(output_transformer=_DefaultHashTransformer().transform)._has_uncacheable_transformers is True
    assert StatementConfig(output_transformer=partial(_static_output_transformer))._has_uncacheable_transformers is True
    assert (
        StatementConfig(output_transformer=_ValueHashTransformer("v1").transform)._has_uncacheable_transformers is False
    )


@pytest.mark.parametrize(
    ("order_args", "order_kwargs", "expected_sql"),
    [
        pytest.param(("name", "asc"), {}, "SELECT id, name FROM users ORDER BY name ASC", id="positional-asc"),
        pytest.param(("name", "desc"), {}, "SELECT id, name FROM users ORDER BY name DESC", id="positional-desc"),
        pytest.param(
            ("name", "desc nulls last"),
            {},
            "SELECT id, name FROM users ORDER BY name DESC NULLS LAST",
            id="positional-desc-nulls-last",
        ),
        pytest.param(
            ("name", "desc", "id", "asc"),
            {},
            "SELECT id, name FROM users ORDER BY name DESC, id ASC",
            id="multi-positional-pairs",
        ),
        pytest.param(
            (("name", "desc"), ("id", "asc")),
            {},
            "SELECT id, name FROM users ORDER BY name DESC, id ASC",
            id="tuple-pairs",
        ),
        pytest.param(
            (("name", "desc", "first"),),
            {},
            "SELECT id, name FROM users ORDER BY name DESC NULLS FIRST",
            id="tuple-three-part",
        ),
        pytest.param(
            ("name",),
            {"desc": True, "nulls": "last"},
            "SELECT id, name FROM users ORDER BY name DESC NULLS LAST",
            id="kwarg-desc-nulls",
        ),
        pytest.param(('"asc"', "desc"), {}, 'SELECT id, name FROM users ORDER BY "asc" DESC', id="quoted-asc"),
        pytest.param((exp.column("asc"), "desc"), {}, "SELECT id, name FROM users ORDER BY asc DESC", id="expr-asc"),
    ],
)
def test_sql_order_by_supports_dx_ordering_forms(
    order_args: tuple[Any, ...], order_kwargs: dict[str, Any], expected_sql: str
) -> None:
    """SQL.order_by supports trailing modifiers, tuples, nulls=, and quoted asc/desc columns."""
    stmt = SQL("SELECT id, name FROM users", statement_config=StatementConfig(dialect="postgres")).order_by(
        *order_args, **order_kwargs
    )
    compiled_sql, _ = stmt.compile()
    assert compiled_sql == expected_sql


def test_sql_order_by_positional_direction_works_when_parsing_disabled() -> None:
    """SQL.order_by applies positional direction modifiers even with enable_parsing=False."""
    config = StatementConfig(parameter_config=DEFAULT_PARAMETER_CONFIG, enable_parsing=False)
    stmt = SQL("SELECT id, name FROM users", statement_config=config).order_by("name", "desc")
    assert "ORDER BY name DESC" in stmt.sql


@pytest.mark.parametrize("enable_parsing", [True, False])
def test_sql_order_by_keeps_inline_ascending_direction(enable_parsing: bool) -> None:
    """An inline ASC is kept as an explicit direction with and without parsing."""
    config = StatementConfig(parameter_config=DEFAULT_PARAMETER_CONFIG, enable_parsing=enable_parsing)
    stmt = SQL("SELECT id, name FROM users", statement_config=config).order_by("name ASC", desc=True)
    assert stmt.sql.endswith("ORDER BY name ASC")


@pytest.mark.parametrize("enable_parsing", [True, False])
@pytest.mark.parametrize(
    ("bad_args", "bad_kwargs"),
    [
        pytest.param(("asc",), {}, id="leading-asc"),
        pytest.param(("desc",), {}, id="leading-desc"),
        pytest.param(("nulls last",), {}, id="leading-nulls-last"),
        pytest.param(("name", "desc", "asc"), {}, id="conflicting-dir"),
        pytest.param(("name DESC", "asc"), {}, id="conflicting-inline-dir"),
        pytest.param(("name ASC", "desc"), {}, id="conflicting-inline-asc"),
        pytest.param((("name", "bogus"),), {}, id="invalid-tuple-dir"),
        pytest.param((("name", 5),), {}, id="non-string-tuple-dir"),
        pytest.param(("name",), {"nulls": "middle"}, id="invalid-nulls-kwarg"),
        pytest.param(("name",), {"nulls": 5}, id="non-string-nulls-kwarg"),
        pytest.param((42,), {}, id="non-expression-item"),
        pytest.param((["name", "desc"],), {}, id="list-item"),
    ],
)
def test_sql_order_by_rejects_invalid_modifiers(
    enable_parsing: bool, bad_args: tuple[Any, ...], bad_kwargs: dict[str, Any]
) -> None:
    """SQL.order_by raises SQLParsingError on standalone or conflicting modifiers."""
    config = StatementConfig(parameter_config=DEFAULT_PARAMETER_CONFIG, enable_parsing=enable_parsing)
    stmt = SQL("SELECT id, name FROM users", statement_config=config)
    with pytest.raises(SQLParsingError):
        stmt.order_by(*bad_args, **bad_kwargs)


@pytest.mark.parametrize("dialect", ["postgres", Postgres, Postgres()], ids=["name", "class", "instance"])
def test_sql_dialect_keyword_accepts_sqlglot_dialects(dialect: Any) -> None:
    assert SQL("SELECT 1", dialect=dialect).dialect == "postgres"


@pytest.mark.parametrize(
    ("raw_args", "expected_positional", "expected_named", "expected_is_many"),
    [
        pytest.param((), [], {}, False, id="zero-args"),
        pytest.param(("alice",), ["alice"], {}, False, id="single-str"),
        pytest.param((42,), [42], {}, False, id="single-int"),
        pytest.param((3.5,), [3.5], {}, False, id="single-float"),
        pytest.param((True,), [True], {}, False, id="single-bool"),
        pytest.param((None,), [None], {}, False, id="single-none"),
        pytest.param(({"id": 7},), [], {"id": 7}, False, id="single-dict"),
        pytest.param(((1, 2, 3),), [1, 2, 3], {}, False, id="single-tuple"),
        pytest.param(([1, 2],), [1, 2], {}, False, id="single-list-scalar"),
        pytest.param(([(1,), (2,)],), [(1,), (2,)], {}, True, id="auto-detect-many"),
    ],
)
def test_sql_init_fast_path_and_deferred_containers(
    raw_args: tuple[Any, ...], expected_positional: list[Any], expected_named: dict[str, Any], expected_is_many: bool
) -> None:
    """SQL.__init__ fast path preserves parameters while deferring _filters and _sql_param_counters."""
    stmt = SQL("SELECT ?", *raw_args)
    assert stmt.positional_parameters == expected_positional
    assert stmt.named_parameters == expected_named
    assert stmt.is_many is expected_is_many
    assert stmt._filters is None
    assert stmt._sql_param_counters is None
    assert stmt.filters == []


def test_sql_init_single_dict_fast_path_copies_mapping() -> None:
    """Mutating the input dict after SQL(sql, mapping) does not mutate statement named parameters."""
    payload = {"id": 1}
    stmt = SQL("SELECT :id", payload)
    payload["id"] = 999
    assert stmt.named_parameters == {"id": 1}


def test_sql_nullable_filters_equality_hash_views_and_lifecycle() -> None:
    """Nullable _filters behaves identically across None, empty list, and populated states."""
    none_stmt = SQL("SELECT * FROM users")
    empty_list_stmt = SQL("SELECT * FROM users")
    empty_list_stmt._filters = []
    filtered_stmt = SQL("SELECT * FROM users", LimitOffsetFilter(10, 0))

    assert none_stmt._filters is None
    assert none_stmt == empty_list_stmt
    assert hash(none_stmt) == hash(empty_list_stmt)
    assert none_stmt != filtered_stmt
    assert empty_list_stmt != filtered_stmt

    assert len(none_stmt.get_filters_view()) == 0
    assert list(none_stmt.get_filters_view()) == []
    assert len(empty_list_stmt.get_filters_view()) == 0
    assert len(filtered_stmt.get_filters_view()) == 1

    assert none_stmt.copy()._filters is None
    assert empty_list_stmt.copy()._filters is None
    assert filtered_stmt.copy().filters == [LimitOffsetFilter(10, 0)]

    unchanged, pending_none = none_stmt._take_pending_filters()
    assert unchanged is none_stmt
    assert pending_none == []

    unchanged_empty, pending_empty = empty_list_stmt._take_pending_filters()
    assert unchanged_empty is empty_list_stmt
    assert pending_empty == []

    stripped, pending_filters = filtered_stmt._take_pending_filters()
    assert stripped is not filtered_stmt
    assert stripped._filters is None
    assert pending_filters == [LimitOffsetFilter(10, 0)]

    none_stmt.compile()
    empty_list_stmt.compile()
    none_state = none_stmt.get_processed_state()
    assert isinstance(none_state, ProcessedState)
    assert none_stmt._can_reuse_cached_state(none_state) is True
    assert empty_list_stmt._can_reuse_cached_state(none_state) is True
    assert filtered_stmt._can_reuse_cached_state(none_state) is False


def test_sql_compile_direct_fast_path_matches_pipeline_and_invalidates_on_reset() -> None:
    """Direct compile_to_state() matches pipeline.compile_with_pipeline and honors cache resets."""
    reset_statement_pipeline_cache()
    config = StatementConfig(
        dialect="postgres",
        parameter_config=ParameterStyleConfig(
            default_parameter_style=ParameterStyle.NUMERIC,
            supported_parameter_styles={ParameterStyle.NAMED_COLON, ParameterStyle.NUMERIC},
        ),
    )
    stmt = SQL(
        "SELECT CAST(:id AS INTEGER), :name FROM users WHERE id = :id",
        {"id": 42, "name": "alice"},
        statement_config=config,
    )
    compiled_sql, compiled_params = stmt.compile()
    state = stmt.get_processed_state()
    assert isinstance(state, ProcessedState)
    first_processor = config._cached_processor
    assert first_processor is not None

    expected = pipeline_module.compile_with_pipeline(
        config,
        "SELECT CAST(:id AS INTEGER), :name FROM users WHERE id = :id",
        {"id": 42, "name": "alice"},
        is_many=False,
    )
    assert compiled_sql == expected.compiled_sql
    assert compiled_params == expected.execution_parameters
    assert state.operation_type == expected.operation_type
    assert state.operation_profile == expected.operation_profile
    assert state.parameter_profile == expected.parameter_profile
    assert state.parameter_casts == expected.parameter_casts

    reset_statement_pipeline_cache()
    stmt_after_reset = SQL("SELECT :id", {"id": 7}, statement_config=config)
    stmt_after_reset.compile()
    assert config._cached_processor is not None
    assert config._cached_processor is not first_processor


@requires_interpreted
def test_sql_compile_non_pooled_skips_processed_state_pool() -> None:
    """Non-pooled SQL.compile() constructs ProcessedState directly without touching the state pool."""
    reset_statement_pipeline_cache()
    stmt = SQL("SELECT ?", 1)
    with patch("sqlspec.core.statement.get_processed_state_pool") as mock_pool:
        compiled_sql, params = stmt.compile()
    assert compiled_sql == "SELECT ?"
    assert params == [1]
    mock_pool.assert_not_called()


def test_sql_compile_static_script_mode_never_serves_stale_cached_sql() -> None:
    """needs_static_script_compilation produces distinct SQL per parameter value while recording fingerprint."""
    reset_statement_pipeline_cache()
    config = StatementConfig(
        dialect="sqlite",
        parameter_config=ParameterStyleConfig(
            default_parameter_style=ParameterStyle.QMARK,
            supported_parameter_styles={ParameterStyle.QMARK},
            needs_static_script_compilation=True,
        ),
    )
    stmt_one = SQL("SELECT ?", 1, statement_config=config)
    stmt_two = SQL("SELECT ?", 2, statement_config=config)

    sql_one, params_one = stmt_one.compile()
    sql_two, params_two = stmt_two.compile()

    assert sql_one != sql_two
    assert "1" in sql_one
    assert "2" in sql_two
    assert params_one is None
    assert params_two is None
    state_one = stmt_one.get_processed_state()
    state_two = stmt_two.get_processed_state()
    assert isinstance(state_one, ProcessedState)
    assert isinstance(state_two, ProcessedState)
    assert state_one.parameter_fingerprint == structural_fingerprint([1], is_many=False)
    assert state_two.parameter_fingerprint == structural_fingerprint([2], is_many=False)


@pytest.mark.parametrize(
    ("is_many", "is_script", "with_filter"),
    [
        pytest.param(False, False, False, id="plain"),
        pytest.param(False, True, True, id="script-with-filter"),
        pytest.param(True, False, False, id="execute-many"),
    ],
)
def test_sql_pickle_and_deepcopy_preserve_filters_params_and_flags(
    is_many: bool, is_script: bool, with_filter: bool
) -> None:
    """pickle and deepcopy preserve filters, parameters, declared_parameters, is_many, and is_script."""
    decl = (ParameterDeclaration(name="id", type_str="int", description="user id", required=True),)
    args: tuple[Any, ...] = ([(1,), (2,)],) if is_many else ({"id": 42},)
    if with_filter:
        args = (*args, LimitOffsetFilter(10, 5))
    stmt = SQL("SELECT * FROM users WHERE id = :id", *args, is_many=is_many, declared_parameters=decl)
    if is_script:
        stmt = stmt.as_script()

    for restored in (pickle.loads(pickle.dumps(stmt)), copy.deepcopy(stmt)):
        assert restored == stmt
        assert restored.filters == stmt.filters
        assert restored.named_parameters == stmt.named_parameters
        assert restored.positional_parameters == stmt.positional_parameters
        assert restored.declared_parameters == decl
        assert restored.is_many is is_many
        assert restored.is_script is is_script


@requires_interpreted
def test_sql_paginate_allocates_single_copy() -> None:
    """SQL.paginate applies LIMIT and OFFSET in one _copy_base allocation."""
    stmt = SQL("SELECT id FROM users")
    with patch.object(SQL, "_copy_base", autospec=True, side_effect=SQL._copy_base) as copy_spy:
        paginated = stmt.paginate(page=3, page_size=25)
    assert copy_spy.call_count == 1
    compiled_sql, _ = paginated.compile()
    assert "LIMIT 25" in compiled_sql.upper()
    assert "OFFSET 50" in compiled_sql.upper()


def test_create_cached_direct_unpooled_preserves_sql_pool_and_initializes_all_slots() -> None:
    """Unpooled _create_cached_direct avoids shrinking the SQL pool and initializes every slot."""
    pool = get_sql_pool()
    seeded = SQL("SELECT 0")
    pool.release(seeded)
    before_len = len(pool._pool)
    assert before_len >= 1

    config = StatementConfig(dialect="sqlite", parameter_config=DEFAULT_PARAMETER_CONFIG)
    state = ProcessedState(compiled_sql="SELECT 1", execution_parameters=[1], operation_type="SELECT")
    stmt = SQL._create_cached_direct("SELECT 1", config, state, pooled=False)

    assert len(pool._pool) == before_len
    assert stmt._pooled is False
    assert stmt._is_cache_direct is True
    assert stmt._processed_state is state
    assert stmt.raw_sql == "SELECT 1"
    assert stmt.statement_config is config
    assert stmt.dialect == "sqlite"
    assert stmt.compile() == ("SELECT 1", [1])
    for slot in SQL_SLOTS:
        getattr(stmt, slot)

    pooled_stmt = SQL._create_cached_direct("SELECT 1", config, state, pooled=True)
    assert len(pool._pool) == before_len - 1
    assert pooled_stmt._pooled is True
    assert pooled_stmt._is_cache_direct is True
    pool.release(pooled_stmt)


@requires_interpreted
def test_create_cached_direct_unpooled_skips_pool_acquire() -> None:
    """Unpooled _create_cached_direct never invokes get_sql_pool."""
    config = StatementConfig(dialect="sqlite", parameter_config=DEFAULT_PARAMETER_CONFIG)
    state = ProcessedState(compiled_sql="SELECT 1", execution_parameters=[], operation_type="SELECT")
    with patch("sqlspec.core.statement.get_sql_pool", side_effect=AssertionError("pool must not be touched")):
        stmt = SQL._create_cached_direct("SELECT 1", config, state, pooled=False)
    assert stmt._pooled is False
    assert stmt._is_cache_direct is True
    assert stmt.compile() == ("SELECT 1", [])


@requires_interpreted
def test_sql_apply_filters_five_filter_chain_clones_once_and_isolates_state() -> None:
    """Applying five filters clones the AST at most once and never mutates source SQL or caches."""
    from datetime import datetime

    from sqlspec.core.filters import apply_filter

    reset_statement_pipeline_cache()
    config = StatementConfig(dialect="sqlite", parameter_config=DEFAULT_PARAMETER_CONFIG)
    filters = [
        SearchFilter("name", "alice"),
        InCollectionFilter("status", ["active", "pending"]),
        BeforeAfterFilter("created_at", before=datetime(2026, 2, 1), after=datetime(2026, 1, 1)),
        OrderByFilter("created_at", "desc"),
        LimitOffsetFilter(25, 50),
    ]

    base_sql = "SELECT id, name, status, created_at FROM users"
    expected_stmt = SQL(base_sql, statement_config=config)
    for filter_obj in filters:
        expected_stmt = apply_filter(expected_stmt, filter_obj)
    expected_compiled = expected_stmt.compile()

    original_copy = exp.Expression.copy
    copy_calls = 0

    def counting_copy(self: "exp.Expression") -> "exp.Expression":
        nonlocal copy_calls
        copy_calls += 1
        return original_copy(self)

    reset_statement_pipeline_cache()
    cold_stmt = SQL(base_sql, statement_config=config)
    with patch.object(exp.Expression, "copy", counting_copy):
        cold_filtered = cold_stmt._apply_filters(filters)
    assert copy_calls <= 1
    assert cold_filtered._in_place_mutation is False
    assert cold_filtered.compile() == expected_compiled
    assert cold_stmt.raw_sql == base_sql
    assert cold_stmt.named_parameters == {}

    copy_calls = 0
    warm_stmt = SQL(base_sql, statement_config=config)
    with (
        patch.object(exp.Expression, "copy", counting_copy),
        patch("sqlspec.core.compiler.sqlglot.parse_one", side_effect=AssertionError("expected parse cache hit")),
    ):
        warm_filtered = warm_stmt._apply_filters(filters)
    assert copy_calls == 1
    assert warm_filtered.compile() == expected_compiled

    copy_calls = 0
    compiled_stmt = SQL(base_sql, statement_config=config)
    compiled_stmt.compile()
    cached_state = compiled_stmt.get_processed_state()
    assert isinstance(cached_state, ProcessedState)
    cached_ast = cached_state.parsed_expression
    assert cached_ast is not None
    cached_ast_sql = cached_ast.sql()
    with patch.object(exp.Expression, "copy", counting_copy):
        from_compiled = compiled_stmt._apply_filters(filters)
    assert copy_calls == 1
    assert from_compiled.compile() == expected_compiled
    assert cached_ast.sql() == cached_ast_sql

    copy_calls = 0
    raw_expr = exp.select("id", "name", "status", "created_at").from_("users")
    raw_expr_sql = raw_expr.sql()
    expr_stmt = SQL(raw_expr, statement_config=config)
    with patch.object(exp.Expression, "copy", counting_copy):
        from_expr = expr_stmt._apply_filters(filters)
    assert copy_calls == 1
    assert from_expr.compile() == expected_compiled
    assert raw_expr.sql() == raw_expr_sql
    assert expr_stmt.raw_sql == raw_expr_sql


def test_sql_apply_filters_handles_empty_single_noop_and_custom_filters() -> None:
    """_apply_filters preserves semantics for empty, single, no-op, custom, and failing filters."""
    from sqlspec.core.filters import StatementFilter

    base = SQL("SELECT id, name FROM users")
    assert base._apply_filters([]) is base

    single = base._apply_filters([LimitOffsetFilter(10, 5)])
    assert "LIMIT" in single.raw_sql.upper()
    assert single.named_parameters == {"limit": 10, "offset": 5}

    noops = base._apply_filters([InCollectionFilter("status", None), SearchFilter("name", None)])
    assert noops.raw_sql == base.raw_sql
    assert noops.named_parameters == {}

    class _ReplacingFilter(StatementFilter):
        def __init__(self, target: SQL) -> None:
            self._target = target

        def append_to_statement(self, statement: SQL) -> SQL:
            return self._target

        def get_cache_key(self) -> tuple[Any, ...]:
            return ("_ReplacingFilter", self._target.raw_sql)

    replacement = SQL("SELECT id, name FROM accounts")
    chained = base._apply_filters([_ReplacingFilter(replacement), LimitOffsetFilter(5, 0)])
    assert "accounts" in chained.raw_sql
    assert "LIMIT" in chained.raw_sql.upper()
    assert "LIMIT" not in replacement.raw_sql.upper()

    class _FailingFilter(StatementFilter):
        def append_to_statement(self, statement: SQL) -> SQL:
            msg = "filter boom"
            raise RuntimeError(msg)

        def get_cache_key(self) -> tuple[Any, ...]:
            return ("_FailingFilter",)

    with pytest.raises(RuntimeError, match="filter boom"):
        base._apply_filters([SearchFilter("name", "alice"), _FailingFilter()])
    assert base.raw_sql == "SELECT id, name FROM users"
    assert base.named_parameters == {}
