"""Unit tests for sqlspec.core.statement module."""

import copy
import pickle
from typing import Any
from unittest.mock import patch

import pytest
from sqlglot import expressions as exp
from sqlglot.dialects.postgres import Postgres

from sqlspec.core import (
    SQL,
    OperationProfile,
    OperationType,
    ParameterProfile,
    ParameterStyle,
    ParameterStyleConfig,
    ProcessedState,
    StatementConfig,
    get_default_config,
    reset_pipeline_registry,
)
from sqlspec.core._pool import get_processed_state_pool
from sqlspec.core.filters import InCollectionFilter, LimitOffsetFilter, OrderByFilter
from sqlspec.core.parameters import ParameterProcessor
from sqlspec.typing import Empty

DEFAULT_PARAMETER_CONFIG = ParameterStyleConfig(
    default_parameter_style=ParameterStyle.QMARK, supported_parameter_styles={ParameterStyle.QMARK}
)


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


def test_statement_config_replace_parameter_validator_does_not_mutate_original() -> None:
    """Replacing parameter_validator leaves the original config converter and validator untouched."""
    from sqlspec.core.parameters import ParameterValidator

    original_config = StatementConfig(parameter_config=DEFAULT_PARAMETER_CONFIG)
    original_validator = original_config.parameter_validator
    original_converter = original_config.parameter_converter
    new_validator = ParameterValidator()

    updated_config = original_config.replace(parameter_validator=new_validator)

    assert updated_config.parameter_validator is new_validator
    assert updated_config.parameter_converter.validator is new_validator
    assert updated_config.parameter_converter is not original_converter
    assert original_config.parameter_validator is original_validator
    assert original_config.parameter_converter is original_converter
    assert original_config.parameter_converter.validator is original_validator

    same_validator_config = original_config.replace(parameter_validator=original_validator)
    assert same_validator_config.parameter_converter is original_converter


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


def test_sql_copy_returns_unpooled_for_parameter_only_change() -> None:
    """Parameter-only copy should return an unpooled SQL object safe across failed executions."""
    stmt = SQL("SELECT * FROM users WHERE id = ?", 1)
    copied = stmt.copy(parameters=(2,))
    assert copied._pooled is False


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


def test_raw_sql_access_does_not_trigger_processing() -> None:
    """Test accessing raw_sql returns raw SQL without triggering compilation."""
    stmt = SQL("SELECT * FROM users")
    sql_result = stmt.raw_sql
    assert sql_result == "SELECT * FROM users"
    assert stmt._processed_state is Empty
    compiled_sql, params = stmt.compile()
    assert compiled_sql == "SELECT * FROM users"
    assert params == []
    assert stmt._processed_state is not Empty


def test_sql_compilation_uses_raw_expression() -> None:
    """Ensure raw SQLGlot expressions are preserved and compiled cleanly."""
    expression = exp.select("*").from_("users")
    stmt = SQL(expression)
    compiled_sql, params = stmt.compile()
    assert compiled_sql == "SELECT * FROM users"
    assert params == []
    assert stmt.expression is not None
    assert stmt.expression.sql() == expression.sql()


def test_sql_single_pass_processing_triggered_by_parameters_property() -> None:
    """Test accessing .parameters property returns original parameters without compilation."""
    stmt = SQL("SELECT * FROM users WHERE id = ?", 1)
    params = stmt.parameters
    assert params == [1]
    assert stmt._processed_state is Empty


def test_sql_single_pass_processing_triggered_by_operation_type_property() -> None:
    """Test accessing .operation_type property returns COMMAND before compile and INSERT after."""
    stmt = SQL("INSERT INTO users (name) VALUES ('john')")
    assert stmt.operation_type == "COMMAND"
    assert stmt._processed_state is Empty
    stmt.compile()
    compiled_op: str = stmt.operation_type
    assert compiled_op == "INSERT"
    assert stmt._processed_state is not Empty


def test_sql_processing_fallback_on_error() -> None:
    """Test SQL processing falls back safely to raw SQL on unparsable syntax."""
    raw = "SELECT FROM WHERE ((("
    stmt = SQL(raw)
    assert stmt.raw_sql == raw
    assert stmt._processed_state is Empty
    compiled_sql, params = stmt.compile()
    assert compiled_sql == raw
    assert params == []
    assert stmt.operation_type == "COMMAND"
    assert stmt._processed_state is not Empty


def test_sql_expression_caching_enabled() -> None:
    """Test SQL expression caching returns stable parsed expression when enabled."""
    config = StatementConfig(parameter_config=DEFAULT_PARAMETER_CONFIG, enable_caching=True)
    stmt = SQL("SELECT * FROM users", statement_config=config)
    assert stmt.expression is None
    stmt.compile()
    expr1 = stmt.expression
    expr2 = stmt.expression
    assert expr1 is not None
    assert expr1 is expr2


def test_sql_expression_caching_disabled() -> None:
    """Test SQL expression remains stable across accesses when caching is disabled."""
    config = StatementConfig(parameter_config=DEFAULT_PARAMETER_CONFIG, enable_caching=False)
    stmt = SQL("SELECT * FROM users", statement_config=config)
    assert stmt.expression is None
    stmt.compile()
    expr1 = stmt.expression
    expr2 = stmt.expression
    assert expr1 is not None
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


def test_auto_detect_many_optimization() -> None:
    """Auto-detect batch execution only for multi-row sequence payloads."""
    params = [(1,), (2,), (3,)]
    sql = SQL("INSERT INTO table VALUES (?)", params)
    assert sql.is_many is True

    params_single = [(1,)]
    sql_single = SQL("INSERT INTO table VALUES (?)", params_single)
    assert sql_single.is_many is False

    params_scalar = [1, 2, 3]
    sql_scalar = SQL("SELECT * FROM table WHERE id IN (?)", params_scalar)
    assert sql_scalar.is_many is False

    large_params = [(i,) for i in range(100_000)]
    sql_large = SQL("INSERT INTO table VALUES (?)", large_params)
    assert sql_large.is_many is True


@pytest.mark.parametrize("hook", ["statement_transformers", "output_transformer"])
def test_sql_compile_propagates_non_sqlspec_transformer_errors(hook: str) -> None:
    """Non-SQLSpecError exceptions from transformers propagate instead of executing raw SQL."""

    def _deny_stmt(_expr: Any, _params: Any) -> "tuple[Any, Any]":
        msg = "denied"
        raise PermissionError(msg)

    def _deny_output(_sql: str, _params: Any) -> "tuple[str, Any]":
        msg = "denied"
        raise PermissionError(msg)

    config = (
        StatementConfig(statement_transformers=(_deny_stmt,))
        if hook == "statement_transformers"
        else StatementConfig(output_transformer=_deny_output)
    )
    stmt = SQL("DELETE FROM users", statement_config=config)
    with pytest.raises(PermissionError, match="denied"):
        stmt.compile()


def test_sql_reconstruct_and_copy_preserve_new_parameters_and_pickle() -> None:
    """SQL(existing, new), copy(statement=..., parameters=dict), and deepcopy/pickle preserve values."""
    base = SQL("SELECT ? AS v", 1)
    assert base.compile() == ("SELECT ? AS v", [1])

    precompiled = SQL("SELECT :id AS id", id=1)
    assert precompiled.compile() == ("SELECT ? AS id", (1,))
    updated = SQL(precompiled, id=2)
    assert updated.compile() == ("SELECT ? AS id", (2,))

    dict_copy = base.copy(statement="SELECT :id AS id", parameters={"id": 42})
    assert dict_copy.named_parameters == {"id": 42}
    assert dict_copy.positional_parameters == []

    copied = base.copy(parameters=(99,))
    assert copied._pooled is False
    deep = copy.deepcopy(copied)
    unpickled = pickle.loads(pickle.dumps(copied))
    assert deep.positional_parameters == [99]
    assert unpickled.positional_parameters == [99]


def test_sql_apply_filters_orders_where_before_limit_on_union() -> None:
    """WHERE filters apply before ORDER BY and LimitOffsetFilter on UNION queries."""
    base = SQL("SELECT id, tag FROM a UNION ALL SELECT id, tag FROM b")
    filtered = base._apply_filters([
        LimitOffsetFilter(limit=1, offset=0),
        OrderByFilter("id", "desc"),
        InCollectionFilter("tag", ["keep"]),
    ])
    compiled_sql, _ = filtered.compile()
    lowered = compiled_sql.lower()
    assert lowered.index("where") < lowered.index("order by") < lowered.index("limit")


def test_sql_apply_filters_isolates_transformers_and_precompiled_state() -> None:
    """Filtered statement caching bypasses statements with transformers or precompiled expressions."""

    def _scope_tenant(tenant_id: str) -> Any:
        def _transform(expr: Any, params: Any) -> "tuple[Any, Any]":
            return expr.where(f"tenant_id = '{tenant_id}'"), params

        return _transform

    cfg_a = StatementConfig(dialect="sqlite", statement_transformers=(_scope_tenant("a"),))
    cfg_b = StatementConfig(dialect="sqlite", statement_transformers=(_scope_tenant("b"),))
    cfg_plain = StatementConfig(dialect="sqlite")

    stmt_a = SQL("SELECT id FROM docs", statement_config=cfg_a)
    stmt_a.compile()
    filtered_a = stmt_a._apply_filters([LimitOffsetFilter(limit=5, offset=0)])
    compiled_a, _ = filtered_a.compile()

    stmt_b = SQL("SELECT id FROM docs", statement_config=cfg_b)
    filtered_b = stmt_b._apply_filters([LimitOffsetFilter(limit=5, offset=0)])
    compiled_b, _ = filtered_b.compile()

    stmt_plain = SQL("SELECT id FROM docs", statement_config=cfg_plain)
    filtered_plain = stmt_plain._apply_filters([LimitOffsetFilter(limit=5, offset=0)])
    compiled_plain, _ = filtered_plain.compile()

    assert "'a'" in compiled_a
    assert "'b'" in compiled_b
    assert "'a'" not in compiled_b
    assert "tenant_id" not in compiled_plain


def test_sql_copy_with_default_config_invalidates_stale_compiled_state() -> None:
    """Wrapping a dialect-compiled SQL with statement_config=None invalidates stale state."""
    pg_param_cfg = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.NUMERIC,
        supported_parameter_styles={ParameterStyle.NUMERIC, ParameterStyle.NAMED_COLON},
    )
    pg_cfg = StatementConfig(dialect="postgres", parameter_config=pg_param_cfg)
    pg_stmt = SQL("SELECT :id AS id", id=7, statement_config=pg_cfg)
    compiled_pg_sql, compiled_pg_params = pg_stmt.compile()
    assert compiled_pg_sql == "SELECT $1 AS id"
    assert compiled_pg_params == (7,)

    re_wrapped = SQL(pg_stmt)
    assert re_wrapped._processed_state is Empty
    assert re_wrapped._compiled_from_cache is False
    rewrapped_sql, rewrapped_params = re_wrapped.compile()
    assert rewrapped_sql == "SELECT ? AS id"
    assert rewrapped_params == (7,)
