"""Unit tests for sqlspec.core.statement module."""

import importlib.util
import pickle
from typing import Any, cast
from unittest.mock import patch

import pytest
from sqlglot import exp

import sqlspec.core._pipeline as pipeline_module
from sqlspec.core import (
    SQL,
    CompiledSQL,
    ParameterStyle,
    ParameterStyleConfig,
    SQLProcessor,
    StatementConfig,
    get_default_config,
    get_default_parameter_config,
    get_pipeline_metrics,
    reset_pipeline_registry,
)
from sqlspec.core._pipeline import reset_statement_pipeline_cache
from sqlspec.core.filters import LimitOffsetFilter
from sqlspec.core.metrics import StackExecutionMetrics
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
from sqlspec.data_dictionary import ColumnMetadata, ForeignKeyMetadata, IndexMetadata, TableMetadata, VersionInfo
from sqlspec.exceptions import SQLParsingError, SQLSpecError
from sqlspec.typing import Empty
from sqlspec.utils.correlation import CorrelationExtractor
from tests.conftest import is_compiled, requires_interpreted, requires_patchable_internals

DEFAULT_PARAMETER_CONFIG = ParameterStyleConfig(
    default_parameter_style=ParameterStyle.QMARK, supported_parameter_styles={ParameterStyle.QMARK}
)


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


@pytest.mark.parametrize(
    ("text", "dialect", "read_only", "modifies"),
    [
        ("SELECT id FROM users", "postgres", True, False),
        ("SELECT 1 UNION ALL SELECT 2", "postgres", True, False),
        ("WITH c AS (SELECT 1) SELECT * FROM c", "postgres", True, False),
        ("VALUES (1, 2)", "postgres", True, False),
        ("SELECT * FROM jobs FOR UPDATE", "postgres", False, False),
        ("SELECT * FROM jobs FOR SHARE", "postgres", False, False),
        ("SELECT * FROM jobs LOCK IN SHARE MODE", "mysql", False, False),
        ("SELECT * INTO archive FROM users", "postgres", False, True),
        ("WITH d AS (DELETE FROM users RETURNING id) SELECT * FROM d", "postgres", False, True),
        ("SELECT nextval('s')", "postgres", False, False),
        ("SELECT pg_advisory_lock(42)", "postgres", False, False),
        ("SELECT GET_LOCK('k', 5)", "mysql", False, False),
        ("SELECT NEXT VALUE FOR seq", "tsql", False, False),
        ("SELECT seq.NEXTVAL FROM dual", "oracle", False, False),
        ("SELECT owner.seq.NEXTVAL FROM dual", "oracle", False, False),
        ("SELECT seq.CURRVAL FROM dual", "oracle", False, False),
        ("SELECT owner.seq.CURRVAL FROM dual", "oracle", False, False),
        ('SELECT seq."NEXTVAL" FROM records seq', "oracle", True, False),
        ("SELECT NEXTVAL FROM records", "oracle", True, False),
        ("SELECT * FROM x WITH (UPDLOCK)", "tsql", False, False),
        ("SELECT * FROM x WITH (HOLDLOCK)", "tsql", False, False),
        ("SELECT * FROM x WITH (XLOCK)", "tsql", False, False),
        ("SELECT * FROM x WITH (TABLOCKX)", "tsql", False, False),
        ("SELECT * FROM x WITH (READPAST)", "tsql", False, False),
        ("SELECT * FROM x WITH (TABLOCK)", "tsql", False, False),
        ("SELECT * FROM x WITH (ROWLOCK)", "tsql", False, False),
        ("SELECT * FROM x WITH (NOLOCK)", "tsql", True, False),
        ("SELECT * FROM x WITH (READUNCOMMITTED)", "tsql", True, False),
        ("SELECT * FROM x WITH (NOLOCK, UPDLOCK)", "tsql", False, False),
        ("EXPLAIN SELECT 1", "postgres", True, False),
        ("EXPLAIN ANALYZE SELECT 1", "postgres", False, False),
        ("EXPLAIN ANALYZE SELECT 1", "mysql", False, False),
        ("EXPLAIN (BUFFERS, ANALYZE) SELECT 1", "postgres", False, False),
        ("EXPLAIN PLAN FOR SELECT 1", "oracle", False, False),
        ("COPY users TO STDOUT", "postgres", True, False),
        ("COPY users TO STDOUT WITH (FORMAT csv, HEADER true)", "postgres", True, False),
        ("COPY (SELECT nextval('s')) TO STDOUT", "postgres", False, False),
        ("COPY users TO '/tmp/out.csv'", "postgres", False, False),
        ("COPY (SELECT 1) TO '/tmp/out.csv'", "postgres", False, False),
        ("COPY users TO PROGRAM 'id'", "postgres", False, False),
        ("COPY (SELECT 1) TO PROGRAM 'id'", "postgres", False, False),
        ("COPY users TO STDOUT WITH (PROGRAM 'id')", "postgres", False, False),
        ("COPY users TO 'STDOUT'", "postgres", False, False),
        ('COPY users TO "STDOUT"', "postgres", False, False),
        ("COPY users FROM STDIN", "postgres", False, True),
        ("SHOW TABLES", "mysql", True, False),
        ("DESCRIBE users", "mysql", True, False),
        ("PRAGMA foreign_keys = ON", "sqlite", False, False),
        ("CALL my_proc()", "postgres", False, False),
        ("SET TIME ZONE 'UTC'", "postgres", False, False),
        ("SELECT set_config('statement_timeout', '5000', false)", "postgres", False, False),
        ("SELECT txid_current()", "postgres", False, False),
        ("SELECT pg_current_xact_id()", "postgres", False, False),
        ("SELECT pg_notify('ch', 'payload')", "postgres", False, False),
        ("SELECT dblink_exec('conn', 'DELETE FROM t')", "postgres", False, False),
        ("SELECT pg_switch_wal()", "postgres", False, False),
        ("SELECT pg_create_restore_point('rp')", "postgres", False, False),
        ("SELECT pg_create_logical_replication_slot('slot', 'pgoutput')", "postgres", False, False),
        ("SELECT pg_drop_replication_slot('slot')", "postgres", False, False),
        ("SELECT pg_logical_emit_message(true, 'prefix', 'msg')", "postgres", False, False),
        ("SELECT pg_export_snapshot()", "postgres", False, False),
        ("SELECT pg_stat_reset()", "postgres", False, False),
        ("SELECT pg_stat_reset_shared('bgwriter')", "postgres", False, False),
        ("SELECT pg_stat_reset_single_table_counters(1)", "postgres", False, False),
        ("SELECT pg_replication_origin_advance('o', '0/1')", "postgres", False, False),
        ("SELECT pg_promote()", "postgres", False, False),
        ("SELECT lo_open(1, 0)", "postgres", False, False),
        ("SELECT brin_summarize_new_values('idx')", "postgres", False, False),
        ("SELECT gin_clean_pending_list('idx')", "postgres", False, False),
        ("SELECT dbms_session.set_identifier('id') FROM dual", "oracle", False, False),
        ("SELECT sys.dbms_session.set_identifier('id') FROM dual", "oracle", False, False),
        ("SELECT dbms_session.clear_identifier() FROM dual", "oracle", False, False),
        ("SELECT sys.dbms_session.clear_identifier() FROM dual", "oracle", False, False),
        ("SELECT dbms_session.set_context('ns', 'k', 'v') FROM dual", "oracle", False, False),
        ("SELECT sys.dbms_session.set_context('ns', 'k', 'v') FROM dual", "oracle", False, False),
        ("SELECT dbms_session.clear_context('ns', 'c', 'k') FROM dual", "oracle", False, False),
        ("SELECT dbms_session.reset_package() FROM dual", "oracle", False, False),
        ("SELECT dbms_session.unique_session_id() FROM dual", "oracle", True, False),
        ("SELECT dbms_lock.sleep(1) FROM dual", "oracle", False, False),
        ("DESCRIBE analyze_log", "mysql", True, False),
        ("EXPLAIN SELECT 1 FROM analyze_tbl", "mysql", True, False),
        ("EXPLAIN SELECT 1::int", "postgres", True, False),
        ("EXPLAIN SELECT * FROM x WITH (NOLOCK)", "tsql", True, False),
        ("EXPLAIN SELECT * FROM x WITH (UPDLOCK)", "tsql", False, False),
    ],
)
def test_operation_profile_read_only_matrix(text: str, dialect: str, read_only: bool, modifies: bool) -> None:
    processor = SQLProcessor(StatementConfig(dialect=dialect))
    for _ in range(2):
        profile = processor.compile(text).operation_profile
        assert profile.is_read_only is read_only
        assert profile.modifies_rows is modifies


@pytest.mark.parametrize(
    "nested_node",
    [
        exp.TruncateTable(expressions=[exp.to_table("users")]),
        exp.Command(this="SET", expression=exp.Literal.string("x = 1")),
        exp.Create(this=exp.to_table("t"), kind="TABLE"),
        exp.Set(expressions=[]),
        exp.LoadData(),
    ],
)
def test_non_read_only_write_ast_nodes(nested_node: "exp.Expr") -> None:
    expr = exp.Describe(this=nested_node)
    assert SQLProcessor._expression_is_read_only(expr, False) is False
