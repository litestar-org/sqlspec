"""Unit tests for sqlspec.core.statement module."""

import copy
import pickle
from dataclasses import dataclass
from functools import partial
from typing import Any
from unittest.mock import patch

import pytest
from sqlglot import expressions as exp
from sqlglot.dialects.postgres import Postgres

import sqlspec.core._pipeline as pipeline_module
from sqlspec.core import (
    SQL,
    ParameterStyle,
    ParameterStyleConfig,
    ProcessedState,
    StatementConfig,
    get_default_config,
    get_pipeline_metrics,
    reset_pipeline_registry,
)
from sqlspec.core._pipeline import reset_statement_pipeline_cache
from sqlspec.core._pool import get_sql_pool
from sqlspec.core.filters import BeforeAfterFilter, InCollectionFilter, LimitOffsetFilter, OrderByFilter, SearchFilter
from sqlspec.core.parameters import ParameterDeclaration
from sqlspec.core.parameters._processor import structural_fingerprint
from sqlspec.core.statement import SQL_SLOTS
from sqlspec.exceptions import SQLParsingError
from tests.conftest import requires_interpreted

DEFAULT_PARAMETER_CONFIG = ParameterStyleConfig(
    default_parameter_style=ParameterStyle.QMARK, supported_parameter_styles={ParameterStyle.QMARK}
)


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
