"""Tests for sqlspec.core.sqlcommenter — Google SQLCommenter spec compliance via sqlglot AST."""

import sys
from types import SimpleNamespace
from typing import Any
from unittest.mock import patch

import pytest
import sqlglot
from sqlglot import exp

import sqlspec.core.sqlcommenter as sqlcommenter_module
from sqlspec.core import SQL, StatementConfig
from sqlspec.core._pipeline import StatementPipelineRegistry
from sqlspec.core.compiler import SQLProcessor
from sqlspec.core.sqlcommenter import (
    SQLCommenterContext,
    append_comment,
    append_sqlcomment,
    append_wire_sqlcomment,
    create_sqlcommenter_statement_transformer,
    format_wire_sqlcomment,
    generate_comment,
    parse_comment,
    split_sqlcomment,
    strip_sqlcomment,
)
from sqlspec.utils.correlation import CorrelationContext
from tests.conftest import requires_patchable_internals


def test_generate_comment_basic() -> None:
    attrs: dict[str, str | None] = {"db_driver": "asyncpg", "route": "/users"}
    result = generate_comment(attrs)
    assert result == "db_driver='asyncpg',route='%2Fusers'"


def test_generate_comment_empty_attrs() -> None:
    result = generate_comment({})
    assert result == ""


def test_append_comment_preserves_trailing_semicolon() -> None:
    result = sqlcommenter_module._append_comment("SELECT 1;", {"route": "/users"})

    assert result == "SELECT 1 /* route='%2Fusers' */;"


def test_generate_comment_lexicographic_sort() -> None:
    attrs: dict[str, str | None] = {"z_key": "z", "a_key": "a", "m_key": "m"}
    result = generate_comment(attrs)
    assert result == "a_key='a',m_key='m',z_key='z'"


def test_generate_comment_url_encodes_values() -> None:
    attrs: dict[str, str | None] = {"route": "/polls 1000"}
    result = generate_comment(attrs)
    assert result == "route='%2Fpolls%201000'"


def test_generate_comment_url_encodes_keys() -> None:
    attrs: dict[str, str | None] = {"route parameter": "value"}
    result = generate_comment(attrs)
    assert result == "route%20parameter='value'"


def test_generate_comment_encodes_single_quotes_in_values() -> None:
    attrs: dict[str, str | None] = {"key": "it's a test"}
    result = generate_comment(attrs)
    assert result == "key='it%27s%20a%20test'"


def test_generate_comment_encodes_single_quotes_in_keys() -> None:
    attrs: dict[str, str | None] = {"it's": "value"}
    result = generate_comment(attrs)
    assert result == "it%27s='value'"


def test_generate_comment_special_characters() -> None:
    attrs: dict[str, str | None] = {"key": "a=b&c"}
    result = generate_comment(attrs)
    assert result == "key='a%3Db%26c'"


def test_generate_comment_none_values_skipped() -> None:
    attrs: dict[str, str | None] = {"key1": "val1", "key2": None}
    result = generate_comment(attrs)
    assert result == "key1='val1'"


def test_empty_string_value() -> None:
    attrs: dict[str, str | None] = {"key": ""}
    result = generate_comment(attrs)
    assert result == "key=''"


def test_append_comment_basic() -> None:
    expr = sqlglot.parse_one("SELECT * FROM users")
    append_comment(expr, {"db_driver": "asyncpg"})
    sql = expr.sql()
    assert "db_driver='asyncpg'" in sql
    assert "/*" in sql


def test_append_comment_empty_attrs_no_change() -> None:
    expr = sqlglot.parse_one("SELECT * FROM users")
    append_comment(expr, {})
    assert not expr.comments


def test_append_comment_coexists_with_existing_comments() -> None:
    expr = sqlglot.parse_one("SELECT /* existing note */ * FROM users")
    append_comment(expr, {"db_driver": "asyncpg"})
    sql = expr.sql()
    assert "existing note" in sql
    assert "db_driver='asyncpg'" in sql


def test_append_comment_coexists_with_hints() -> None:
    """The optimizer hint should be preserved as a separate node alongside the comment."""
    expr = sqlglot.parse_one("SELECT /*+ IndexScan(t) */ * FROM users")
    append_comment(expr, {"db_driver": "asyncpg"})
    sql = expr.sql()
    assert "db_driver='asyncpg'" in sql
    assert "INDEXSCAN" in sql.upper()


def test_append_comment_multiple_attrs_sorted() -> None:
    expr = sqlglot.parse_one("SELECT 1")
    append_comment(expr, {"framework": "litestar", "db_driver": "asyncpg", "action": "list"})
    sql = expr.sql()
    assert "action='list',db_driver='asyncpg',framework='litestar'" in sql


def test_append_comment_works_on_insert() -> None:
    expr = sqlglot.parse_one("INSERT INTO users (name) VALUES ('alice')")
    append_comment(expr, {"db_driver": "asyncpg"})
    assert "db_driver='asyncpg'" in expr.sql()


def test_append_comment_works_on_update() -> None:
    expr = sqlglot.parse_one("UPDATE users SET name = 'bob' WHERE id = 1")
    append_comment(expr, {"db_driver": "asyncpg"})
    assert "db_driver='asyncpg'" in expr.sql()


def test_append_comment_works_on_delete() -> None:
    expr = sqlglot.parse_one("DELETE FROM users WHERE id = 1")
    append_comment(expr, {"db_driver": "asyncpg"})
    assert "db_driver='asyncpg'" in expr.sql()


def test_parse_comment_basic() -> None:
    expr = sqlglot.parse_one("SELECT * FROM users")
    append_comment(expr, {"db_driver": "asyncpg", "route": "/users"})
    _, attrs = parse_comment(expr)
    assert attrs == {"db_driver": "asyncpg", "route": "/users"}


def test_parse_comment_no_comments() -> None:
    expr = sqlglot.parse_one("SELECT * FROM users")
    _, attrs = parse_comment(expr)
    assert attrs == {}


def test_parse_comment_preserves_non_sqlcommenter_comments() -> None:
    expr = sqlglot.parse_one("SELECT /* just a note */ * FROM users")
    _, attrs = parse_comment(expr)
    assert attrs == {}
    assert expr.comments is not None
    assert any("just a note" in c for c in expr.comments)


def test_parse_comment_url_decodes() -> None:
    expr = sqlglot.parse_one("SELECT 1")
    append_comment(expr, {"route": "/polls 1000"})
    _, attrs = parse_comment(expr)
    assert attrs == {"route": "/polls 1000"}


def test_parse_comment_round_trip() -> None:
    """Attributes should be correctly round-tripped after re-parsing the generated SQL."""
    original_attrs: dict[str, str] = {
        "db_driver": "asyncpg",
        "framework": "litestar",
        "route": "/api/users",
        "controller": "UserController",
    }
    expr = sqlglot.parse_one("SELECT * FROM users WHERE id = :id")
    append_comment(expr, original_attrs)
    expr2 = sqlglot.parse_one(expr.sql())
    _, parsed_attrs = parse_comment(expr2)
    assert parsed_attrs == original_attrs


def test_parse_comment_separates_sqlcommenter_from_regular() -> None:
    """A regular comment should be preserved alongside the sqlcommenter payload."""
    expr = sqlglot.parse_one("SELECT * FROM users")
    expr.add_comments(["regular note"])
    append_comment(expr, {"db_driver": "asyncpg"})
    assert expr.comments is not None
    assert len(expr.comments) == 2

    _, attrs = parse_comment(expr)
    assert attrs == {"db_driver": "asyncpg"}
    assert expr.comments is not None
    assert any("regular note" in c for c in expr.comments)


def test_traceparent_format_round_trip() -> None:
    tp = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
    attrs: dict[str, str | None] = {"traceparent": tp}
    expr = sqlglot.parse_one("SELECT 1")
    append_comment(expr, attrs)
    expr2 = sqlglot.parse_one(expr.sql())
    _, parsed = parse_comment(expr2)
    assert parsed["traceparent"] == tp


def test_transformer_appends_static_attrs() -> None:
    transformer = create_sqlcommenter_statement_transformer(
        attributes={"db_driver": "asyncpg", "framework": "litestar"}
    )
    expr = sqlglot.parse_one("SELECT * FROM users")
    expr, params = transformer(expr, {"id": 1})
    sql = expr.sql()
    assert "db_driver='asyncpg'" in sql
    assert "framework='litestar'" in sql
    assert params == {"id": 1}


def test_transformer_empty_attrs_noop() -> None:
    transformer = create_sqlcommenter_statement_transformer(attributes={})
    expr = sqlglot.parse_one("SELECT 1")
    result_expr, _ = transformer(expr, None)
    assert not result_expr.comments


def test_transformer_factory_uses_module_level_callables() -> None:
    noop_transformer = create_sqlcommenter_statement_transformer(attributes={})
    static_transformer = create_sqlcommenter_statement_transformer(attributes={"db_driver": "asyncpg"})
    dynamic_transformer = create_sqlcommenter_statement_transformer(enable_context=True)

    assert type(noop_transformer).__name__ == "_NoOpSQLCommenterTransformer"
    assert type(static_transformer).__name__ == "_StaticSQLCommenterTransformer"
    assert type(dynamic_transformer).__name__ == "_DynamicSQLCommenterTransformer"


def test_transformer_preserves_params() -> None:
    params_in = [1, 2, 3]
    transformer = create_sqlcommenter_statement_transformer(attributes={"key": "val"})
    expr = sqlglot.parse_one("SELECT 1")
    _, params_out = transformer(expr, params_in)
    assert params_out is params_in


def test_transformer_with_traceparent() -> None:
    with patch(
        "sqlspec.core.sqlcommenter.get_trace_context",
        return_value=("0af7651916cd43dd8448eb211c80319c", "b7ad6b7169203331"),
    ):
        transformer = create_sqlcommenter_statement_transformer(
            attributes={"db_driver": "asyncpg"}, enable_traceparent=True
        )
        expr = sqlglot.parse_one("SELECT 1")
        expr, _ = transformer(expr, None)
        sql = expr.sql()
        assert "traceparent=" in sql
        assert "db_driver='asyncpg'" in sql


def test_transformer_traceparent_disabled_by_default() -> None:
    transformer = create_sqlcommenter_statement_transformer(attributes={"db_driver": "asyncpg"})
    expr = sqlglot.parse_one("SELECT 1")
    expr, _ = transformer(expr, None)
    assert "traceparent" not in expr.sql()


def test_transformer_traceparent_no_otel() -> None:
    with patch("sqlspec.core.sqlcommenter.get_trace_context", return_value=(None, None)):
        transformer = create_sqlcommenter_statement_transformer(
            attributes={"db_driver": "asyncpg"}, enable_traceparent=True
        )
        expr = sqlglot.parse_one("SELECT 1")
        expr, _ = transformer(expr, None)
        sql = expr.sql()
        assert "db_driver='asyncpg'" in sql
        assert "traceparent" not in sql


def test_transformer_reads_context_when_enabled() -> None:
    transformer = create_sqlcommenter_statement_transformer(attributes={"db_driver": "asyncpg"}, enable_context=True)
    with SQLCommenterContext.scope({"route": "/users", "framework": "litestar"}):
        expr = sqlglot.parse_one("SELECT 1")
        expr, _ = transformer(expr, None)
        sql = expr.sql()
        assert "db_driver='asyncpg'" in sql
        assert "route='%2Fusers'" in sql
        assert "framework='litestar'" in sql


def test_transformer_context_disabled_by_default() -> None:
    transformer = create_sqlcommenter_statement_transformer(attributes={"db_driver": "asyncpg"})
    with SQLCommenterContext.scope({"route": "/users"}):
        expr = sqlglot.parse_one("SELECT 1")
        expr, _ = transformer(expr, None)
        sql = expr.sql()
        assert "db_driver='asyncpg'" in sql
        assert "route" not in sql


def test_transformer_static_attrs_override_context() -> None:
    transformer = create_sqlcommenter_statement_transformer(attributes={"db_driver": "asyncpg"}, enable_context=True)
    with SQLCommenterContext.scope({"db_driver": "psycopg", "route": "/users"}):
        expr = sqlglot.parse_one("SELECT 1")
        expr, _ = transformer(expr, None)
        sql = expr.sql()
        assert "db_driver='asyncpg'" in sql
        assert "db_driver='psycopg'" not in sql
        assert "route='%2Fusers'" in sql


def test_transformer_coexists_with_existing_comments() -> None:
    transformer = create_sqlcommenter_statement_transformer(attributes={"db_driver": "asyncpg"})
    expr = sqlglot.parse_one("SELECT /* existing */ * FROM users")
    expr, _ = transformer(expr, None)
    sql = expr.sql()
    assert "existing" in sql
    assert "db_driver='asyncpg'" in sql


def test_transformer_coexists_with_hints() -> None:
    transformer = create_sqlcommenter_statement_transformer(attributes={"db_driver": "asyncpg"})
    expr = sqlglot.parse_one("SELECT /*+ IndexScan(t) */ * FROM users")
    expr, _ = transformer(expr, None)
    sql = expr.sql()
    assert "db_driver='asyncpg'" in sql
    assert "INDEXSCAN" in sql.upper()


def test_transformer_includes_correlation_id_when_context_enabled() -> None:
    transformer = create_sqlcommenter_statement_transformer(attributes={"db_driver": "asyncpg"}, enable_context=True)
    with CorrelationContext.context("abc-123"):
        expr = sqlglot.parse_one("SELECT 1")
        expr, _ = transformer(expr, None)
        sql = expr.sql()
        assert "correlation_id='abc-123'" in sql
        assert "db_driver='asyncpg'" in sql


def test_transformer_no_correlation_id_without_context_enabled() -> None:
    transformer = create_sqlcommenter_statement_transformer(attributes={"db_driver": "asyncpg"})
    with CorrelationContext.context("abc-123"):
        expr = sqlglot.parse_one("SELECT 1")
        expr, _ = transformer(expr, None)
        sql = expr.sql()
        assert "correlation_id" not in sql


def test_transformer_no_correlation_id_when_not_set() -> None:
    transformer = create_sqlcommenter_statement_transformer(attributes={"db_driver": "asyncpg"}, enable_context=True)
    expr = sqlglot.parse_one("SELECT 1")
    expr, _ = transformer(expr, None)
    sql = expr.sql()
    assert "correlation_id" not in sql


def test_transformer_explicit_correlation_id_in_context_overrides() -> None:
    transformer = create_sqlcommenter_statement_transformer(enable_context=True)
    with CorrelationContext.context("from-middleware"):
        with SQLCommenterContext.scope({"correlation_id": "explicit-value"}):
            expr = sqlglot.parse_one("SELECT 1")
            expr, _ = transformer(expr, None)
            sql = expr.sql()
            assert "correlation_id='explicit-value'" in sql
            assert "from-middleware" not in sql


def test_context_get_returns_none_by_default() -> None:
    assert SQLCommenterContext.get() is None


def test_context_set_and_get() -> None:
    SQLCommenterContext.set({"route": "/users", "controller": "UserController"})
    try:
        attrs = SQLCommenterContext.get()
        assert attrs is not None
        assert attrs["route"] == "/users"
    finally:
        SQLCommenterContext.set(None)


def test_context_scope_restores_previous() -> None:
    SQLCommenterContext.set({"route": "/outer"})
    try:
        with SQLCommenterContext.scope({"route": "/inner"}):
            attrs = SQLCommenterContext.get()
            assert attrs is not None
            assert attrs["route"] == "/inner"
        attrs = SQLCommenterContext.get()
        assert attrs is not None
        assert attrs["route"] == "/outer"
    finally:
        SQLCommenterContext.set(None)


def test_dynamic_sqlcommenter_context_not_frozen_by_compiled_cache() -> None:
    config = StatementConfig(enable_sqlcommenter=True, sqlcommenter_enable_context=True)

    with SQLCommenterContext.scope({"route": "/first"}):
        first_sql, _ = SQL("SELECT 1", statement_config=config).compile()

    with SQLCommenterContext.scope({"route": "/second"}):
        second_sql, _ = SQL("SELECT 1", statement_config=config).compile()

    assert "route='%2Ffirst'" in first_sql
    assert "route='%2Fsecond'" in second_sql
    assert "route='%2Ffirst'" not in second_sql


def test_dynamic_sqlcommenter_uses_compiled_cache_without_caching_comment() -> None:
    config = StatementConfig(enable_sqlcommenter=True, sqlcommenter_enable_context=True)
    processor = SQLProcessor(config)

    with SQLCommenterContext.scope({"route": "/first"}):
        first_result = processor.compile("SELECT 1")

    with SQLCommenterContext.scope({"route": "/second"}):
        second_result = processor.compile("SELECT 1")

    assert "route='%2Ffirst'" in first_result.compiled_sql
    assert "route='%2Fsecond'" in second_result.compiled_sql
    assert "route='%2Ffirst'" not in second_result.compiled_sql
    assert processor.cache_stats["hits"] == 1
    assert processor.cache_stats["misses"] == 1
    assert processor._last_mru is not None
    assert "route=" not in processor._last_mru[1].compiled_sql


def test_statement_config_enable_sqlcommenter() -> None:
    """Enabling sqlcommenter should add a statement_transformer rather than an output_transformer."""
    config = StatementConfig(
        enable_sqlcommenter=True, sqlcommenter_attributes={"db_driver": "sqlite", "framework": "litestar"}
    )
    assert len(config.statement_transformers) == 1
    assert config.output_transformer is None


def test_statement_config_auto_sets_db_driver_from_dialect() -> None:
    config = StatementConfig(enable_sqlcommenter=True, dialect="postgres")
    assert config.sqlcommenter_attributes is not None
    assert config.sqlcommenter_attributes["db_driver"] == "postgresql"


def test_statement_config_db_driver_not_overridden_when_explicit() -> None:
    config = StatementConfig(
        enable_sqlcommenter=True, dialect="postgres", sqlcommenter_attributes={"db_driver": "custom-pg"}
    )
    assert config.sqlcommenter_attributes is not None
    assert config.sqlcommenter_attributes["db_driver"] == "custom-pg"


def test_statement_config_sqlcommenter_disabled_by_default() -> None:
    config = StatementConfig()
    assert len(config.statement_transformers) == 0


def test_statement_config_sqlcommenter_appends_to_existing_transformers() -> None:
    """The sqlcommenter transformer should append to and coexist with user-provided transformers."""

    def my_transformer(expr: exp.Expr, params: Any) -> tuple[exp.Expr, Any]:
        return expr, params

    config = StatementConfig(
        statement_transformers=[my_transformer],
        enable_sqlcommenter=True,
        sqlcommenter_attributes={"db_driver": "sqlite"},
    )
    assert len(config.statement_transformers) == 2
    assert config.statement_transformers[0] is my_transformer


def test_statement_config_replace_preserves_sqlcommenter() -> None:
    config = StatementConfig(enable_sqlcommenter=True, sqlcommenter_attributes={"db_driver": "sqlite"})
    replaced = config.replace(enable_caching=False)
    assert len(replaced.statement_transformers) == 1


def test_statement_config_enable_sqlcommenter_keeps_has_transformers_false_without_user_transformers() -> None:
    """Enabling sqlcommenter without user statement_transformers must keep _has_transformers False."""
    config = StatementConfig(enable_sqlcommenter=True, sqlcommenter_attributes={"db_driver": "sqlite"})
    assert config._has_transformers is False

    def user_transformer(expr: exp.Expr, params: Any) -> tuple[exp.Expr, Any]:
        return expr, params

    config_with_user = StatementConfig(enable_sqlcommenter=True, statement_transformers=[user_transformer])
    assert config_with_user._has_transformers is True


def test_split_and_strip_sqlcomment_wire_helpers() -> None:
    """Wire-level sqlcommenter helpers split, strip, and append comments without mutating base SQL."""
    commented = append_sqlcomment("SELECT * FROM users;", {"db_driver": "asyncpg", "route": "/users"})
    assert commented == "SELECT * FROM users /* db_driver='asyncpg',route='%2Fusers' */;"
    base_sql, suffix = split_sqlcomment(commented)
    assert base_sql == "SELECT * FROM users;"
    assert suffix == "/* db_driver='asyncpg',route='%2Fusers' */"
    assert strip_sqlcomment(commented) == "SELECT * FROM users;"
    assert split_sqlcomment("SELECT /* not sqlcommenter */ 1") == ("SELECT /* not sqlcommenter */ 1", "")


def test_format_and_append_wire_sqlcomment_refreshes_dynamic_context() -> None:
    """format_wire_sqlcomment and append_wire_sqlcomment replace stale comments with current context."""
    config = StatementConfig(
        enable_sqlcommenter=True,
        sqlcommenter_enable_context=True,
        sqlcommenter_enable_traceparent=True,
        sqlcommenter_attributes={"db_driver": "sqlite"},
    )
    with (
        patch(
            "sqlspec.core.sqlcommenter.get_trace_context",
            return_value=("0af7651916cd43dd8448eb211c80319c", "1111111111111111"),
        ),
        SQLCommenterContext.scope({"route": "/one"}),
    ):
        first = format_wire_sqlcomment("SELECT 1", config)

    with (
        patch(
            "sqlspec.core.sqlcommenter.get_trace_context",
            return_value=("0af7651916cd43dd8448eb211c80319c", "2222222222222222"),
        ),
        SQLCommenterContext.scope({"route": "/two"}),
    ):
        second = format_wire_sqlcomment(first, config)
        with pytest.warns(DeprecationWarning, match=r"append_wire_sqlcomment.*0\.80\.0.*0\.81\.0"):
            direct = append_wire_sqlcomment(
                first, attributes={"db_driver": "sqlite"}, enable_traceparent=True, enable_context=True
            )

    assert "1111111111111111" in first
    assert "route='%2Fone'" in first
    assert "2222222222222222" in second
    assert "1111111111111111" not in second
    assert "route='%2Ftwo'" in second
    assert "route='%2Fone'" not in second
    assert direct == second


def test_rebind_cached_parameters_refreshes_sqlcommenter_comment() -> None:
    """SQL._rebind_cached_parameters refreshes dynamic sqlcommenter comments across parameter rebinds."""
    config = StatementConfig(
        enable_sqlcommenter=True,
        sqlcommenter_enable_context=True,
        sqlcommenter_enable_traceparent=True,
        sqlcommenter_attributes={"db_driver": "sqlite"},
    )
    base_stmt = SQL("SELECT * FROM users WHERE id = :id", {"id": 1}, statement_config=config)
    with (
        patch(
            "sqlspec.core.sqlcommenter.get_trace_context",
            return_value=("0af7651916cd43dd8448eb211c80319c", "aaaaaaaaaaaaaaaa"),
        ),
        SQLCommenterContext.scope({"route": "/alpha"}),
    ):
        first_sql, _ = base_stmt.compile()

    rebound_stmt = base_stmt.copy(parameters={"id": 2})
    with (
        patch(
            "sqlspec.core.sqlcommenter.get_trace_context",
            return_value=("0af7651916cd43dd8448eb211c80319c", "bbbbbbbbbbbbbbbb"),
        ),
        SQLCommenterContext.scope({"route": "/beta"}),
    ):
        second_sql, _ = rebound_stmt.compile()

    assert "aaaaaaaaaaaaaaaa" in first_sql
    assert "route='%2Falpha'" in first_sql
    assert "bbbbbbbbbbbbbbbb" in second_sql
    assert "aaaaaaaaaaaaaaaa" not in second_sql
    assert "route='%2Fbeta'" in second_sql
    assert "route='%2Falpha'" not in second_sql


def test_sqlcommenter_reads_ambient_correlation_context() -> None:
    """CorrelationContext.get() populates correlation_id when enable_correlation_id or enable_context is True."""
    with CorrelationContext.context("req-123"):
        commented = format_wire_sqlcomment("SELECT 1", attributes={"db_driver": "sqlite"}, enable_correlation_id=True)
    assert "correlation_id='req-123'" in commented


def test_enable_sqlcommenter_preserves_stmt_cache_enabled_and_updates_traceparent_per_call() -> None:
    """enable_sqlcommenter=True preserves _stmt_cache_enabled and refreshes traceparent per execution."""
    config = StatementConfig(
        enable_sqlcommenter=True,
        sqlcommenter_enable_context=True,
        sqlcommenter_enable_traceparent=True,
        sqlcommenter_attributes={"db_driver": "sqlite"},
    )
    assert config._has_transformers is False
    stmt = SQL("SELECT 1", statement_config=config)
    with (
        patch(
            "sqlspec.core.sqlcommenter.get_trace_context",
            return_value=("0af7651916cd43dd8448eb211c80319c", "1111111111111111"),
        ),
        CorrelationContext.context("req-one"),
    ):
        sql_one = format_wire_sqlcomment(stmt.compile()[0], config)
    with (
        patch(
            "sqlspec.core.sqlcommenter.get_trace_context",
            return_value=("0af7651916cd43dd8448eb211c80319c", "2222222222222222"),
        ),
        CorrelationContext.context("req-two"),
    ):
        sql_two = format_wire_sqlcomment(stmt.compile()[0], config)
    assert "1111111111111111" in sql_one
    assert "req-one" in sql_one
    assert "2222222222222222" in sql_two
    assert "req-two" in sql_two
    assert "1111111111111111" not in sql_two


def test_equal_sqlcommenter_statement_configs_share_hash_and_pipeline_fingerprint() -> None:
    """Equal sqlcommenter StatementConfigs produce identical hashes and pipeline keys."""
    c1 = StatementConfig(enable_sqlcommenter=True, sqlcommenter_attributes={"app": "api"})
    c2 = StatementConfig(enable_sqlcommenter=True, sqlcommenter_attributes={"app": "api"})
    c3 = StatementConfig(enable_sqlcommenter=True, sqlcommenter_attributes={"app": "worker"})

    assert c1 == c2
    assert hash(c1) == hash(c2)
    assert StatementPipelineRegistry._fingerprint_config(c1) == StatementPipelineRegistry._fingerprint_config(c2)
    assert c1 != c3
    assert StatementPipelineRegistry._fingerprint_config(c1) != StatementPipelineRegistry._fingerprint_config(c3)


@pytest.mark.parametrize(
    ("config", "expected"),
    [
        (StatementConfig(enable_sqlcommenter=False), "SELECT 1"),
        (
            StatementConfig(
                enable_sqlcommenter=True,
                sqlcommenter_attributes={"db_driver": "sqlite"},
                sqlcommenter_enable_context=False,
            ),
            "SELECT 1 /* db_driver='sqlite' */",
        ),
        (
            StatementConfig(
                enable_sqlcommenter=True,
                sqlcommenter_attributes={"db_driver": "sqlite"},
                sqlcommenter_enable_context=True,
            ),
            "SELECT 1 /* correlation_id='test-token-placeholder',db_driver='sqlite',route='%2Fitems' */",
        ),
    ],
    ids=["disabled", "enabled-static-only", "enabled-with-context"],
)
def test_format_wire_sqlcomment_statement_config_fast_path(config: StatementConfig, expected: str) -> None:
    """format_wire_sqlcomment handles real StatementConfig instances via its fast path."""
    with SQLCommenterContext.scope({"route": "/items"}), CorrelationContext.context("test-token-placeholder"):
        result = format_wire_sqlcomment("SELECT 1", config)

    assert result == expected
    assert sqlcommenter_module._STATEMENT_CONFIG_CLS is StatementConfig


def test_format_wire_sqlcomment_statement_config_raises_no_attribute_error() -> None:
    """Warm StatementConfig fast path performs direct slot reads without raising AttributeError."""
    disabled_config = StatementConfig(enable_sqlcommenter=False)
    enabled_config = StatementConfig(
        enable_sqlcommenter=True, sqlcommenter_attributes={"db_driver": "sqlite"}, sqlcommenter_enable_context=False
    )
    format_wire_sqlcomment("SELECT 1", disabled_config)

    attribute_errors: list[tuple[str, str]] = []

    def trace_exceptions(frame: Any, event: str, arg: Any) -> Any:
        if event == "exception" and issubclass(arg[0], AttributeError):
            attribute_errors.append((frame.f_code.co_name, str(arg[1])))
        return trace_exceptions

    sys.settrace(trace_exceptions)
    try:
        assert format_wire_sqlcomment("SELECT 1", disabled_config) == "SELECT 1"
        assert format_wire_sqlcomment("SELECT 1", enabled_config) == "SELECT 1 /* db_driver='sqlite' */"
    finally:
        sys.settrace(None)

    assert attribute_errors == []


@pytest.mark.parametrize(
    ("custom_config", "expected"),
    [
        (
            SimpleNamespace(
                enable_sqlcommenter=True,
                sqlcommenter_attributes={"app": "custom"},
                sqlcommenter_enable_traceparent=False,
                sqlcommenter_enable_context=False,
                sqlcommenter_enable_correlation_id=True,
            ),
            "SELECT 1 /* app='custom',correlation_id='test-token-placeholder' */",
        ),
        (
            SimpleNamespace(
                enable_sqlcommenter=True,
                sqlcommenter_attributes={"app": "custom"},
                sqlcommenter_enable_traceparent=False,
                sqlcommenter_enable_context=False,
                sqlcommenter_enable_correlation_id=False,
            ),
            "SELECT 1 /* app='custom' */",
        ),
        (
            SimpleNamespace(enable_sqlcommenter=True, sqlcommenter_attributes={"app": "custom"}),
            "SELECT 1 /* app='custom' */",
        ),
        (SimpleNamespace(enable_sqlcommenter=False), "SELECT 1"),
        ({"enable_sqlcommenter": True, "sqlcommenter_attributes": {"app": "ignored"}}, "SELECT 1"),
    ],
    ids=[
        "duck-typed-correlation-id",
        "duck-typed-static-only",
        "duck-typed-omitted-context-defaults-false",
        "duck-typed-disabled",
        "dict-config-ignored",
    ],
)
def test_format_wire_sqlcomment_duck_typed_custom_config(custom_config: Any, expected: str) -> None:
    """format_wire_sqlcomment retains getattr fallback for duck-typed custom configs."""
    with CorrelationContext.context("test-token-placeholder"):
        result = format_wire_sqlcomment("SELECT 1", custom_config)

    assert result == expected


@pytest.mark.parametrize(
    ("raw_sql", "expected"),
    [
        ("SELECT 1", "SELECT 1 /* app='new' */"),
        ("SELECT 1;", "SELECT 1 /* app='new' */;"),
        ("SELECT 1 /* app='old' */", "SELECT 1 /* app='new' */"),
        ("SELECT 1 /* app='old' */;", "SELECT 1 /* app='new' */;"),
        ("SELECT /*+ INDEX(t idx) */ 1", "SELECT /*+ INDEX(t idx) */ 1 /* app='new' */"),
    ],
    ids=["plain", "semicolon", "replace-comment", "replace-comment-semicolon", "preserve-hint"],
)
def test_format_wire_and_append_sqlcomment_block_comment_handling(raw_sql: str, expected: str) -> None:
    """Both format_wire_sqlcomment and append_sqlcomment handle SQL with and without block comments."""
    config = StatementConfig(enable_sqlcommenter=True, sqlcommenter_attributes={"app": "new"})

    assert format_wire_sqlcomment(raw_sql, config) == expected
    assert append_sqlcomment(raw_sql, {"app": "new"}) == expected


@requires_patchable_internals
def test_format_wire_and_append_sqlcomment_skip_strip_without_comment_marker(monkeypatch: pytest.MonkeyPatch) -> None:
    """strip_sqlcomment is bypassed when SQL contains no block-comment marker."""
    real_strip = sqlcommenter_module.strip_sqlcomment
    strip_calls = 0

    def spy_strip(sql: str) -> str:
        nonlocal strip_calls
        strip_calls += 1
        return real_strip(sql)

    monkeypatch.setattr(sqlcommenter_module, "strip_sqlcomment", spy_strip)
    config = StatementConfig(enable_sqlcommenter=True, sqlcommenter_attributes={"app": "new"})

    assert format_wire_sqlcomment("SELECT 1", config) == "SELECT 1 /* app='new' */"
    assert append_sqlcomment("SELECT 1", {"app": "new"}) == "SELECT 1 /* app='new' */"
    assert strip_calls == 0

    assert format_wire_sqlcomment("SELECT 1 /* app='old' */", config) == "SELECT 1 /* app='new' */"
    assert append_sqlcomment("SELECT 1 /* app='old' */", {"app": "new"}) == "SELECT 1 /* app='new' */"
    assert strip_calls == 2


def test_format_wire_sqlcomment_lazy_caches_statement_config_cls(monkeypatch: pytest.MonkeyPatch) -> None:
    """_STATEMENT_CONFIG_CLS is lazily populated from sys.modules on first StatementConfig call."""
    monkeypatch.setattr(sqlcommenter_module, "_STATEMENT_CONFIG_CLS", None)

    assert format_wire_sqlcomment("SELECT 1", StatementConfig(enable_sqlcommenter=False)) == "SELECT 1"
    assert sqlcommenter_module._STATEMENT_CONFIG_CLS is StatementConfig


def test_static_sqlcommenter_transformer_returns_copy() -> None:
    """_StaticSQLCommenterTransformer returns a new expression without mutating the input."""
    transformer = create_sqlcommenter_statement_transformer(attributes={"db_driver": "sqlite"})
    expr = sqlglot.parse_one("SELECT 1")
    updated, _ = transformer(expr, None)
    assert updated is not expr
    assert not expr.comments
    assert "db_driver='sqlite'" in updated.sql()


@pytest.mark.parametrize(
    ("raw_sql", "expected"),
    [
        ("SELECT 1 -- trailing note", "SELECT 1 -- trailing note\n/* app='api' */"),
        ("SELECT 1 -- trailing note\n;", "SELECT 1 -- trailing note\n/* app='api' */\n;"),
        ("SELECT '-- not a comment'", "SELECT '-- not a comment' /* app='api' */"),
        ("SELECT 1 /* -- not line */", "SELECT 1 /* -- not line */ /* app='api' */"),
    ],
    ids=["line-comment", "line-comment-before-semi", "quoted-dashes", "block-comment-dashes"],
)
def test_append_comment_handles_trailing_line_comment(raw_sql: str, expected: str) -> None:
    """Trailing unquoted line comments separate appended sqlcommenter blocks with a newline."""
    assert append_sqlcomment(raw_sql, {"app": "api"}) == expected


@pytest.mark.parametrize(
    "comment",
    [
        "filter where status='active'",
        "not a sqlcommenter",
        "key='val' extra prose",
        "foo='bar' and baz='qux'",
        "a='x, foo bar='y'",
    ],
    ids=["prose-with-equals", "plain-text", "trailing-prose", "joined-with-and", "comma-spoof"],
)
def test_user_block_comments_not_stripped_or_parsed_as_sqlcommenter(comment: str) -> None:
    """Ordinary block comments are preserved by strip_sqlcomment, split_sqlcomment, and parse_comment."""
    sql = f"SELECT 1 /* {comment} */"
    assert strip_sqlcomment(sql) == sql
    assert split_sqlcomment(sql) == (sql, "")

    expr = sqlglot.parse_one(sql)
    _, attrs = parse_comment(expr)
    assert attrs == {}
    assert expr.comments is not None
