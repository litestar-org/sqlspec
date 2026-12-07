"""Placeholder scanner grammar behavior: bracket identifiers, nested comments, unterminated literals."""

from typing import Any

import pytest

from sqlspec import SQL
from sqlspec.adapters.adbc.core import get_statement_config as adbc_statement_config
from sqlspec.adapters.asyncpg.core import default_statement_config as asyncpg_config
from sqlspec.adapters.psycopg.core import default_statement_config as psycopg_config
from sqlspec.core import ParameterStyle
from sqlspec.core.parameters import ParameterValidator, _validator, unescape_qmark_operator
from sqlspec.core.parameters._validator import (
    ANSI_PARAMETER_REGEX,
    BRACKET_PARAMETER_REGEX,
    MYSQL_PARAMETER_REGEX,
    PARAMETER_REGEX,
    SNOWFLAKE_PARAMETER_REGEX,
)

NESTED_COMMENT_SQL = "select /* :b ? /* nested :a */ still comment :b */ :a as a, :b as b"


def test_asyncpg_nested_comment_hides_placeholders() -> None:
    compiled_sql, params = SQL(NESTED_COMMENT_SQL, statement_config=asyncpg_config, a="A", b="B").compile()
    assert compiled_sql == "select /* :b ? /* nested :a */ still comment :b */ $1 as a, $2 as b"
    assert tuple(params) == ("A", "B")


def test_psycopg_nested_comment_hides_placeholders() -> None:
    compiled_sql, params = SQL("select /* /* x */ :b */ :a as a", statement_config=psycopg_config, a="A").compile()
    assert compiled_sql == "select /* /* x */ :b */ %s as a"
    assert tuple(params) == ("A",)


@pytest.mark.parametrize(
    ("sql", "expected_sql", "expected_params"),
    [
        ("SELECT 1 AS [x :b], :a AS a", "SELECT 1 AS [x :b], ? AS a", ("A",)),
        ("SELECT [we?ird] AS c, :a AS a, :b AS b", "SELECT [we?ird] AS c, ? AS a, ? AS b", ("A", "B")),
    ],
)
def test_adbc_sqlite_bracket_identifiers_hide_placeholders(
    sql: str, expected_sql: str, expected_params: "tuple[str, ...]"
) -> None:
    config = adbc_statement_config("sqlite")
    named: dict[str, Any] = {"a": "A", "b": "B"}
    if expected_params == ("A",):
        named = {"a": "A"}
    compiled_sql, params = SQL(sql, statement_config=config, **named).compile()
    assert compiled_sql == expected_sql
    assert tuple(params) == expected_params


def test_sqlite_bracket_identifier_executes() -> None:
    from sqlspec.adapters.sqlite import SqliteConfig

    config = SqliteConfig(connection_config={"database": ":memory:"})
    try:
        with config.provide_session() as session:
            rows = session.select("SELECT 1 AS [x ?], ? AS a", "A")
        assert rows == [{"x ?": 1, "a": "A"}]
    finally:
        config.close_pool()


def test_duckdb_nested_comment_executes() -> None:
    from sqlspec.adapters.duckdb import DuckDBConfig

    config = DuckDBConfig(connection_config={"database": ":memory:"})
    try:
        with config.provide_session() as session:
            rows = session.select(NESTED_COMMENT_SQL, a="A", b="B")
        assert rows == [{"a": "A", "b": "B"}]
    finally:
        config.close_pool()


def test_duckdb_list_slice_keeps_placeholders() -> None:
    from sqlspec.adapters.duckdb import DuckDBConfig

    config = DuckDBConfig(connection_config={"database": ":memory:"})
    try:
        with config.provide_session() as session:
            rows = session.select("select [1,2,3][:2] as x, :a as a", a="A")
        assert rows == [{"x": [1, 2], "a": "A"}]
    finally:
        config.close_pool()


@pytest.mark.parametrize("dialect", [None, "mysql", "bigquery", "spanner", "snowflake", "postgres", "sqlite"])
def test_unterminated_literal_hides_trailing_placeholders(dialect: "str | None") -> None:
    validator = ParameterValidator()
    assert validator.extract_parameters("SELECT 'abc ?", dialect=dialect) == []


@pytest.mark.parametrize(
    ("dialect", "expected"), [("postgres", [ParameterStyle.QMARK]), ("duckdb", [ParameterStyle.QMARK]), ("oracle", [])]
)
def test_nested_comments_resume_after_outer_comment(dialect: str, expected: "list[ParameterStyle]") -> None:
    validator = ParameterValidator()
    infos = validator.extract_parameters("select /* /* x */ it's */ ? as a", dialect=dialect)
    assert [info.style for info in infos] == expected


_REGEX_PLACEHOLDER_GROUPS = (
    ("pyformat_named", ParameterStyle.NAMED_PYFORMAT, "pyformat_name"),
    ("pyformat_pos", ParameterStyle.POSITIONAL_PYFORMAT, None),
    ("numeric", ParameterStyle.NUMERIC, "numeric_num"),
    ("named_dollar_param", ParameterStyle.NAMED_DOLLAR, "dollar_param_name"),
    ("positional_colon", ParameterStyle.POSITIONAL_COLON, "colon_num"),
    ("named_colon", ParameterStyle.NAMED_COLON, "colon_name"),
    ("named_at", ParameterStyle.NAMED_AT, "at_name"),
    ("qmark", ParameterStyle.QMARK, None),
)

_SCANNER_EDGE_CASES = [
    ("postgres", "SELECT E'it\\'s :skip' AS s, :ok AS ok"),
    ("oracle", "SELECT Q'[it's :skip]' AS s, NQ'{don't :skip}' AS n, q'' AS e, :ok AS ok"),
    ("oracle", "SELECT :e'x', :q'[y]', :nq'[z]'"),
    ("postgres", "SELECT :123abc, $123abc, :::b, @@@x, ???, a ?| b, a ?& b, a::text, :a::text"),
    ("postgres", "SELECT $$ :skip $$ AS d, $tag$ :skip $tag$ AS t, v$session, price$$$2023, $1$2"),
    ("postgres", "SELECT /*/*/ :still_comment */ :after"),
    ("postgres", "SELECT /* outer /* inner */ :hidden */ :visible"),
    ("postgres", "SELECT 'unterminated :skip"),
    ("postgres", "SELECT 'trailing backslash \\' AS s, :ok"),
    (None, "SELECT 'trailing backslash \\\\' AS s, :ok"),
    ("postgres", "SELECT @SQLSPEC_tmp, @user_id, %(foo)S, %S, %(bar)s, %s"),
    ("postgres", "SELECT :café, :用户, café:skip"),
    ("sqlite", "SELECT [col :skip]], :ok, [1,2,3][:2], :1"),
    ("mysql", "SELECT id FROM t WHERE id = @id AND note = 'it\\'s @skip' # @comment\n AND b = `col @skip`"),
    ("mysql", "SET @x = 1; SELECT @x := @p, @y"),
    ("tsql", "DeClArE @local INT = 1; SELECT @local, @param, [col @skip]"),
    ("snowflake", "SELECT ?, ?, payload:meta:tag, 'x' /* c */ :not_bind, :bind"),
    ("snowflake", "SELECT ?? :bind, @stage/path/file, @%tbl, @~, 'http://example.com' // :comment\n, :ok"),
    ("snowflake", "SELECT $$ :skip $$, $1, $session_var, @@global_var, :real_bind"),
    ("postgres", "SELECT data ? 'key', data ? :k, id = ?"),
]


def _info_tuples(
    sql: str, dialect: "str | None", *, use_native: bool
) -> "list[tuple[str | None, ParameterStyle, int, int, str]]":
    original = _validator._USE_NATIVE_SCAN
    _validator._USE_NATIVE_SCAN = use_native
    try:
        validator = ParameterValidator(cache_max_size=0)
        return [
            (info.name, info.style, info.position, info.ordinal, info.placeholder_text)
            for info in validator.extract_parameters(sql, dialect=dialect)
        ]
    finally:
        _validator._USE_NATIVE_SCAN = original


def _regex_extract_simple(sql: str, dialect: "str | None") -> "list[tuple[str | None, ParameterStyle, int, int, str]]":
    pattern_map = {
        None: PARAMETER_REGEX,
        "oracle": ANSI_PARAMETER_REGEX,
        "sqlite": BRACKET_PARAMETER_REGEX,
        "mysql": MYSQL_PARAMETER_REGEX,
    }
    pattern = pattern_map[dialect]
    results: list[tuple[str | None, ParameterStyle, int, int, str]] = []
    for match in pattern.finditer(sql):
        group_name = match.lastgroup
        if group_name is None:
            continue
        for token_group, style, name_group in _REGEX_PLACEHOLDER_GROUPS:
            if group_name == token_group:
                if style is ParameterStyle.QMARK and _validator._is_qmark_jsonb_operator(sql, match.start(), len(sql)):
                    break
                if style is ParameterStyle.POSITIONAL_COLON and _validator._is_positional_array_slice(
                    sql, match.start()
                ):
                    break
                name = match.group(name_group) if name_group is not None else None
                results.append((name, style, match.start(), len(results), match.group(0)))
                break
    return results


@pytest.mark.parametrize(("dialect", "sql"), _SCANNER_EDGE_CASES)
def test_native_and_regex_trigger_scanners_match(dialect: "str | None", sql: str) -> None:
    native_result = _info_tuples(sql, dialect, use_native=True)
    trigger_result = _info_tuples(sql, dialect, use_native=False)
    assert native_result == trigger_result


@pytest.mark.parametrize(
    ("dialect", "sql"),
    [
        (None, "SELECT 'a\\'b :skip', \"c\\\"d ?\", $$ :skip $$, :a, :1, $1, $name, @p, %(k)s, %s, %(u)S, %S, ?"),
        (None, "SELECT :123abc, $123abc, :::b, @@@x, ???, a ?| b, a ?& b, a::text, :a::text, @SQLSPEC_tmp"),
        (None, "SELECT :café, :用户, café:skip, v$session, price$$$2023, $1$2"),
        (
            "oracle",
            "SELECT Q'[it's :skip]', NQ'{don't :skip}', q'' AS e, E'a\\'b :skip', :e'x', :q'[y]', :nq'[z]', :ok",
        ),
        ("sqlite", "SELECT [col :skip]], [1,2,3][:2], :a, :1, ?"),
        ("mysql", "SELECT id, `col @skip`, 'it\\'s @skip' # @comment\n FROM t WHERE id = @id AND a = :a"),
    ],
)
def test_scanner_matches_exported_regex_constants(dialect: "str | None", sql: str) -> None:
    expected = _regex_extract_simple(sql, dialect)
    assert _info_tuples(sql, dialect, use_native=True) == expected
    assert _info_tuples(sql, dialect, use_native=False) == expected


def test_exported_snowflake_regex_matches_stage_and_comment_tokens() -> None:
    groups = [
        match.lastgroup
        for match in SNOWFLAKE_PARAMETER_REGEX.finditer("SELECT @~, @%tbl, @my_stage/a, // comment\n :bind")
        if match.lastgroup is not None
    ]
    assert "sf_user_stage" in groups
    assert "sf_table_stage" in groups
    assert "sf_named_stage" in groups
    assert "sf_slash_comment" in groups
    assert "named_colon" in groups


@pytest.mark.parametrize("use_native", [True, False])
@pytest.mark.parametrize(
    ("dialect", "sql", "expected_sql"),
    [
        (
            "postgres",
            "SELECT data ?? 'k', '??' AS lit, /* ?? */ data ?? :key",
            "SELECT data ? 'k', '??' AS lit, /* ?? */ data ? :key",
        ),
        ("snowflake", "SELECT data ?? :bind // ??\n", "SELECT data ? :bind // ??\n"),
        ("mysql", "SELECT data ?? @p, `??` # ??\n", "SELECT data ? @p, `??` # ??\n"),
    ],
)
def test_unescape_qmark_operator_both_scanner_modes(
    use_native: bool, dialect: str, sql: str, expected_sql: str
) -> None:
    original = _validator._USE_NATIVE_SCAN
    _validator._USE_NATIVE_SCAN = use_native
    try:
        rendered, _ = unescape_qmark_operator(sql, dialect=dialect)
        assert rendered == expected_sql
    finally:
        _validator._USE_NATIVE_SCAN = original
