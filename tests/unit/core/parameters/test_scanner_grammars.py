"""Placeholder scanner grammar behavior: bracket identifiers, nested comments, unterminated literals."""

import re
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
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
    ("bigquery", "SELECT '''don't @fake''', \"\"\"don\"t @fake\"\"\", '''a \\''' @fake''' WHERE id = @real"),
    ("spanner", "SELECT '''don't @fake''', \"\"\"don\"t @fake\"\"\", '''a \\''' @fake''' WHERE id = @real"),
    ("sqlite", "SELECT `col?1`, `col:2`, `col``?3` FROM t WHERE id = ?"),
    ("databricks", "SELECT `col?1`, `col:2`, `col``?3` FROM t WHERE id = ?"),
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


@pytest.mark.parametrize("use_native", [True, False])
@pytest.mark.parametrize(
    ("dialect", "sql", "expected"),
    [
        ("bigquery", "SELECT '''don't @fake''' WHERE id = @real", ["real"]),
        ("spanner", 'SELECT """don"t @fake""" WHERE id = @real', ["real"]),
        ("bigquery", "SELECT '''a \\''' @fake''' WHERE id = @real", ["real"]),
        ("spanner", 'SELECT """a \\""" @fake""" WHERE id = @real', ["real"]),
        ("sqlite", "SELECT `col?1`, `col:2`, `col``?3` FROM t WHERE id = ?", [None]),
        ("databricks", "SELECT `col?1`, `col:2`, `col``?3` FROM t WHERE id = ?", [None]),
    ],
    ids=[
        "bigquery-triple-single",
        "spanner-triple-double",
        "bigquery-escaped-triple-single",
        "spanner-escaped-triple-double",
        "sqlite-backtick",
        "databricks-backtick",
    ],
)
def test_googlesql_triple_quotes_and_backtick_identifiers(
    use_native: bool, dialect: str, sql: str, expected: list[str | None]
) -> None:
    """GoogleSQL triple-quoted strings and SQLite/Databricks backtick identifiers hide fake placeholders."""
    original = _validator._USE_NATIVE_SCAN
    _validator._USE_NATIVE_SCAN = use_native
    try:
        infos = ParameterValidator(cache_max_size=0).extract_parameters(sql, dialect=dialect)
        assert [info.name for info in infos] == expected
    finally:
        _validator._USE_NATIVE_SCAN = original


def _full_scan_tuples(
    sql: str, dialect: "str | None", *, use_native: bool
) -> "list[tuple[str | None, ParameterStyle, int, int, str]]":
    original = _validator._USE_NATIVE_SCAN
    _validator._USE_NATIVE_SCAN = use_native
    try:
        scanner = _validator._resolve_scanner(dialect)
        params = _validator._scan_parameters(sql, scanner, frozenset())
        return [(info.name, info.style, info.position, info.ordinal, info.placeholder_text) for info in params]
    finally:
        _validator._USE_NATIVE_SCAN = original


_SINGLE_SIGIL_ZERO_QUOTE_CASES = [
    ("SELECT * FROM users WHERE a = ? AND b = ?", None),
    ("SELECT ?", "postgres"),
    ("SELECT data ? ?", "postgres"),
    ("SELECT ? ?", "postgres"),
    ("SELECT data ?   ?   ?", "postgres"),
    ("SELECT * FROM users WHERE a = :foo AND b = :bar", None),
    ("SELECT :1, :2, :123abc, :_private, :café, :用户, café:skip, a:b, foo:bar, :", "postgres"),
    ("SELECT * FROM users WHERE a = $1 AND b = $2", "postgres"),
    ("SELECT $1, $20, $123abc, $1$2, v$session, price$$$2023, v$1, $", "postgres"),
    ("SELECT $1, $2 FROM t", "mysql"),
    ("SELECT * FROM users WHERE a = %s AND b = %S", "postgres"),
    ("SELECT * FROM users WHERE a = %(foo)s AND b = %(bar)S", "postgres"),
    ("SELECT a % b, %s1, %s_x, %sé, %%s, %", "postgres"),
]


@pytest.mark.parametrize(("sql", "dialect"), _SINGLE_SIGIL_ZERO_QUOTE_CASES)
def test_zero_quote_fast_path_matches_full_scanner_both_modes(sql: str, dialect: "str | None") -> None:
    """Single-sigil zero-quote queries match full native and interpreted scanner output byte-for-byte."""
    full_native = _full_scan_tuples(sql, dialect, use_native=True)
    full_interpreted = _full_scan_tuples(sql, dialect, use_native=False)
    assert full_native == full_interpreted
    assert _info_tuples(sql, dialect, use_native=True) == full_native
    assert _info_tuples(sql, dialect, use_native=False) == full_interpreted


_FAST_PATH_GUARD_EDGE_CASES = [
    ("postgres", "SELECT $body$ $1 $body$", []),
    ("postgres", "SELECT $$ $1 $$", []),
    ("postgres", "SELECT $tag$hello$tag$", []),
    ("postgres", "SELECT $1, $body$ $2 $body$", [("1", ParameterStyle.NUMERIC, "$1")]),
    (
        "postgres",
        "SELECT $foo, $bar",
        [("foo", ParameterStyle.NAMED_DOLLAR, "$foo"), ("bar", ParameterStyle.NAMED_DOLLAR, "$bar")],
    ),
    (
        "mysql",
        "SELECT $body$ $1 $body$",
        [
            ("body", ParameterStyle.NAMED_DOLLAR, "$body"),
            ("1", ParameterStyle.NUMERIC, "$1"),
            ("body", ParameterStyle.NAMED_DOLLAR, "$body"),
        ],
    ),
    ("postgres", "SELECT a:b, foo:bar, _x:y, col1:2, :real", [("real", ParameterStyle.NAMED_COLON, ":real")]),
    ("postgres", "SELECT arr[1:2], matrix[1:2][3:4], :param", [("param", ParameterStyle.NAMED_COLON, ":param")]),
    ("postgres", "SELECT payload ? :key", [("key", ParameterStyle.NAMED_COLON, ":key")]),
    ("postgres", "SELECT payload ? $1", [("1", ParameterStyle.NUMERIC, "$1")]),
    ("postgres", "SELECT payload ? 'key'", []),
    ("postgres", "SELECT payload ? ?", [(None, ParameterStyle.QMARK, "?")]),
    ("postgres", "SELECT payload ?| array['a']", []),
    ("postgres", "SELECT payload ?& array['a']", []),
    ("postgres", "SELECT payload ?? 'k'", []),
    ("postgres", "SELECT a::text, :b::int, :::c", [("b", ParameterStyle.NAMED_COLON, ":b")]),
    ("postgres", "SELECT 'a ? b', ?", [(None, ParameterStyle.QMARK, "?")]),
    ("postgres", 'SELECT "col :x", :y', [("y", ParameterStyle.NAMED_COLON, ":y")]),
    ("mysql", "SELECT `col ?`, ?", [(None, ParameterStyle.QMARK, "?")]),
    ("postgres", "SELECT -- :skip\n :ok", [("ok", ParameterStyle.NAMED_COLON, ":ok")]),
    ("postgres", "SELECT /* :skip */ :ok", [("ok", ParameterStyle.NAMED_COLON, ":ok")]),
    ("mysql", "SELECT # :skip\n :ok", [("ok", ParameterStyle.NAMED_COLON, ":ok")]),
    ("postgres", "SELECT E'it\\'s :skip', :ok", [("ok", ParameterStyle.NAMED_COLON, ":ok")]),
    ("oracle", "SELECT Q'[it's :skip]', NQ'{don't :skip}', :ok", [("ok", ParameterStyle.NAMED_COLON, ":ok")]),
]


@pytest.mark.parametrize(("dialect", "sql", "expected"), _FAST_PATH_GUARD_EDGE_CASES)
def test_fast_path_guard_preserves_dialect_edge_cases(
    dialect: str, sql: str, expected: "list[tuple[str | None, ParameterStyle, str]]"
) -> None:
    """Dollar quotes, identifier colons, array slices, JSONB, casts, quotes, and comments never mis-trigger fast paths."""
    native = _info_tuples(sql, dialect, use_native=True)
    interpreted = _info_tuples(sql, dialect, use_native=False)
    assert native == interpreted
    assert [(name, style, text) for name, style, _, _, text in native] == expected


@pytest.mark.parametrize(
    "export_name",
    [
        "ANSI_PARAMETER_REGEX",
        "BRACKET_PARAMETER_REGEX",
        "MYSQL_PARAMETER_REGEX",
        "PARAMETER_REGEX",
        "SNOWFLAKE_PARAMETER_REGEX",
    ],
)
def test_lazy_parameter_regex_exports_return_cached_singletons(export_name: str) -> None:
    """Each exported ``*_PARAMETER_REGEX`` resolves lazily to a cached ``re.Pattern`` singleton."""
    first = getattr(_validator, export_name)
    second = getattr(_validator, export_name)
    assert isinstance(first, re.Pattern)
    assert first is second


def test_lazy_parameter_regex_unknown_attribute_raises_attribute_error() -> None:
    """Accessing an unknown attribute on ``_validator`` raises ``AttributeError``."""
    with pytest.raises(AttributeError):
        getattr(_validator, "NONEXISTENT_PARAMETER_REGEX")


def test_lazy_parameter_regex_not_compiled_on_cold_import() -> None:
    """Cold import of ``_validator`` defers compilation of all five ``*_PARAMETER_REGEX`` exports."""
    script = """
import re
import sqlspec.core.parameters._validator as validator_mod

names = (
    "ANSI_PARAMETER_REGEX",
    "BRACKET_PARAMETER_REGEX",
    "MYSQL_PARAMETER_REGEX",
    "PARAMETER_REGEX",
    "SNOWFLAKE_PARAMETER_REGEX",
)
for name in names:
    assert name not in vars(validator_mod), f"{name} eagerly materialized on import"
for name in names:
    first = getattr(validator_mod, name)
    second = getattr(validator_mod, name)
    assert isinstance(first, re.Pattern)
    assert first is second
    assert name in vars(validator_mod)
try:
    getattr(validator_mod, "DOES_NOT_EXIST")
except AttributeError:
    pass
else:
    raise AssertionError("Expected AttributeError for unknown attribute")
"""
    completed = subprocess.run([sys.executable, "-c", script], check=False, capture_output=True, text=True)
    assert completed.returncode == 0, completed.stderr


def test_parameter_validator_atomic_mru_and_normalized_dialect_cache_sharing() -> None:
    """Atomic 3-tuple MRU hits repeated ``(sql, dialect)`` while normalized dialects share one cache entry."""
    validator = ParameterValidator(cache_max_size=2)
    sql = "SELECT * FROM users WHERE id = $1 AND status = $2"

    first = validator.extract_parameters(sql, dialect="PostgreSQL")
    assert validator.cache_stats() == {"hits": 0, "misses": 1, "size": 1, "max_size": 2}

    second = validator.extract_parameters(sql, dialect="PostgreSQL")
    assert second is first
    assert validator.cache_stats() == {"hits": 1, "misses": 1, "size": 1, "max_size": 2}

    third = validator.extract_parameters(sql, dialect="postgres")
    assert third is first
    assert validator.cache_stats() == {"hits": 2, "misses": 1, "size": 1, "max_size": 2}

    fourth = validator.extract_parameters(sql, dialect="postgres")
    assert fourth is first
    assert validator.cache_stats() == {"hits": 3, "misses": 1, "size": 1, "max_size": 2}

    sql_two = "SELECT * FROM orders WHERE id = :order_id"
    sql_three = "SELECT * FROM items WHERE id = ?"
    validator.extract_parameters(sql_two, dialect="postgres")
    assert validator.cache_stats()["size"] == 2

    validator.extract_parameters(sql, dialect="postgres")
    validator.extract_parameters(sql_three, dialect="sqlite")
    assert validator.cache_stats()["size"] == 2

    before_hits = validator.cache_stats()["hits"]
    before_misses = validator.cache_stats()["misses"]
    assert validator.extract_parameters(sql, dialect="postgres") is first
    assert validator.cache_stats()["hits"] == before_hits + 1
    assert validator.cache_stats()["misses"] == before_misses

    validator.extract_parameters(sql_two, dialect="postgres")
    assert validator.cache_stats()["misses"] == before_misses + 1


def test_parameter_validator_mru_survives_concurrent_thread_reads() -> None:
    """Concurrent multi-threaded ``extract_parameters`` calls never observe torn MRU entries."""
    validator = ParameterValidator(cache_max_size=16)
    workloads = [
        ("SELECT * FROM t1 WHERE a = ? AND b = ?", "sqlite", [None, None]),
        ("SELECT * FROM t2 WHERE a = $1 AND b = $2", "postgres", ["1", "2"]),
        ("SELECT * FROM t3 WHERE a = :x AND b = :y", "PostgreSQL", ["x", "y"]),
        ("SELECT * FROM t4 WHERE a = %s AND b = %(k)s", "mysql", [None, "k"]),
    ]

    def _run_worker(worker_id: int) -> bool:
        for step in range(80):
            sql, dialect, expected_names = workloads[(worker_id + step) % len(workloads)]
            params = validator.extract_parameters(sql, dialect=dialect)
            if [param.name for param in params] != expected_names:
                return False
        return True

    with ThreadPoolExecutor(max_workers=8) as executor:
        results = list(executor.map(_run_worker, range(8)))

    assert all(results)
    assert validator.cache_stats()["hits"] > 0
