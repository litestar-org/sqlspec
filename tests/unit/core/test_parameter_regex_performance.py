"""Performance and edge case tests for PARAMETER_REGEX.

Tests regex efficiency, order dependency, and edge cases across all SQL dialects.
"""

import time

import pytest

from sqlspec.core.parameters import ParameterValidator


def test_oracle_system_views_not_detected_as_parameters() -> None:
    """Verify Oracle system views with $ are not detected as parameters."""
    validator = ParameterValidator()

    test_cases = [
        ("SELECT * FROM v$version", []),
        ("SELECT * FROM v$session WHERE sid = :sid", ["sid"]),
        ("SELECT * FROM v$database, v$instance", []),
        ("SELECT banner FROM v$version WHERE banner LIKE :pattern", ["pattern"]),
        ("SELECT * FROM gv$session WHERE inst_id = :inst", ["inst"]),
    ]

    for sql, expected_params in test_cases:
        params = validator.extract_parameters(sql)
        param_names = [p.name for p in params if p.name is not None]
        assert param_names == expected_params, f"Failed for: {sql}"


def test_sql_server_global_variables_not_detected() -> None:
    """Verify SQL Server @@variables are not detected as parameters."""
    validator = ParameterValidator()

    test_cases = [
        ("SELECT @@VERSION", []),
        ("SELECT @@IDENTITY", []),
        ("SELECT @@ROWCOUNT, @param", ["param"]),
        ("IF @@ERROR <> 0 SELECT @value", ["value"]),
    ]

    for sql, expected_params in test_cases:
        params = validator.extract_parameters(sql)
        param_names = [p.name for p in params if p.name is not None]
        assert param_names == expected_params, f"Failed for: {sql}"


def test_postgres_dollar_quoted_strings_not_detected() -> None:
    """Verify PostgreSQL dollar-quoted strings don't create false parameters."""
    validator = ParameterValidator()

    test_cases = [
        ("SELECT $$hello$$", []),
        ("SELECT $tag$world$tag$", []),
        ("SELECT $$value:123$$, :param", ["param"]),
        ("SELECT $func$SELECT $1$func$, $1", ["1"]),
    ]

    for sql, expected_params in test_cases:
        params = validator.extract_parameters(sql)
        param_names = [p.name for p in params if p.name is not None]
        assert param_names == expected_params, f"Failed for: {sql}"


def test_xml_namespaces_not_detected() -> None:
    """Verify XML namespaces with colons are not detected as parameters."""
    validator = ParameterValidator()

    test_cases = [
        ("SELECT '<xml:element>data</xml:element>'", []),
        ("SELECT '<ns:tag attr=\":value\">' WHERE id = :id", ["id"]),
        ("UPDATE xml SET data = '<schema:table>' WHERE id = :id", ["id"]),
    ]

    for sql, expected_params in test_cases:
        params = validator.extract_parameters(sql)
        param_names = [p.name for p in params if p.name is not None]
        assert param_names == expected_params, f"Failed for: {sql}"


def test_parameter_order_precedence() -> None:
    """Verify parameter detection order is correct."""
    validator = ParameterValidator()

    params = validator.extract_parameters("SELECT :1, :name, :123, :user")
    assert len(params) == 4
    assert params[0].name == "1"
    assert params[1].name == "name"
    assert params[2].name == "123"
    assert params[3].name == "user"


def test_mixed_identifiers_and_parameters() -> None:
    """Test SQL with identifiers that contain parameter-like characters."""
    validator = ParameterValidator()

    test_cases = [
        ("SELECT * FROM user$data WHERE id = :id", ["id"]),
        ("SELECT * FROM price@2023 WHERE amount > @amount", ["amount"]),
        ("SELECT * FROM log:entry WHERE time = :time", ["time"]),
        ("SELECT user$id, :param FROM table", ["param"]),
        ("SELECT @column, @@VERSION, @param FROM t", ["column", "param"]),
    ]

    for sql, expected_params in test_cases:
        params = validator.extract_parameters(sql)
        param_names = [p.name for p in params if p.name is not None]
        assert param_names == expected_params, f"Failed for: {sql}"


def test_all_dialect_parameter_styles() -> None:
    """Comprehensive test of all supported parameter styles."""
    validator = ParameterValidator()

    dialect_tests = {
        "qmark": ("SELECT * FROM t WHERE a = ? AND b = ?", [None, None]),
        "numeric": ("SELECT * FROM t WHERE a = $1 AND b = $2", ["1", "2"]),
        "named_dollar": ("SELECT * FROM t WHERE a = $foo AND b = $bar", ["foo", "bar"]),
        "named_colon": ("SELECT * FROM t WHERE a = :foo AND b = :bar", ["foo", "bar"]),
        "positional_colon": ("SELECT * FROM t WHERE a = :1 AND b = :2", ["1", "2"]),
        "named_at": ("SELECT * FROM t WHERE a = @foo AND b = @bar", ["foo", "bar"]),
        "pyformat_named": ("SELECT * FROM t WHERE a = %(foo)s AND b = %(bar)s", ["foo", "bar"]),
        "pyformat_pos": ("SELECT * FROM t WHERE a = %s AND b = %s", [None, None]),
    }

    for style, (sql, expected) in dialect_tests.items():
        params = validator.extract_parameters(sql)
        param_names = [p.name for p in params]
        assert param_names == expected, f"Failed for {style}: {sql}"


def test_regex_performance_on_large_sql() -> None:
    """Benchmark regex performance on large SQL statements."""
    validator = ParameterValidator()

    large_sql = "SELECT * FROM t WHERE " + " AND ".join([f"col{i} = :param{i}" for i in range(1000)])

    start = time.perf_counter()
    params = validator.extract_parameters(large_sql)
    elapsed = time.perf_counter() - start

    assert len(params) == 1000
    assert elapsed < 2.0, f"Regex took too long: {elapsed:.4f}s"
    first_stats = validator.cache_stats()
    assert first_stats["misses"] == 1
    assert first_stats["hits"] == 0

    params_cached = validator.extract_parameters(large_sql)

    assert len(params_cached) == 1000
    second_stats = validator.cache_stats()
    assert second_stats["misses"] == 1
    assert second_stats["hits"] == 1


def test_no_catastrophic_backtracking() -> None:
    """Ensure regex doesn't have catastrophic backtracking."""
    validator = ParameterValidator()

    pathological_cases = [
        "SELECT '" + ("x" * 10000) + "'",
        "SELECT price" + ("$" * 1000) + "2023",
        "SELECT '" + ("::" * 1000) + "'",
    ]

    for sql in pathological_cases:
        start = time.perf_counter()
        validator.extract_parameters(sql)
        elapsed = time.perf_counter() - start
        assert elapsed < 2.0, f"Pathological case too slow: {elapsed:.4f}s"


def test_edge_case_empty_and_whitespace() -> None:
    """Test edge cases with empty strings and whitespace."""
    validator = ParameterValidator()

    test_cases = [
        ("", []),
        ("   ", []),
        ("SELECT :param", ["param"]),
        ("SELECT   :param1  ,  :param2  ", ["param1", "param2"]),
        ("-- comment :not_param\nSELECT :param", ["param"]),
    ]

    for sql, expected in test_cases:
        params = validator.extract_parameters(sql)
        param_names = [p.name for p in params if p.name is not None]
        assert param_names == expected, f"Failed for: {sql!r}"


def test_unicode_and_special_characters() -> None:
    """Test parameter detection with Unicode and special characters."""
    validator = ParameterValidator()

    test_cases = [
        ("SELECT :café FROM table", ["café"]),
        ("SELECT :用户 FROM table", ["用户"]),
        ("SELECT :Москва FROM table", ["Москва"]),
        ("SELECT :param_123 FROM table", ["param_123"]),
    ]

    for sql, expected in test_cases:
        params = validator.extract_parameters(sql)
        param_names = [p.name for p in params if p.name is not None]
        assert param_names == expected, f"Failed for: {sql}"


def test_snowflake_quote_escape_stress_keeps_only_real_parameter() -> None:
    validator = ParameterValidator(cache_max_size=0)
    sql = "SELECT '" + ("it''s \\\" :hidden ? " * 5000) + "', :id FROM @%sales // ? :ignored"
    started = time.perf_counter()
    parameters = validator.extract_parameters(sql, dialect="snowflake")
    elapsed = time.perf_counter() - started
    assert [parameter.name for parameter in parameters] == ["id"]
    assert elapsed < 2.0


def test_snowflake_spaced_paths_keep_linear_scan_and_real_bind() -> None:
    validator = ParameterValidator(cache_max_size=0)
    sql = "SELECT " + ", ".join(["payload /* field */ :region"] * 2000) + " FROM events WHERE id = :id"
    started = time.perf_counter()
    parameters = validator.extract_parameters(sql, dialect="snowflake")
    elapsed = time.perf_counter() - started
    assert [parameter.name for parameter in parameters] == ["id"]
    assert elapsed < 2.0


@pytest.mark.parametrize(
    ("sql", "dialect"),
    [
        ("SELECT :p " + "/* a " * 8000, None),
        ("SELECT :p " + "/* a " * 8000, "postgres"),
        ("SELECT :p " + "/* a " * 8000, "mysql"),
        ("SELECT :p " + "/* a " * 8000, "snowflake"),
        ("SELECT :p " + "".join(f"$t{index}$ x " for index in range(5000)), "postgres"),
        ("SELECT :p " + "q'[ a " * 6000, "oracle"),
        ("SELECT " + "a ? 'x' " * 5000, "postgres"),
    ],
    ids=[
        "unclosed_comment_default",
        "unclosed_comment_pg",
        "unclosed_comment_mysql",
        "unclosed_comment_sf",
        "unclosed_dollar_pg",
        "unclosed_q_oracle",
        "qmark_operands_pg",
    ],
)
def test_unterminated_spans_scan_in_linear_time(sql: str, dialect: "str | None") -> None:
    """Repeated unterminated comment and literal openers do not rescan the remaining text."""
    validator = ParameterValidator(cache_max_size=0)

    start = time.perf_counter()
    validator.extract_parameters(sql, dialect=dialect)
    elapsed = time.perf_counter() - start

    assert elapsed < 2.0


@pytest.mark.parametrize(
    "dialect", [None, "mysql", "bigquery", "spanner", "snowflake", "postgres", "sqlite", "tsql", "oracle", "duckdb"]
)
@pytest.mark.parametrize("opener", ['"\\', "'\\", "[ ", "/* /*"])
def test_unterminated_quote_openers_scan_in_linear_time(opener: str, dialect: "str | None") -> None:
    """Repeated unterminated quote and bracket openers finish in bounded time on every grammar."""
    validator = ParameterValidator(cache_max_size=0)
    sql = "SELECT " + opener * 16000 + "?"

    start = time.perf_counter()
    validator.extract_parameters(sql, dialect=dialect)
    elapsed = time.perf_counter() - start

    assert elapsed < 2.0


@pytest.mark.parametrize(
    ("style_template", "expected_count", "dialect"),
    [
        ("col{i} = ?", 1000, "sqlite"),
        ("col{i} = :param{i}", 1000, "postgres"),
        ("col{i} = ${n}", 1000, "postgres"),
        ("col{i} = %s", 1000, "mysql"),
        ("col{i} = %(param{i})s", 1000, "postgres"),
    ],
    ids=["qmark", "named_colon", "numeric_dollar", "positional_pyformat", "named_pyformat"],
)
def test_zero_quote_fast_path_performance_on_large_sql(style_template: str, expected_count: int, dialect: str) -> None:
    """Zero-quote single-sigil queries extract 1000 placeholders cleanly and quickly."""
    validator = ParameterValidator(cache_max_size=0)
    sql = "SELECT * FROM t WHERE " + " AND ".join(
        style_template.format(i=idx, n=idx + 1) for idx in range(expected_count)
    )

    start = time.perf_counter()
    params = validator.extract_parameters(sql, dialect=dialect)
    elapsed = time.perf_counter() - start

    assert len(params) == expected_count
    assert [p.ordinal for p in params] == list(range(expected_count))
    assert elapsed < 2.0
