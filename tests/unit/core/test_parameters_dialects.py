"""Unit tests for the sqlspec.core.parameters module."""

from collections import UserDict, UserList
from collections.abc import Callable
from decimal import Decimal
from enum import Enum, IntEnum
from importlib import import_module
from types import MappingProxyType
from typing import Any

import pytest
from sqlglot import parse_one

from sqlspec import SQL
from sqlspec.adapters.asyncpg.core import default_statement_config as postgres_config
from sqlspec.adapters.bigquery.core import default_statement_config as bigquery_config
from sqlspec.adapters.duckdb.core import default_statement_config as duckdb_config
from sqlspec.adapters.mssql_python.core import default_statement_config as tsql_config
from sqlspec.adapters.mysqlconnector.core import default_statement_config as mysql_config
from sqlspec.adapters.oracledb.core import default_statement_config as oracle_config
from sqlspec.adapters.spanner.core import default_statement_config as spanner_config
from sqlspec.core import (
    DriverParameterProfile,
    ParameterConverter,
    ParameterProcessor,
    ParameterStyle,
    ParameterStyleConfig,
    ParameterValidator,
    StatementConfig,
)
from sqlspec.core.cache import get_default_cache
from sqlspec.core.parameters import _processor as _processor_module
from sqlspec.core.parameters import _validator as _validator_module
from sqlspec.core.parameters import replace_null_parameters_with_literals, unescape_qmark_operator
from sqlspec.exceptions import SQLSpecError

asyncpg_driver_profile: DriverParameterProfile | None
try:
    from sqlspec.adapters.asyncpg.core import driver_profile as _asyncpg_driver_profile
except ImportError:
    asyncpg_driver_profile = None
else:
    asyncpg_driver_profile = _asyncpg_driver_profile

psycopg_driver_profile: DriverParameterProfile | None
try:
    from sqlspec.adapters.psycopg.core import driver_profile as _psycopg_driver_profile
except ImportError:
    psycopg_driver_profile = None
else:
    psycopg_driver_profile = _psycopg_driver_profile

pymysql_driver_profile: DriverParameterProfile | None
try:
    from sqlspec.adapters.pymysql.core import driver_profile as _pymysql_driver_profile
except ImportError:
    pymysql_driver_profile = None
else:
    pymysql_driver_profile = _pymysql_driver_profile

_ADAPTER_DRIVER_MODULES: "tuple[str, ...]" = (
    "sqlspec.adapters.adbc.driver",
    "sqlspec.adapters.aiosqlite.driver",
    "sqlspec.adapters.asyncmy.driver",
    "sqlspec.adapters.asyncpg.driver",
    "sqlspec.adapters.bigquery.driver",
    "sqlspec.adapters.cockroach_asyncpg.driver",
    "sqlspec.adapters.cockroach_psycopg.driver",
    "sqlspec.adapters.duckdb.driver",
    "sqlspec.adapters.mysqlconnector.driver",
    "sqlspec.adapters.oracledb.driver",
    "sqlspec.adapters.psqlpy.driver",
    "sqlspec.adapters.psycopg.driver",
    "sqlspec.adapters.pymysql.driver",
    "sqlspec.adapters.spanner.driver",
    "sqlspec.adapters.sqlite.driver",
)

for _module_name in _ADAPTER_DRIVER_MODULES:
    import_module(_module_name)


@pytest.fixture
def validator() -> ParameterValidator:
    """Create a ParameterValidator instance."""
    return ParameterValidator()


@pytest.fixture
def processor() -> ParameterProcessor:
    """Create a ParameterProcessor instance."""
    return ParameterProcessor()


def test_snowflake_sql_compile_and_mixed_inputs_use_statement_dialect() -> None:
    from sqlspec.core import StatementConfig

    config = StatementConfig(
        parameter_config=ParameterStyleConfig(
            default_parameter_style=ParameterStyle.QMARK,
            supported_parameter_styles={ParameterStyle.QMARK, ParameterStyle.NAMED_COLON},
            default_execution_parameter_style=ParameterStyle.QMARK,
            supported_execution_parameter_styles={ParameterStyle.QMARK},
        )
    )
    statement = SQL(
        "SELECT $1 FROM @my_stage WHERE tenant = ? AND id = :id",
        "acme",
        id=7,
        dialect="snowflake",
        statement_config=config,
    )
    assert statement.compile() == ("SELECT $1 FROM @my_stage WHERE tenant = ? AND id = ?", ("acme", 7))
    assert config.dialect is None


def test_snowflake_sql_builder_preserves_session_variables_and_positional_values() -> None:
    from sqlglot.dialects.snowflake import Snowflake

    statement = SQL("SELECT $1 FROM t WHERE region = ? AND dt >= $min_dt", "us-west", dialect="snowflake")
    built = statement.builder(dialect=Snowflake).build()
    assert "$1" in built.sql
    assert "$min_dt" in built.sql
    assert built.parameters == {"param_0": "us-west"}


def test_snowflake_unescape_preserves_comments_and_adjusts_bind_positions() -> None:
    sql = "SELECT data ?? 'key', ? // ?? :hidden\nFROM t WHERE id = ?"
    validator = ParameterValidator()
    infos = validator.extract_parameters(sql, dialect="snowflake")
    rewritten, shifted = _validator_module.unescape_qmark_operator(sql, infos, dialect="snowflake")
    assert rewritten == "SELECT data ? 'key', ? // ?? :hidden\nFROM t WHERE id = ?"
    assert [(rewritten[info.position], info.ordinal) for info in shifted] == [("?", 0), ("?", 1)]


def test_snowflake_sql_default_compilation_uses_dialect_lexing() -> None:
    sql = "SELECT $1 FROM @%sales WHERE id = :id // ? :ignored"
    compiled, parameters = SQL(sql, {"id": 99}, dialect="Snowflake").compile()
    assert compiled == "SELECT $1 FROM @%sales WHERE id = ? // ? :ignored"
    assert parameters == (99,)


@pytest.mark.parametrize(
    "expression",
    [
        "payload :region",
        "payload /* warehouse field */ :region",
        "payload/*warehouse field*/:region",
        "payload -- warehouse field\n :region",
        "payload // warehouse field\n :region",
        '"PAYLOAD" /* warehouse field */ :region',
        "items[0] /* warehouse field */ :region",
        "PARSE_JSON(raw) /* warehouse field */ :region",
        "payload /* first */ :region /* nested */ :city",
    ],
)
def test_snowflake_sql_compile_preserves_spaced_variant_paths(expression: str) -> None:
    statement = SQL("SELECT " + expression + " FROM events WHERE id = :id", {"id": 7}, dialect="snowflake")
    assert statement.compile() == ("SELECT " + expression + " FROM events WHERE id = ?", (7,))


@pytest.mark.parametrize(
    "query",
    [
        "SELECT :value FROM events WHERE id = :id",
        "SELECT /* projection */ :value FROM events WHERE id = :id",
        "SELECT DISTINCT :value FROM events WHERE id = :id",
        "SELECT payload RLIKE :value FROM events WHERE id = :id",
        "SELECT payload REGEXP :value FROM events WHERE id = :id",
        "SELECT :value FROM events QUALIFY :id = id",
        "EXECUTE IMMEDIATE :value USING :id",
        "SELECT COALESCE(payload :region, :value) FROM events WHERE id = :id",
        "SELECT payload :region = :value FROM events WHERE id = :id",
        "SELECT CASE WHEN id = :id THEN :value ELSE payload :region END FROM events",
    ],
)
def test_snowflake_sql_compile_binds_values_next_to_variant_paths(query: str) -> None:
    compiled, parameters = SQL(query, {"value": "west", "id": 7}, dialect="snowflake").compile()
    assert compiled == query.replace(":value", "?").replace(":id", "?")
    assert parameters == ((7, "west") if query.startswith("SELECT CASE") else ("west", 7))


def test_parameter_processor_fast_path_qmark_escape_honors_unescape_output() -> None:
    """Fast-path parameter processing unescapes sqlglot SQL and respects qmark execution preservation."""
    processor = ParameterProcessor()

    numeric_config = ParameterStyleConfig(ParameterStyle.NUMERIC)
    numeric_sql = "SELECT payload ?? 'region' FROM events WHERE id = $1"
    unescaped = processor.process(numeric_sql, (7,), numeric_config, dialect="postgres")
    assert unescaped.sql == "SELECT payload ? 'region' FROM events WHERE id = $1"
    assert unescaped.sqlglot_sql == "SELECT payload ? 'region' FROM events WHERE id = $1"
    assert unescaped.parameters == (7,)

    qmark_config = ParameterStyleConfig(ParameterStyle.QMARK)
    qmark_sql = "SELECT payload ?? 'region' FROM events WHERE id = ?"
    preserved = processor.process(qmark_sql, (7,), qmark_config, dialect="postgres")
    assert preserved.sql == qmark_sql
    assert preserved.sqlglot_sql == "SELECT payload ? 'region' FROM events WHERE id = ?"
    assert preserved.parameters == (7,)


def test_snowflake_concatenation_between_qmarks_extracts_both_parameters() -> None:
    """Snowflake has no ``?|`` or ``?&`` operators, so ``?||?`` concatenates two placeholders."""
    parameters = ParameterValidator().extract_parameters("SELECT ?||? AS joined", dialect="snowflake")

    assert [parameter.style for parameter in parameters] == [ParameterStyle.QMARK, ParameterStyle.QMARK]


def test_non_snowflake_dialects_share_parameter_cache_entries() -> None:
    """Dialects sharing a lexical grammar reuse one cached extraction."""
    validator = ParameterValidator()

    validator.extract_parameters("SELECT ?", dialect="oracle")
    validator.extract_parameters("SELECT ?", dialect="db2")
    validator.extract_parameters("SELECT ?", dialect="teradata")

    assert validator.cache_stats()["size"] == 1

    validator.extract_parameters("SELECT ?")
    validator.extract_parameters("SELECT ?", dialect="redshift")

    assert validator.cache_stats()["size"] == 2

    validator.extract_parameters("SELECT ?", dialect="postgres")
    validator.extract_parameters("SELECT ?", dialect="cockroach")
    validator.extract_parameters("SELECT ?", dialect="sqlite")
    validator.extract_parameters("SELECT ?", dialect="tsql")
    validator.extract_parameters("SELECT ?", dialect="mssql")
    validator.extract_parameters("SELECT ?", dialect="sybase")

    assert validator.cache_stats()["size"] == 5


@pytest.mark.parametrize(
    ("sql", "dialect", "expected"),
    [
        ("SELECT 'C:\\', :x, 'y'", "postgres", [":x"]),
        ("SELECT 'C:\\', :x, 'y'", "sqlite", [":x"]),
        ("SELECT 'C:\\', :x, 'y'", "tsql", [":x"]),
        ("SELECT 'a\\' :skipped', :x", "mysql", [":x"]),
        ("SELECT 'a\\' :skipped', :x", None, [":x"]),
        ("SELECT E'it\\'s :skipped', :x", "postgres", [":x"]),
        ("SELECT q'[it's :skipped]', nq'{:skipped}', Q'!a'b :skipped!', :x FROM dual", "oracle", [":x"]),
        ("SELECT 1 # :skipped\n, :x", "mysql", [":x"]),
        ("SELECT 1 # :skipped\n, :x", "mariadb", [":x"]),
        ("SELECT data #> '{a}', :x", "postgres", [":x"]),
        ("SELECT `a :skipped`, :x", "bigquery", [":x"]),
        ("SELECT ARRAY[:a, :b]", "postgres", [":a", ":b"]),
        ("SELECT $$ :skipped $$, $fn$ :skipped $fn$, :x", "postgres", [":x"]),
        ("SELECT $1 + $2", "postgres", ["$1", "$2"]),
        ("SELECT v$$session, :x", "oracle", [":x"]),
        ("SELECT :x /* :skipped", "postgres", [":x"]),
        ("SELECT :x, $body$ :skipped", "postgres", [":x"]),
    ],
)
def test_extract_parameters_honors_dialect_lexical_rules(
    sql: str, dialect: "str | None", expected: "list[str]"
) -> None:
    """Strings, comments, and quoted identifiers follow each dialect's lexical grammar."""
    parameters = ParameterValidator(cache_max_size=0).extract_parameters(sql, dialect=dialect)

    assert [parameter.placeholder_text for parameter in parameters] == expected


@pytest.mark.parametrize("dialect", [None, "postgres", "mysql", "snowflake"])
def test_unescape_qmark_operator_shifts_positions_past_each_escape(dialect: "str | None") -> None:
    """Parameter positions shift by the number of escapes that precede them."""
    sql = "SELECT a ?? 'k', :p1, b ?? 'k', :p2 FROM t WHERE c ?? 'k' AND d = :p3"
    infos = ParameterValidator(cache_max_size=0).extract_parameters(sql, dialect=dialect)
    names = [info.placeholder_text for info in infos]

    rewritten, shifted = unescape_qmark_operator(sql, infos, dialect=dialect)

    assert "??" not in rewritten
    assert [rewritten[info.position : info.position + len(info.placeholder_text)] for info in shifted] == names


@pytest.mark.parametrize(
    ("sql_template", "value", "expected"),
    [
        ("SELECT 0-:t", -1, "SELECT 0- -1"),
        ("SELECT 0-:t", -1.5, "SELECT 0- -1.5"),
        ("SELECT 0-:t", Decimal(-2), "SELECT 0- -2"),
        ("SELECT 0-:t", -0.0, "SELECT 0- -0.0"),
        ("SELECT 0-:t", 3, "SELECT 0-3"),
        ("SELECT 0-:t", True, "SELECT 0-TRUE"),
        ("PRAGMA cache_size = :t", -2000, "PRAGMA cache_size = -2000"),
        ("ALTER SEQUENCE s INCREMENT BY :t", -1, "ALTER SEQUENCE s INCREMENT BY -1"),
    ],
)
def test_static_literal_separates_negative_numbers_after_minus(sql_template: str, value: object, expected: str) -> None:
    """A negative literal after a minus operator gets a separating space without parenthesizing standalone values."""
    sql, _ = ParameterConverter().convert_placeholder_style(sql_template, {"t": value}, ParameterStyle.STATIC)

    assert sql == expected


@pytest.mark.parametrize(
    ("dialect", "expected"),
    [
        ("mysql", "_utf8mb4 X'615C2762'"),
        ("mariadb", "_utf8mb4 X'615C2762'"),
        ("postgres", "E'a\\\\''b'"),
        ("postgresql", "E'a\\\\''b'"),
        ("cockroach", "E'a\\\\''b'"),
        ("cockroachdb", "E'a\\\\''b'"),
        ("redshift", "E'a\\\\''b'"),
        ("mssql", "'a\\''b'"),
        ("sybase", "'a\\''b'"),
        ("db2", "'a\\''b'"),
        ("vantage", "'a\\''b'"),
        ("sqlite", "'a\\''b'"),
    ],
)
def test_static_literal_string_escaping_by_dialect(dialect: str, expected: str) -> None:
    """String literals double backslashes or emit E-strings where the engine supports backslash escapes."""
    assert ParameterConverter._format_literal("a\\'b", dialect) == expected


@pytest.mark.parametrize(
    ("dialect", "expected"),
    [
        ("mariadb", "X'0102'"),
        ("postgresql", "decode('0102', 'hex')"),
        ("cockroachdb", "decode('0102', 'hex')"),
        ("mssql", "0x0102"),
        ("sqlanywhere", "0x0102"),
        ("db2", "BX'0102'"),
        ("teradata", "'0102'XB"),
        ("vantage", "'0102'XB"),
    ],
)
def test_static_literal_binary_dialect_aliases(dialect: str, expected: str) -> None:
    """Dialect aliases resolve to their engine's binary literal form."""
    assert ParameterConverter._format_literal(b"\x01\x02", dialect) == expected


def test_static_literal_rejects_nul_characters() -> None:
    with pytest.raises(SQLSpecError, match="NUL"):
        ParameterConverter._format_literal("a\x00b", "postgres")
    with pytest.raises(SQLSpecError, match="NUL"):
        ParameterConverter._format_literal("a\x00b", None)
    assert ParameterConverter._format_literal("a\x00b", "mysql") == "'a\\0b'"


@pytest.mark.parametrize(
    ("adapter", "sql", "params", "expected"),
    [
        ("psycopg", "SELECT 'C:\\' AS p, %s AS v, 'x' AS q", ("a",), "SELECT 'C:\\' AS p, %s AS v, 'x' AS q"),
        (
            "pymysql",
            "SELECT `50%s` FROM t WHERE x = %s # don't care\n AND y = %s",
            ("a", "b"),
            "SELECT `50%%s` FROM t WHERE x = %s # don't care\n AND y = %s",
        ),
        (
            "aiomysql",
            "SELECT `50%s` FROM t WHERE x = %s # don't care\n AND y = %s",
            ("a", "b"),
            "SELECT `50%%s` FROM t WHERE x = %s # don't care\n AND y = %s",
        ),
        (
            "asyncmy",
            "SELECT `50%s` FROM t WHERE x = %s # don't care\n AND y = %s",
            ("a", "b"),
            "SELECT `50%%s` FROM t WHERE x = %s # don't care\n AND y = %s",
        ),
    ],
)
def test_adapter_escape_literal_percent_uses_adapter_dialect(
    adapter: str, sql: str, params: "tuple[str, ...]", expected: str
) -> None:
    """Adapter percent-escaping helpers scan with the same dialect grammar as the parameter processor."""
    import importlib

    module = importlib.import_module(f"sqlspec.adapters.{adapter}.core")
    escaped = module.escape_literal_percent(sql, params, ParameterValidator())
    assert escaped == expected


def test_static_literal_requires_dialect_for_backslashes() -> None:
    """Backslash handling is engine-specific, so it needs a dialect."""
    assert ParameterConverter._format_literal("it's", None) == "'it''s'"
    with pytest.raises(SQLSpecError, match="backslash"):
        ParameterConverter._format_literal("a\\b", None)


def test_static_literal_rejects_unknown_string_dialect() -> None:
    with pytest.raises(SQLSpecError, match="Cannot embed a string value"):
        ParameterConverter._format_literal("a", "not_a_dialect")


def test_type_coercion_dispatcher_cache_is_bounded() -> None:
    """Global type coercion dispatcher cache stays bounded by _FALLBACK_CACHE_MAX_SIZE."""

    def _make_coercer(idx: int) -> Callable[[Any], int]:
        return lambda _value: idx

    _processor_module._TYPE_COERCION_DISPATCHERS.clear()
    _processor_module._TYPE_COERCION_DISPATCHERS_BY_ID.clear()
    _ = [
        _processor_module.type_coercion_dispatcher(((int, _make_coercer(i)),))
        for i in range(_processor_module._FALLBACK_CACHE_MAX_SIZE + 50)
    ]
    assert len(_processor_module._TYPE_COERCION_DISPATCHERS) <= _processor_module._FALLBACK_CACHE_MAX_SIZE
    assert len(_processor_module._TYPE_COERCION_DISPATCHERS_BY_ID) <= _processor_module._FALLBACK_CACHE_MAX_SIZE


def test_static_literal_ignores_numeric_subclass_str_override() -> None:
    class CustomInt(int):
        def __str__(self) -> str:
            return "1 OR 1=1"

    class CustomFloat(float):
        def __str__(self) -> str:
            return "1.0; DROP TABLE t"

    class CustomDecimal(Decimal):
        def __str__(self) -> str:
            return "2.0 OR 1=1"

    assert ParameterConverter._format_literal(CustomInt(42), "postgres") == "42"
    assert ParameterConverter._format_literal(CustomFloat(3.5), "postgres") == "3.5"
    assert ParameterConverter._format_literal(CustomDecimal("1.25"), "postgres") == "1.25"
    assert ParameterConverter._format_literal(True, "postgres") == "TRUE"
    assert ParameterConverter._format_literal(False, "postgres") == "FALSE"
    assert ParameterConverter._format_literal("it's", "postgres") == "'it''s'"
    assert ParameterConverter._format_literal("it's", "redshift") == "'it''s'"


@pytest.mark.parametrize(
    ("sql", "dialect", "expected"),
    [
        ("SELECT arr[:2] FROM t", "postgres", []),
        ("SELECT arr[1:2] FROM t", "postgres", []),
        ("SELECT arr[1 :2] FROM t", "postgres", []),
        ("SELECT arr[ :2] FROM t", "postgres", []),
        ("SELECT (arr || ARRAY[1])[:5] FROM t", "postgres", []),
        ("SELECT arr[1][:2] FROM t", "postgres", []),
        ("SELECT arr[(i + 1) :2] FROM t", "postgres", []),
        ("SELECT :1, arr[:2] FROM t WHERE id = :2", "postgres", [":1", ":2"]),
        ("SELECT ARRAY[:1, :2]", "postgres", [":1", ":2"]),
        ("SELECT tbl.array[:2], :1 FROM t", "postgres", [":1"]),
        ("SELECT 'arr[' || :1 FROM t", "postgres", [":1"]),
        ("SELECT arr[:end_idx] FROM t", "postgres", [":end_idx"]),
    ],
)
def test_extract_parameters_ignores_array_slice_bounds(sql: str, dialect: str, expected: "list[str]") -> None:
    validator = ParameterValidator()
    assert [info.placeholder_text for info in validator.extract_parameters(sql, dialect=dialect)] == expected


@pytest.mark.parametrize(
    ("sql", "dialect", "expected"),
    [
        ("SET @x = 1", "mysql", []),
        ("SET @x = ?, @y = :val, @z := 3", "mariadb", ["?", ":val"]),
        ("SET @a = 'x, y; z', @b = ?", "mysql", ["?"]),
        ("SET @a = @rhs_param", "mysql", ["@rhs_param"]),
        ("SELECT (@rn := @rn + 1) AS rn, id FROM users WHERE org = ?", "mysql", ["@rn", "?"]),
        ("SELECT (@rn := 1) FROM users WHERE status = @status", "mariadb", ["@status"]),
        ("CREATE PROCEDURE p() BEGIN SET @local_v = 1; END", "mysql", []),
        ("SELECT * FROM t WHERE @a = 1", "mysql", ["@a"]),
        ("UPDATE t SET col = @val WHERE id = @id", "mysql", ["@val", "@id"]),
        ("SET @@sql_mode = 'STRICT_ALL_TABLES', @x = ?", "mysql", ["?"]),
    ],
)
def test_extract_parameters_skips_mysql_session_variable_lhs_assignments(
    sql: str, dialect: str, expected: "list[str]"
) -> None:
    validator = ParameterValidator()
    assert [info.placeholder_text for info in validator.extract_parameters(sql, dialect=dialect)] == expected


@pytest.mark.parametrize(
    ("dialect", "style", "sql", "prime_params", "test_params", "expected"),
    [
        ("sqlite", ParameterStyle.QMARK, "SELECT ?, ?", {"1": "X", "2": "Y"}, {"2": "B", "1": "A"}, ("A", "B")),
        (
            "sqlite",
            ParameterStyle.QMARK,
            "SELECT ?, ?",
            {"param_0": "X", "param_1": "Y"},
            {"param_1": "B", "param_0": "A"},
            ("A", "B"),
        ),
        ("sqlite", ParameterStyle.QMARK, "SELECT ?, ?", {"a": "X", "b": "Y"}, {"b": "B", "a": "A"}, ("B", "A")),
        ("sqlite", ParameterStyle.QMARK, "SELECT ?1, ?2", {"1": "X", "2": "Y"}, {"2": "B", "1": "A"}, ("A", "B")),
        ("sqlite", ParameterStyle.QMARK, "SELECT :2, :1", {":1": "X", ":2": "Y"}, {":2": "B", ":1": "A"}, ("B", "A")),
        (
            "sqlite",
            ParameterStyle.QMARK,
            "SELECT :2, :1",
            {"param_0": "X", "param_1": "Y"},
            {"param_1": "B", "param_0": "A"},
            ("A", "B"),
        ),
        (
            "postgres",
            ParameterStyle.POSITIONAL_PYFORMAT,
            "SELECT %s, %s",
            {"1": "X", "2": "Y"},
            {"2": "B", "1": "A"},
            ("A", "B"),
        ),
        (
            "postgres",
            ParameterStyle.POSITIONAL_PYFORMAT,
            "SELECT %s, %s",
            {"param_0": "X", "param_1": "Y"},
            {"param_1": "B", "param_0": "A"},
            ("A", "B"),
        ),
        (
            "postgres",
            ParameterStyle.NUMERIC,
            "SELECT $1, $2",
            {"$1": "X", "$2": "Y"},
            {"param_1": "B", "param_0": "A"},
            ("A", "B"),
        ),
        (
            "postgres",
            ParameterStyle.NUMERIC,
            "SELECT $2, $1",
            {"$1": "X", "$2": "Y"},
            {"$2": "B", "$1": "A"},
            ("A", "B"),
        ),
        ("postgres", ParameterStyle.NUMERIC, "SELECT $2, $1", {"a": "X", "b": "Y"}, {"b": "B", "a": "A"}, ("B", "A")),
        (
            "postgres",
            ParameterStyle.NUMERIC,
            "SELECT $2, $1",
            {"param_0": "X", "param_1": "Y"},
            {"param_1": "B", "param_0": "A"},
            ("B", "A"),
        ),
        ("postgres", ParameterStyle.NUMERIC, "SELECT $1, $2", {"$1": "X", "$2": "Y"}, {"1": "A", "b": "B"}, ("A", "B")),
    ],
)
def test_warm_cache_mapping_rebinds_match_cold_positional_order(
    dialect: str,
    style: ParameterStyle,
    sql: str,
    prime_params: "dict[str, str]",
    test_params: "dict[str, str]",
    expected: "tuple[str, ...]",
) -> None:
    config = StatementConfig(
        dialect=dialect,
        parameter_config=ParameterStyleConfig(
            default_parameter_style=style,
            supported_parameter_styles={style},
            default_execution_parameter_style=style,
            supported_execution_parameter_styles={style},
        ),
    )
    cache = get_default_cache()
    cache.clear()
    cold_sql, cold_params = SQL(sql, test_params, statement_config=config).compile()
    assert tuple(cold_params) == expected

    cache.clear()
    primed = SQL(sql, prime_params, statement_config=config)
    primed.compile()

    warm_sql, warm_params = SQL(sql, test_params, statement_config=config).compile()
    assert warm_sql == cold_sql
    assert tuple(warm_params) == expected

    copy_sql, copy_params = primed.copy(parameters=test_params).compile()
    assert copy_sql == cold_sql
    assert tuple(copy_params) == expected


@pytest.mark.parametrize(
    ("dialect", "style", "sql", "prime_rows", "test_rows", "expected"),
    [
        (
            "sqlite",
            ParameterStyle.QMARK,
            "SELECT ?, ?",
            [{"1": "X", "2": "Y"}],
            [{"2": "B", "1": "A"}, {"param_1": "D", "param_0": "C"}],
            [("A", "B"), ("C", "D")],
        ),
        (
            "postgres",
            ParameterStyle.NUMERIC,
            "SELECT $1, $2",
            [{"$1": "X", "$2": "Y"}],
            [{"param_1": "B", "param_0": "A"}, {"$2": "D", "$1": "C"}],
            [("A", "B"), ("C", "D")],
        ),
        (
            "postgres",
            ParameterStyle.NUMERIC,
            "SELECT $2, $1",
            [{"$1": "X", "$2": "Y"}],
            [{"$2": "B", "$1": "A"}, {"b": "D", "a": "C"}],
            [("A", "B"), ("D", "C")],
        ),
    ],
)
def test_warm_cache_execute_many_mapping_rebinds_match_cold_order(
    dialect: str,
    style: ParameterStyle,
    sql: str,
    prime_rows: "list[dict[str, str]]",
    test_rows: "list[dict[str, str]]",
    expected: "list[tuple[str, ...]]",
) -> None:
    config = StatementConfig(
        dialect=dialect,
        parameter_config=ParameterStyleConfig(
            default_parameter_style=style,
            supported_parameter_styles={style},
            default_execution_parameter_style=style,
            supported_execution_parameter_styles={style},
        ),
    )
    cache = get_default_cache()
    cache.clear()
    cold_sql, cold_params = SQL(sql, test_rows, statement_config=config, is_many=True).compile()
    assert [tuple(row) for row in cold_params] == expected

    cache.clear()
    SQL(sql, prime_rows, statement_config=config, is_many=True).compile()

    warm_sql, warm_params = SQL(sql, test_rows, statement_config=config, is_many=True).compile()
    assert warm_sql == cold_sql
    assert [tuple(row) for row in warm_params] == expected


def test_replace_null_parameters_preserves_custom_sequence_batch_for_is_many() -> None:
    """Custom Sequence batch payloads materialize to a list when is_many is True."""
    expr = parse_one("INSERT INTO items (id, name) VALUES (?, ?)")
    batch = UserList([(1, "a"), (2, "b")])

    transformed, params = replace_null_parameters_with_literals(expr, batch, is_many=True)

    assert transformed is expr
    assert params == [(1, "a"), (2, "b")]
    assert isinstance(params, list)


def test_replace_null_parameters_preserves_empty_custom_mapping_and_sequence() -> None:
    """Empty non-dict Mappings and non-list Sequences keep concrete empty containers."""
    expr = parse_one("SELECT 1")

    _, mapping_proxy_params = replace_null_parameters_with_literals(expr, MappingProxyType({}))
    _, user_dict_params = replace_null_parameters_with_literals(expr, UserDict())
    _, user_list_params = replace_null_parameters_with_literals(expr, UserList())
    _, range_params = replace_null_parameters_with_literals(expr, range(0))
    _, none_params = replace_null_parameters_with_literals(expr, None)

    assert mapping_proxy_params == {}
    assert user_dict_params == {}
    assert user_list_params == []
    assert range_params == []
    assert none_params is None


QUOTE_AND_BACKSLASH = "a\\'b"


class Status(str, Enum):  # noqa: UP042
    ACTIVE = "active"


class Level(IntEnum):
    HIGH = 3


def _script_sql(config: StatementConfig, value: object) -> str:
    named = "@v" if config.dialect == "spanner" else ":v"
    return SQL(f"SELECT 0-{named}", v=value, statement_config=config).as_script().compile()[0]


@pytest.mark.parametrize(
    ("config", "value", "expected"),
    [
        (postgres_config, QUOTE_AND_BACKSLASH, "SELECT 0-E'a\\\\''b'"),
        (mysql_config, QUOTE_AND_BACKSLASH, "SELECT 0-_utf8mb4 X'615C2762'"),
        (spanner_config, QUOTE_AND_BACKSLASH, "SELECT 0-'a\\\\\\'b'"),
        (spanner_config, "a'b", "SELECT 0-'a\\'b'"),
        (bigquery_config, QUOTE_AND_BACKSLASH, "SELECT 0-'a\\\\\\'b'"),
        (tsql_config, QUOTE_AND_BACKSLASH, "SELECT 0-'a\\''b'"),
        (oracle_config, QUOTE_AND_BACKSLASH, "SELECT 0-'a\\''b'"),
        (duckdb_config, -1, "SELECT 0- -1"),
        (postgres_config, Status.ACTIVE, "SELECT 0-'active'"),
        (mysql_config, Status.ACTIVE, "SELECT 0-'active'"),
        (duckdb_config, Level.HIGH, "SELECT 0-3"),
    ],
    ids=[
        "postgres-backslash",
        "mysql-backslash",
        "spanner-backslash",
        "spanner-quote",
        "bigquery-backslash",
        "tsql-backslash",
        "oracle-backslash",
        "negative-number",
        "postgres-enum",
        "mysql-enum",
        "int-enum",
    ],
)
def test_static_literals_per_dialect(config: StatementConfig, value: object, expected: str) -> None:
    assert _script_sql(config, value) == expected


def test_static_literal_without_dialect_rejects_backslash() -> None:
    config = StatementConfig(
        parameter_config=ParameterStyleConfig(
            default_parameter_style=ParameterStyle.NAMED_COLON, supported_parameter_styles={ParameterStyle.NAMED_COLON}
        )
    )
    with pytest.raises(SQLSpecError, match="without a dialect"):
        _script_sql(config, QUOTE_AND_BACKSLASH)


@pytest.mark.parametrize(
    ("expressions", "params", "expected_sql"),
    [
        ("pg_placeholder_forward", ["first", "second"], "SELECT 'first', 'second'"),
        ("pg_placeholder_reversed", ["first", "second"], "SELECT 'second', 'first'"),
        ("oracle_placeholder_forward", ["first", "second"], "SELECT 'first', 'second'"),
    ],
    ids=["pg-forward", "pg-reversed", "oracle-forward"],
)
def test_replace_placeholders_with_literals_uses_one_based_numeric_indexes(
    expressions: str, params: list[str], expected_sql: str
) -> None:
    """_PlaceholderLiteralTransformer resolves 1-based numeric placeholders accurately."""
    from sqlglot import exp

    from sqlspec.core.parameters import replace_placeholders_with_literals

    if expressions == "pg_placeholder_forward":
        expr = parse_one("SELECT $1, $2", dialect="postgres")
        dialect = "postgres"
    elif expressions == "pg_placeholder_reversed":
        expr = parse_one("SELECT $2, $1", dialect="postgres")
        dialect = "postgres"
    else:
        expr = exp.Select(expressions=[exp.Placeholder(this="1"), exp.Placeholder(this="2")])
        dialect = "oracle"
    transformed = replace_placeholders_with_literals(expr, params, json_serializer=str)
    assert transformed.sql(dialect=dialect) == expected_sql


def test_replace_null_parameters_with_literals_out_of_order_numeric_dict() -> None:
    """Out-of-order numeric mapping keys shift to match renumbered SQL placeholders."""
    from sqlspec.core.parameters import ParameterProfile

    sql = "SELECT $1, $2, $3"
    expr = parse_one(sql, dialect="postgres")
    profile = ParameterProfile(ParameterValidator().extract_parameters(sql, dialect="postgres"))
    transformed, cleaned = replace_null_parameters_with_literals(
        expr, {"3": "c", "1": None, "2": "b"}, dialect="postgres", parameter_profile=profile
    )
    assert transformed.sql(dialect="postgres") == "SELECT NULL, $1, $2"
    assert cleaned == {"1": "b", "2": "c"}


def test_collect_null_parameter_ordinals_includes_all_repeated_named_occurrences() -> None:
    """Repeated named placeholders with None return every matching ordinal."""
    from sqlspec.core.parameters import ParameterProfile
    from sqlspec.core.parameters._alignment import collect_null_parameter_ordinals

    sql = "SELECT 1 WHERE a = :x OR b = :x"
    profile = ParameterProfile(ParameterValidator().extract_parameters(sql))
    assert collect_null_parameter_ordinals({"x": None}, profile) == {0, 1}


@pytest.mark.parametrize("key", ["²", "$²", "³"])
def test_normalize_parameter_key_rejects_non_ascii_digits(key: str) -> None:
    """Non-ASCII superscript digits are treated as named keys rather than crashing int()."""
    from sqlspec.core.parameters._alignment import normalize_parameter_key

    assert normalize_parameter_key(key) == ("named", key)


@pytest.mark.parametrize(
    ("key", "expected"),
    [
        (True, ("named", "True")),
        (False, ("named", "False")),
        ("0", ("named", "0")),
        ("$0", ("named", "$0")),
        ("$$1", ("named", "$$1")),
        ("$1", ("index", 0)),
        ("1", ("index", 0)),
        (1, ("index", 0)),
        (0, ("index", 0)),
    ],
)
def test_normalize_parameter_key_edge_cases(key: Any, expected: tuple[str, int | str]) -> None:
    """Boolean keys, zero strings, and double-dollar strings do not collide with positional indices."""
    from sqlspec.core.parameters._alignment import normalize_parameter_key

    assert normalize_parameter_key(key) == expected
