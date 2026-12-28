"""Unit tests for the sqlspec.core.parameters module."""

from decimal import Decimal
from importlib import import_module
from typing import Any

import pytest
import sqlglot

from sqlspec import SQL
from sqlspec.core import (
    DriverParameterProfile,
    ParameterConverter,
    ParameterProcessor,
    ParameterProfile,
    ParameterStyle,
    ParameterStyleConfig,
    ParameterValidator,
    build_statement_config_from_profile,
    get_driver_profile,
)
from sqlspec.core.parameters import _alignment as _alignment_module
from sqlspec.core.parameters import _converter as _converter_module
from sqlspec.core.parameters import _processor as _processor_module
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

_CONVERTER_COMPILED = (_converter_module.__file__ or "").endswith((".so", ".pyd"))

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
def converter() -> ParameterConverter:
    """Create a ParameterConverter instance."""
    return ParameterConverter()


@pytest.fixture
def processor() -> ParameterProcessor:
    """Create a ParameterProcessor instance."""
    return ParameterProcessor()


def test_fallback_mapping_alias_precedence(converter: ParameterConverter) -> None:
    """Exact name > placeholder_text > param_keys (numeric) > param_{ord} > str(ord+1) > keys[ord]."""
    info = converter.validator.extract_parameters("SELECT * FROM t WHERE a = :name")
    param = info[0]

    val1, ok1, _ = converter._lookup_parameter_value(param, {"name": "exact", ":name": "placeholder"}, [])
    assert ok1 is True and val1 == "exact"

    val2, ok2, _ = converter._lookup_parameter_value(param, {":name": "placeholder", "param_0": "param_ord"}, [])
    assert ok2 is True and val2 == "placeholder"

    val3, ok3, _ = converter._lookup_parameter_value(param, {"param_0": "param_ord", "1": "one"}, [])
    assert ok3 is True and val3 == "param_ord"

    val4, ok4, _ = converter._lookup_parameter_value(param, {"1": "one", "fallback": "ordered"}, [])
    assert ok4 is True and val4 == "one"

    val5, ok5, _ = converter._lookup_parameter_value(param, {"fallback": "ordered"}, [])
    assert ok5 is True and val5 == "ordered"

    _, values = converter.convert_placeholder_style(
        "SELECT * FROM t WHERE a = $1", {"col_a": "aliased", "param_0": "param_ord"}, ParameterStyle.QMARK
    )
    assert values == ("param_ord",)


def test_preserved_many_batches_keep_identity_and_validate_positional_targets() -> None:
    """Preserve-many preserves row container identity while validating missing parameters in order."""
    processor = ParameterProcessor(cache_max_size=0, validator_cache_max_size=0)
    config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.NAMED_COLON,
        default_execution_parameter_style=ParameterStyle.NUMERIC,
        supported_parameter_styles={ParameterStyle.NAMED_COLON, ParameterStyle.NUMERIC},
        supported_execution_parameter_styles={ParameterStyle.NUMERIC},
        preserve_original_params_for_many=True,
    )
    rows = [{"a": 1, "b": 2}, {"a": 3, "b": 4}]
    result = processor.process("INSERT INTO t (a, b) VALUES (:a, :b)", rows, config, is_many=True)
    assert result.parameters == [(1, 2), (3, 4)]

    tuple_rows = ({"a": 1, "b": 2}, {"a": 3, "b": 4})
    result_tuple = processor.process("INSERT INTO t (a, b) VALUES (:a, :b)", tuple_rows, config, is_many=True)
    assert result_tuple.parameters == ((1, 2), (3, 4))

    missing_rows = [{"a": 1, "b": 2}, {"a": 3}]
    with pytest.raises(SQLSpecError, match="Missing named parameter\\(s\\): b"):
        processor.process("INSERT INTO t (a, b) VALUES (:a, :b)", missing_rows, config, is_many=True)

    named_config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.NAMED_COLON,
        default_execution_parameter_style=ParameterStyle.NAMED_AT,
        supported_parameter_styles={ParameterStyle.NAMED_COLON, ParameterStyle.NAMED_AT},
        supported_execution_parameter_styles={ParameterStyle.NAMED_AT},
        preserve_original_params_for_many=True,
    )
    named_result = processor.process("INSERT INTO t (a, b) VALUES (@a, @b)", rows, named_config, is_many=True)
    assert named_result.sql == "INSERT INTO t (a, b) VALUES (@a, @b)"
    assert named_result.parameters is rows


@pytest.mark.skipif(
    _CONVERTER_COMPILED, reason="interpreted subclass cannot override mypyc-compiled ParameterConverter methods"
)
def test_preserved_many_batches_keep_identity_with_overridden_converter() -> None:
    """An injected converter override still returns the caller's batch by identity."""

    class CustomConverter(ParameterConverter):
        def convert_placeholder_style(self, *args: Any, **kwargs: Any) -> tuple[str, Any]:
            return super().convert_placeholder_style(*args, **kwargs)

    processor = ParameterProcessor(converter=CustomConverter(), cache_max_size=0, validator_cache_max_size=0)
    config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.NAMED_COLON,
        default_execution_parameter_style=ParameterStyle.NUMERIC,
        supported_parameter_styles={ParameterStyle.NAMED_COLON, ParameterStyle.NUMERIC},
        supported_execution_parameter_styles={ParameterStyle.NUMERIC},
        preserve_original_params_for_many=True,
    )
    rows = [{"a": 1, "b": 2}, {"a": 3, "b": 4}]
    result = processor.process("INSERT INTO t (a, b) VALUES (:a, :b)", rows, config, is_many=True)
    assert result.sql == "INSERT INTO t (a, b) VALUES ($1, $2)"
    assert result.parameters == [(1, 2), (3, 4)]

    with pytest.raises(SQLSpecError, match="Missing named parameter\\(s\\): b"):
        processor.process("INSERT INTO t (a, b) VALUES (:a, :b)", [{"a": 1, "b": 2}, {"a": 3}], config, is_many=True)


def test_static_execution_style_outside_script_compilation_is_rejected(processor: ParameterProcessor) -> None:
    """STATIC reaching execution conversion raises instead of embedding batch rows."""
    config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.NAMED_COLON,
        default_execution_parameter_style=ParameterStyle.STATIC,
        supported_parameter_styles={ParameterStyle.NAMED_COLON},
        supported_execution_parameter_styles={ParameterStyle.STATIC},
        needs_static_script_compilation=True,
    )
    with pytest.raises(ValueError, match="Unsupported target parameter style"):
        processor.process("INSERT INTO t (a) VALUES (:a)", [{"a": 1}, {"a": 2}], config, is_many=True)


def test_static_embedding_evaluates_right_to_left(converter: ParameterConverter) -> None:
    """Static parameter embedding resolves right-to-left to preserve token positions."""
    sql = "SELECT :first, :long_parameter_name, :first"
    params = {"first": "A", "long_parameter_name": "B"}
    (result_sql, result_params) = converter.convert_placeholder_style(sql, params, ParameterStyle.STATIC)
    assert result_sql == "SELECT 'A', 'B', 'A'"
    assert result_params is None

    types_sql = "SELECT :a, :b, :c, :d, :e"
    types_params = {"a": None, "b": True, "c": 42, "d": 3.14, "e": "it's"}
    (result_types, _) = converter.convert_placeholder_style(types_sql, types_params, ParameterStyle.STATIC)
    assert result_types == "SELECT NULL, TRUE, 42, 3.14, 'it''s'"


def test_parameter_pipeline_executes_on_sqlite_duckdb_and_reuses_warm_cache(processor: ParameterProcessor) -> None:
    """Filled SQL executes on SQLite and DuckDB, and warm cache reuse yields fresh values."""
    import sqlite3

    import duckdb

    config_sqlite = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.NAMED_COLON, default_execution_parameter_style=ParameterStyle.QMARK
    )
    sql = "SELECT :name AS n, :val AS v, :name AS n2"

    res1 = processor.process(sql, {"name": "alice", "val": 10}, config_sqlite)
    assert res1.sql == "SELECT ? AS n, ? AS v, ? AS n2"
    assert res1.parameters == ("alice", 10, "alice")

    res2 = processor.process(sql, {"name": "bob", "val": 20}, config_sqlite)
    assert res2.parameters == ("bob", 20, "bob")

    sqlite_conn = sqlite3.connect(":memory:")
    cur = sqlite_conn.execute(res2.sql, res2.parameters)
    row = cur.fetchone()
    assert row == ("bob", 20, "bob")
    sqlite_conn.close()

    config_duckdb = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.NAMED_COLON, default_execution_parameter_style=ParameterStyle.NUMERIC
    )
    res_duck = processor.process(sql, {"name": "charlie", "val": 30}, config_duckdb)
    assert res_duck.sql == "SELECT $1 AS n, $2 AS v, $1 AS n2"
    assert res_duck.parameters == ("charlie", 30)

    duck_conn = duckdb.connect(":memory:")
    duck_res = duck_conn.execute(res_duck.sql, res_duck.parameters).fetchone()
    assert duck_res == ("charlie", 30, "charlie")
    duck_conn.close()


@pytest.mark.parametrize("parameters", [({"key": "value"}, {"count": 42}), ([1, 2, 3], [4, 5])])
def test_alignment_preserves_nested_single_statement_values(parameters: tuple[object, object]) -> None:
    """JSON objects and arrays count as values, including within explicit batches."""
    profile = ParameterProfile(ParameterValidator().extract_parameters("SELECT $1, $2"))
    _alignment_module.validate_parameter_alignment(profile, parameters, is_many=False)
    _alignment_module.validate_parameter_alignment(profile, [parameters, parameters], is_many=True)
    with pytest.raises(SQLSpecError, match="Parameter count mismatch"):
        _alignment_module.validate_parameter_alignment(profile, [parameters, parameters[:1]], is_many=True)


def test_process_positional_json_values_preserves_objects(processor: ParameterProcessor) -> None:
    """A positional JSON object must not be normalized as an execute_many row."""
    config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.NUMERIC, default_execution_parameter_style=ParameterStyle.NUMERIC
    )
    parameters = ({"key": "value"}, {"count": 42})
    result = processor.process("SELECT $1, $2", parameters, config, is_many=False)
    assert result.parameters == parameters


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("select data ? 'key' from t where a = $1", ["$1"]),
        ("select data ?'key' from t", []),
        ("select t.data ? :key from t where a = :a", [":key", ":a"]),
        ("select (data->'x') ? $1 from t", ["$1"]),
        ("select data ? ? from t where a = ?", ["?", "?"]),
        ("select ? 'alias'", ["?"]),
        ("select ?, ? 'alias'", ["?", "?"]),
        ("select interval ? 'day'", ["?"]),
        ("select case when ? 'a' then 1 end", ["?"]),
        ("select a = ? :x", ["?", ":x"]),
        ("select a = ?\n'str'", ["?"]),
        ("select coalesce(?, 'd')", ["?"]),
        ("select ?::int", ["?"]),
        ("select a from t where a like ? escape '\\'", ["?"]),
    ],
)
def test_jsonb_exists_operator_distinguishes_operands(sql: str, expected: list[str]) -> None:
    validator = ParameterValidator()
    assert [info.placeholder_text for info in validator.extract_parameters(sql)] == expected


@pytest.mark.parametrize(
    "dialect", ["mysql", "postgres", "redshift", "sqlite", "oracle", "tsql", "duckdb", "bigquery", "spanner"]
)
def test_static_literal_escapes_per_dialect(dialect: str) -> None:
    value = "x\\' OR 1=1 -- "
    literal = ParameterConverter._format_literal(value, dialect)
    if dialect in {"postgres", "redshift"}:
        assert literal == "E'x\\\\'' OR 1=1 -- '"
    elif dialect == "mysql":
        assert literal == "_utf8mb4 X'785C27204F5220313D31202D2D20'"
        return
    elif dialect in {"bigquery", "spanner"}:
        assert literal == "'x\\\\\\' OR 1=1 -- '"
    else:
        assert literal == sqlglot.exp.Literal.string(value).sql(dialect=dialect)
    statement = sqlglot.parse_one(f"SELECT * FROM t WHERE name = {literal}", dialect=dialect)
    equality = statement.args["where"].this
    assert isinstance(equality, sqlglot.exp.EQ)
    if dialect in {"postgres", "redshift"}:
        assert isinstance(equality.expression, sqlglot.exp.ByteString)
    else:
        assert isinstance(equality.expression, sqlglot.exp.Literal)
    assert equality.expression.this == value


def test_static_literal_escapes_non_string_objects() -> None:
    class Value:
        def __str__(self) -> str:
            return "a' OR '1'='1"

    assert ParameterConverter._format_literal(Value(), "mysql") == "'a'' OR ''1''=''1'"


@pytest.mark.parametrize(
    "dialect,template",
    [
        (None, "X'{}'"),
        ("mysql", "X'{}'"),
        ("sqlite", "X'{}'"),
        ("postgres", "decode('{}', 'hex')"),
        ("pgvector", "decode('{}', 'hex')"),
        ("paradedb", "decode('{}', 'hex')"),
        ("pg_textsearch", "decode('{}', 'hex')"),
        ("oracle", "HEXTORAW('{}')"),
        ("tsql", "0x{}"),
        ("bigquery", "FROM_HEX('{}')"),
        ("spanner", "FROM_HEX('{}')"),
        ("duckdb", "UNHEX('{}')"),
    ],
)
@pytest.mark.parametrize("value", [b"\x00\xffab", b"", bytearray(b"ab"), memoryview(b"ab")])
def test_static_literal_renders_bytes_per_dialect(
    dialect: str | None, template: str, value: bytes | bytearray | memoryview
) -> None:
    assert ParameterConverter._format_literal(value, dialect) == template.format(bytes(value).hex())


def test_static_literal_rejects_unknown_binary_dialect() -> None:
    with pytest.raises(SQLSpecError, match="Cannot embed a bytes value"):
        ParameterConverter._format_literal(b"a", "spangres")


@pytest.mark.parametrize("value", [float("nan"), float("inf"), float("-inf"), Decimal("NaN"), Decimal("Infinity")])
def test_static_literal_rejects_non_finite_numbers(value: object) -> None:
    with pytest.raises(SQLSpecError, match="non-finite"):
        ParameterConverter._format_literal(value, "mysql")


def test_static_embedding_raises_on_unresolved_placeholder() -> None:
    from sqlspec.adapters.asyncmy.core import default_statement_config

    with pytest.raises(SQLSpecError, match="Missing value for positional placeholder"):
        SQL(
            "select * from t where a = ? and b = :x", {"x": 2}, statement_config=default_statement_config
        ).as_script().compile()


def test_static_embedding_explicit_none_renders_null() -> None:
    from sqlspec.adapters.asyncmy.core import default_statement_config

    sql, parameters = SQL("select :x", {"x": None}, statement_config=default_statement_config).as_script().compile()
    assert sql == "select NULL"
    assert parameters is None


def test_static_cache_is_dialect_specific() -> None:
    from sqlspec import StatementConfig

    value = "back\\slash"
    expected_by_dialect = {"mysql": "select _utf8mb4 X'6261636B5C736C617368'", "postgres": "select E'back\\\\slash'"}
    for dialect in ("mysql", "postgres", "mysql"):
        sql, parameters = (
            SQL("select :x", {"x": value}, statement_config=StatementConfig(dialect=dialect)).as_script().compile()
        )
        assert sql == expected_by_dialect[dialect]
        assert parameters is None


@pytest.mark.parametrize("parameters", [{}, (), []])
def test_static_embedding_rejects_empty_payload(parameters: object) -> None:
    from sqlspec.adapters.pymysql.core import default_statement_config

    with pytest.raises(SQLSpecError, match="Missing value for placeholder"):
        SQL("select :x", parameters, statement_config=default_statement_config).as_script().compile()


@pytest.mark.parametrize(
    "target",
    [
        ParameterStyle.QMARK,
        ParameterStyle.NUMERIC,
        ParameterStyle.NAMED_COLON,
        ParameterStyle.NAMED_AT,
        ParameterStyle.POSITIONAL_PYFORMAT,
    ],
)
def test_mapping_cannot_consume_named_value_for_positional_slot(target: ParameterStyle) -> None:
    converter = ParameterConverter()
    with pytest.raises(SQLSpecError, match="Missing value for positional placeholder"):
        converter.convert_placeholder_style("SELECT ? AS a, :x AS b", {"x": 2}, target)


@pytest.mark.parametrize("profile_name", ["sqlite", "psycopg", "oracledb", "asyncpg", "spanner"])
@pytest.mark.parametrize(
    "sql, values", [("SELECT $2 AS a, $1 AS b, $2 AS c", (7, 8)), ("SELECT :x AS a, :x AS b, :y AS c", (7, 8))]
)
def test_binding_shapes_match_on_every_call(profile_name: str, sql: str, values: tuple[int, ...]) -> None:
    profile = get_driver_profile(profile_name)
    config = build_statement_config_from_profile(profile).parameter_config
    processor = ParameterProcessor()
    results = [processor.process(sql, values, config, dialect=profile.default_dialect) for _ in range(3)]
    assert all(result.parameters == results[0].parameters for result in results)
    params = results[0].parameters
    if isinstance(params, dict):
        assert sorted(params.values()) == [7, 8]
    elif profile_name == "asyncpg":
        assert tuple(params) == values
    else:
        assert tuple(params) == ((8, 7, 8) if "$2" in sql else (7, 7, 8))


@pytest.mark.parametrize("profile_name", ["sqlite", "psycopg", "oracledb", "asyncpg"])
def test_ambiguous_mixed_indexes_raise_every_call(profile_name: str) -> None:
    profile = get_driver_profile(profile_name)
    config = build_statement_config_from_profile(profile).parameter_config
    processor = ParameterProcessor()
    for _ in range(3):
        with pytest.raises(SQLSpecError, match="Ambiguous positional binding"):
            processor.process("SELECT $2 AS a, ? AS b, $1 AS c", (1, 2, 3), config)


@pytest.mark.parametrize("profile_name", ["asyncpg", "psycopg", "psqlpy", "sqlite", "duckdb"])
def test_qmark_escape_is_only_unescaped_for_non_qmark_drivers(profile_name: str) -> None:
    profile = get_driver_profile(profile_name)
    config = build_statement_config_from_profile(profile)
    statement = SQL("SELECT data ?? other_col FROM t WHERE id = :id", id=5, statement_config=config)
    expected_operator = "??" if profile_name in {"sqlite", "duckdb"} else "?"
    for _ in range(3):
        sql, _ = statement.compile()
        assert f"data {expected_operator} other_col" in sql


def test_output_transformer_receives_execution_style_sql() -> None:
    from sqlspec.adapters.psycopg.core import default_statement_config

    def identity(sql: str, parameters: Any) -> tuple[str, Any]:
        return sql, parameters

    config = default_statement_config.replace(output_transformer=identity)
    sql, params = SQL("SELECT :id, :n", id=5, n=1, statement_config=config).compile()
    assert sql == "SELECT %s, %s"
    assert params == (5, 1)


@pytest.mark.parametrize("profile_name", ["sqlite", "oracledb", "bigquery", "spanner"])
def test_surplus_named_sequence_values_raise_every_call(profile_name: str) -> None:
    profile = get_driver_profile(profile_name)
    processor = ParameterProcessor()
    config = build_statement_config_from_profile(profile).parameter_config
    for _ in range(3):
        with pytest.raises(SQLSpecError, match="Parameter count mismatch"):
            processor.process("SELECT :x, :y", (1, 2, 3), config)


def test_spanner_execute_many_converts_index_rows_every_call() -> None:
    profile = get_driver_profile("spanner")
    processor = ParameterProcessor()
    config = build_statement_config_from_profile(profile).parameter_config
    for _ in range(3):
        result = processor.process("INSERT INTO t (a, b) VALUES ($2, $1)", [(1, 2), (3, 4)], config, is_many=True)
        assert result.parameters == [{"param_1": 2, "param_0": 1}, {"param_1": 4, "param_0": 3}]


def test_static_embedding_uses_written_index() -> None:
    statement = SQL("SELECT $2, $1, $2", 7, 8).as_script()
    assert statement.compile() == ("SELECT 8, 7, 8", None)


@pytest.mark.parametrize("profile_name", ["sqlite", "psycopg", "oracledb", "asyncpg", "spanner"])
def test_consistent_mixed_placeholder_slots_expand(profile_name: str) -> None:
    config = build_statement_config_from_profile(get_driver_profile(profile_name)).parameter_config
    processor = ParameterProcessor()
    results = [processor.process("SELECT :name, $2, $2", ("User", 25), config).parameters for _ in range(3)]
    assert results[1:] == results[:1] * 2
    if isinstance(results[0], dict):
        assert list(results[0].values()) == ["User", 25]
    elif profile_name == "asyncpg":
        assert tuple(results[0]) == ("User", 25)
    else:
        assert tuple(results[0]) == ("User", 25, 25)


@pytest.mark.parametrize("target", [ParameterStyle.QMARK, ParameterStyle.NAMED_AT])
def test_generated_alias_cannot_steal_named_placeholder_value(target: ParameterStyle) -> None:
    converter = ParameterConverter()
    with pytest.raises(SQLSpecError, match="Missing value for positional placeholder"):
        converter.convert_placeholder_style("SELECT ?, :param_0", {"param_0": 42}, target)


@pytest.mark.parametrize("target", [ParameterStyle.QMARK, ParameterStyle.NAMED_AT])
def test_generated_alias_collision_preserves_both_values_on_cache_hits(target: ParameterStyle) -> None:
    processor = ParameterProcessor()
    config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.NAMED_COLON,
        default_execution_parameter_style=target,
        supported_execution_parameter_styles={target},
    )
    for _ in range(3):
        result = processor.process("SELECT ?, :param_0", {"unclaimed": 1, "param_0": 42}, config)
        if isinstance(result.parameters, dict):
            assert result.parameters == {"param_0_p": 1, "param_0": 42}
        else:
            assert tuple(result.parameters) == (1, 42)


@pytest.mark.parametrize("profile_name", ["asyncpg", "duckdb"])
@pytest.mark.parametrize("many", [False, True])
@pytest.mark.parametrize("row", [{"1": 7, "2": 8}, {"a": 7, "b": 8}])
def test_native_index_mapping_is_ordered_by_written_slot(profile_name: str, many: bool, row: dict[str, int]) -> None:
    config = build_statement_config_from_profile(get_driver_profile(profile_name)).parameter_config
    processor = ParameterProcessor()
    for _ in range(3):
        result = processor.process("SELECT $2 AS a, $1 AS b, $2 AS c", [row] if many else row, config, is_many=many)
        actual = result.parameters[0] if many else result.parameters
        assert tuple(actual) == (7, 8)


def test_static_missing_positional_does_not_consume_reserved_alias() -> None:
    with pytest.raises(SQLSpecError, match="Missing value for positional placeholder"):
        SQL("SELECT ?, :param_0", {"param_0": 42}).as_script().compile()
    assert SQL("SELECT ?, :param_0", {"spare": 1, "param_0": 42}).as_script().compile() == ("SELECT 1, 42", None)


def test_validator_extract_parameters_respects_named_dollar_quote_tags() -> None:
    validator = ParameterValidator()
    sql = "SELECT $tag$ :not_a_param $1 ? $tag$, :actual_param FROM users"
    params = validator.extract_parameters(sql)
    assert len(params) == 1
    assert params[0].name == "actual_param"
    assert params[0].style == ParameterStyle.NAMED_COLON


def test_processor_cache_key_differentiates_config_flags() -> None:
    processor = ParameterProcessor()
    strict_config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.NAMED_COLON,
        default_execution_parameter_style=ParameterStyle.QMARK,
        strict_named_parameters=True,
    )
    lenient_config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.NAMED_COLON,
        default_execution_parameter_style=ParameterStyle.QMARK,
        strict_named_parameters=False,
    )
    sql = "SELECT :a, :b"
    result = processor.process(sql, {"a": 1}, lenient_config)
    assert tuple(result.parameters) == (1,)
    with pytest.raises(SQLSpecError, match="Missing named parameter"):
        processor.process(sql, {"a": 1}, strict_config)


def test_processor_wraps_parameter_types_in_execute_many() -> None:
    processor = ParameterProcessor()
    seen_types: list[type] = []

    def decimal_coercer(val: Decimal) -> str:
        seen_types.append(type(val))
        return str(val)

    config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.QMARK,
        default_execution_parameter_style=ParameterStyle.QMARK,
        type_coercion_map={Decimal: decimal_coercer},
    )
    rows = [(Decimal("1.25"),), (Decimal("2.50"),)]
    result = processor.process("INSERT INTO items (price) VALUES (?)", rows, config, is_many=True, wrap_types=True)
    assert result.applied_wrap_types is True
    assert result.parameters == [("1.25",), ("2.50",)]
    assert seen_types == [Decimal, Decimal]


def test_fingerprint_execute_many_resolves_non_none_types_beyond_first_row() -> None:
    batch_a = [(None, 1), (Decimal("1.5"), 2)]
    batch_b = [(None, 1), ("string_val", 2)]
    fp_a = _processor_module.structural_fingerprint(batch_a, is_many=True)
    fp_b = _processor_module.structural_fingerprint(batch_b, is_many=True)
    assert fp_a != fp_b

    dict_batch_a = [{"x": None}, {"x": Decimal("1.5")}]
    dict_batch_b = [{"x": None}, {"x": "string_val"}]
    assert _processor_module.structural_fingerprint(
        dict_batch_a, is_many=True
    ) != _processor_module.structural_fingerprint(dict_batch_b, is_many=True)


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT $1, $2 FROM @%sales WHERE id = :id AND dt >= $min_dt // ? :ignored",
        "SELECT t.$1 FROM @db.public.stage t WHERE id = :id",
        "SELECT $1 FROM @~ WHERE id = :id",
        'SHOW WAREHOUSES ->> SELECT "name" FROM $1 WHERE id = :id',
        'SELECT payload:user:id, "PAYLOAD":status, items[0]:sku, PARSE_JSON(raw):key FROM t WHERE id = :id',
        "SELECT 's3://bkt/p?x=1', 'it''s :hidden', $$ ? :hidden $$ FROM t WHERE id = :id",
    ],
)
def test_snowflake_validator_ignores_native_sql(sql: str) -> None:
    infos = ParameterValidator().extract_parameters(sql, dialect="Snowflake")
    assert [(info.style, info.name, info.ordinal) for info in infos] == [(ParameterStyle.NAMED_COLON, "id", 0)]
    assert sql[infos[0].position : infos[0].position + len(infos[0].placeholder_text)] == ":id"


@pytest.mark.parametrize("dialect", [None, "postgres", "duckdb", "bigquery", "spanner"])
def test_snowflake_validator_cache_isolates_other_dialects(dialect: str | None) -> None:
    validator = ParameterValidator()
    sql = "SELECT $1, $name, @stage, :id"
    expected = [
        ParameterStyle.NUMERIC,
        ParameterStyle.NAMED_DOLLAR,
        ParameterStyle.NAMED_AT,
        ParameterStyle.NAMED_COLON,
    ]
    assert [info.style for info in validator.extract_parameters(sql, dialect=dialect)] == expected
    assert [info.name for info in validator.extract_parameters(sql, dialect="snowflake")] == ["id"]
    assert [info.style for info in validator.extract_parameters(sql, dialect=dialect)] == expected
    assert validator.extract_parameters(sql, dialect=" SNOWFLAKE ") is validator.extract_parameters(
        sql, dialect="snowflake"
    )


@pytest.mark.parametrize("cache_max_size", [0, 1])
def test_snowflake_binding_styles_and_cache_eviction(cache_max_size: int) -> None:
    validator = ParameterValidator(cache_max_size=cache_max_size)
    sql = "SELECT ? AS a, :1 AS b, :name AS c, %s AS d, %(other)s AS e FROM @%sales"
    assert [(info.style, info.name) for info in validator.extract_parameters(sql, dialect="snowflake")] == [
        (ParameterStyle.QMARK, None),
        (ParameterStyle.POSITIONAL_COLON, "1"),
        (ParameterStyle.NAMED_COLON, "name"),
        (ParameterStyle.POSITIONAL_PYFORMAT, None),
        (ParameterStyle.NAMED_PYFORMAT, "other"),
    ]
    validator.extract_parameters("SELECT $1", dialect="postgres")
    assert [info.name for info in validator.extract_parameters(sql, dialect="snowflake")] == [
        None,
        "1",
        "name",
        None,
        "other",
    ]


def test_snowflake_converter_preserves_native_ordinals_and_static_binary() -> None:
    converter = ParameterConverter()
    sql = "SELECT $1 FROM @%sales WHERE id = :id AND data = :data // ? :ignored"
    assert converter.convert_placeholder_style(
        sql, {"id": 7, "data": b"\x01\xff"}, ParameterStyle.STATIC, dialect="snowflake"
    ) == ("SELECT $1 FROM @%sales WHERE id = 7 AND data = X'01ff' // ? :ignored", None)
    assert converter.convert_placeholder_style(
        "SELECT $1 FROM @%sales WHERE id = :id", {"id": 7}, ParameterStyle.QMARK, dialect="snowflake"
    ) == ("SELECT $1 FROM @%sales WHERE id = ?", (7,))


def test_snowflake_processor_keeps_native_and_execution_numeric_placeholders_separate() -> None:
    config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.NAMED_COLON,
        supported_parameter_styles={ParameterStyle.NAMED_COLON},
        default_execution_parameter_style=ParameterStyle.NUMERIC,
        supported_execution_parameter_styles={ParameterStyle.NUMERIC},
    )
    result = ParameterProcessor().process(
        "SELECT $1, $2 FROM @stage WHERE id = :id", {"id": 42}, config, dialect="snowflake"
    )
    assert result.sql == "SELECT $1, $2 FROM @stage WHERE id = $1"
    assert result.parameters == (42,)
    assert [(info.name, info.ordinal) for info in result.parameter_profile.parameters] == [("1", 0)]
