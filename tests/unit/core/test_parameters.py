"""Unit tests for the sqlspec.core.parameters module."""

import json
import math
from datetime import date, datetime
from decimal import Decimal
from importlib import import_module
from typing import Any

import pytest
import sqlglot

from sqlspec import SQL
from sqlspec.core import (
    DRIVER_PARAMETER_PROFILES,
    DriverParameterProfile,
    ParameterConverter,
    ParameterInfo,
    ParameterProcessor,
    ParameterProfile,
    ParameterStyle,
    ParameterStyleConfig,
    ParameterValidator,
    TypedParameter,
    build_statement_config_from_profile,
    get_driver_profile,
    register_driver_profile,
    replace_null_parameters_with_literals,
    replace_placeholders_with_literals,
    wrap_with_type,
)
from sqlspec.exceptions import ImproperConfigurationError
from sqlspec.utils.serializers import from_json, to_json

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

_ADAPTER_PROFILE_KEYS: "tuple[str, ...]" = (
    "adbc",
    "aiosqlite",
    "asyncmy",
    "asyncpg",
    "bigquery",
    "cockroach_asyncpg",
    "cockroach_psycopg",
    "duckdb",
    "mysql-connector",
    "oracledb",
    "psqlpy",
    "psycopg",
    "pymysql",
    "spanner",
    "sqlite",
)

_STYLE_PLACEHOLDER: "dict[ParameterStyle, str]" = {
    ParameterStyle.QMARK: "?",
    ParameterStyle.NUMERIC: "$1",
    ParameterStyle.NAMED_COLON: ":param",
    ParameterStyle.POSITIONAL_COLON: ":1",
    ParameterStyle.NAMED_AT: "@param",
    ParameterStyle.NAMED_DOLLAR: "$param",
    ParameterStyle.NAMED_PYFORMAT: "%(param)s",
    ParameterStyle.POSITIONAL_PYFORMAT: "%s",
}


def _normalize_sqlglot_dialect(dialect: "str | None") -> str:
    if not dialect:
        return ""
    if dialect == "postgresql":
        return "postgres"
    return dialect


def _build_sql_for_style(style: ParameterStyle) -> str:
    placeholder = _STYLE_PLACEHOLDER[style]
    return f"SELECT * FROM test_table WHERE col = {placeholder}"


@pytest.mark.parametrize(
    "style,expected_value",
    [
        (ParameterStyle.NONE, "none"),
        (ParameterStyle.STATIC, "static"),
        (ParameterStyle.QMARK, "qmark"),
        (ParameterStyle.NUMERIC, "numeric"),
        (ParameterStyle.NAMED_COLON, "named_colon"),
        (ParameterStyle.POSITIONAL_COLON, "positional_colon"),
        (ParameterStyle.NAMED_AT, "named_at"),
        (ParameterStyle.NAMED_DOLLAR, "named_dollar"),
        (ParameterStyle.NAMED_PYFORMAT, "pyformat_named"),
        (ParameterStyle.POSITIONAL_PYFORMAT, "pyformat_positional"),
    ],
)
def test_parameter_style_values(style: ParameterStyle, expected_value: str) -> None:
    """Test ParameterStyle enum values match expected strings."""
    assert style.value == expected_value
    assert style == expected_value


def test_typed_parameter_basic() -> None:
    """Test basic TypedParameter creation and properties."""
    param = TypedParameter(True, bool, "is_active")
    assert param.value is True
    assert param.original_type is bool
    assert param.semantic_name == "is_active"


def test_typed_parameter_defaults() -> None:
    """Test TypedParameter with default values."""
    param = TypedParameter(42)
    assert param.value == 42
    assert param.original_type is int
    assert param.semantic_name is None


def test_typed_parameter_hash_equality() -> None:
    """Test TypedParameter hash and equality for dictionary operations."""
    param1 = TypedParameter(True, bool, "active")
    param2 = TypedParameter(True, bool, "active")
    param3 = TypedParameter(False, bool, "active")
    assert param1 == param2
    assert hash(param1) == hash(param2)
    assert param1 != param3
    first_hash = hash(param1)
    second_hash = hash(param1)
    assert first_hash == second_hash


def test_typed_parameter_repr() -> None:
    """Test TypedParameter string representation for debugging."""
    param = TypedParameter(Decimal("123.45"), Decimal, "price")
    repr_str = repr(param)
    assert "TypedParameter" in repr_str
    assert "123.45" in repr_str
    assert "Decimal" in repr_str
    assert "price" in repr_str


@pytest.mark.parametrize(
    "value,expected_type",
    [
        (True, bool),
        (False, bool),
        (42, int),
        ("test", str),
        (Decimal("12.34"), Decimal),
        (datetime(2023, 1, 1), datetime),
        (date(2023, 1, 1), date),
        ([1, 2, 3], list),
        ({"key": "value"}, dict),
    ],
)
def test_typed_parameter_with_different_types(value: Any, expected_type: type) -> None:
    """Test TypedParameter with different value types."""
    param = TypedParameter(value)
    assert param.original_type == expected_type
    assert param.value == value


def test_wrap_with_type_basic_types() -> None:
    """Test type wrapping for basic Python types."""
    bool_result = wrap_with_type(True, "is_active")
    assert isinstance(bool_result, TypedParameter)
    assert bool_result.value is True
    assert bool_result.original_type is bool
    assert bool_result.semantic_name == "is_active"
    decimal_result = wrap_with_type(Decimal("123.45"))
    assert isinstance(decimal_result, TypedParameter)
    assert decimal_result.value == Decimal("123.45")
    assert decimal_result.original_type == Decimal


def test_wrap_with_type_datetime_types() -> None:
    """Test type wrapping for date/datetime types."""
    test_date = date(2023, 1, 1)
    date_result = wrap_with_type(test_date)
    assert isinstance(date_result, TypedParameter)
    assert date_result.value == test_date
    assert date_result.original_type == date
    test_datetime = datetime(2023, 1, 1, 12, 0, 0)
    datetime_result = wrap_with_type(test_datetime)
    assert isinstance(datetime_result, TypedParameter)
    assert datetime_result.value == test_datetime
    assert datetime_result.original_type == datetime


def test_wrap_with_type_no_wrapping_needed() -> None:
    """Test types that don't need wrapping are returned unchanged."""
    assert wrap_with_type("test") == "test"
    assert wrap_with_type(42) == 42
    assert wrap_with_type(math.pi) == math.pi
    assert wrap_with_type(None) is None


@pytest.mark.parametrize(
    "name,style,position,ordinal,placeholder_text",
    [
        ("user_id", ParameterStyle.NAMED_COLON, 25, 0, ":user_id"),
        (None, ParameterStyle.QMARK, 10, 1, "?"),
        ("param1", ParameterStyle.NAMED_PYFORMAT, 35, 0, "%(param1)s"),
        (None, ParameterStyle.POSITIONAL_PYFORMAT, 15, 2, "%s"),
        ("id", ParameterStyle.NAMED_AT, 20, 0, "@id"),
        ("value", ParameterStyle.NAMED_DOLLAR, 30, 0, "$value"),
        ("1", ParameterStyle.NUMERIC, 5, 1, "$1"),
        ("2", ParameterStyle.POSITIONAL_COLON, 40, 3, ":2"),
    ],
)
def test_parameter_info_creation(
    name: str | None, style: ParameterStyle, position: int, ordinal: int, placeholder_text: str
) -> None:
    """Test ParameterInfo creation with various parameter types."""
    param_info = ParameterInfo(
        name=name, style=style, position=position, ordinal=ordinal, placeholder_text=placeholder_text
    )
    assert param_info.name == name
    assert param_info.style == style
    assert param_info.position == position
    assert param_info.ordinal == ordinal
    assert param_info.placeholder_text == placeholder_text


def test_mixed_named_and_numeric_parameters() -> None:
    """Test mixed named (:name) and numeric ($2) parameters."""
    sql = "SELECT :name::text as name, $2::int as age"
    parameters = {"name": "Mixed", "age": 25}
    converter = ParameterConverter()
    (converted_sql, converted_params) = converter.convert_placeholder_style(
        sql, parameters, ParameterStyle.NUMERIC, is_many=False
    )
    assert converted_sql == "SELECT $1::text as name, $2::int as age"
    assert converted_params == ("Mixed", 25)


def test_build_statement_config_helper_strategy_applies_serializer() -> None:
    """Helper strategy profiles should inject JSON serializers and tuple adapters."""
    calls: list[Any] = []

    def custom_serializer(value: Any) -> str:
        calls.append(value)
        return f"encoded:{value}"

    profile = get_driver_profile("sqlite")
    config = build_statement_config_from_profile(profile, json_serializer=custom_serializer)
    parameter_config = config.parameter_config
    assert parameter_config.json_serializer is custom_serializer
    dict_encoder = parameter_config.type_coercion_map[dict]
    encoded_dict = dict_encoder({"a": 1})
    assert encoded_dict == "encoded:{'a': 1}"
    tuple_encoder = parameter_config.type_coercion_map[tuple]
    encoded_tuple = tuple_encoder((1, 2))
    assert encoded_tuple == "encoded:[1, 2]"
    assert calls == [{"a": 1}, [1, 2]]


def test_build_statement_config_helper_strategy_defaults_to_json() -> None:
    """Helper strategy should fall back to module JSON helpers when none provided."""
    profile = get_driver_profile("sqlite")
    config = build_statement_config_from_profile(profile)
    parameter_config = config.parameter_config
    assert parameter_config.json_serializer is to_json
    dict_encoder = parameter_config.type_coercion_map[dict]
    encoded_dict = dict_encoder({"a": 1})
    assert isinstance(encoded_dict, str)
    assert json.loads(encoded_dict) == {"a": 1}
    tuple_encoder = parameter_config.type_coercion_map[tuple]
    encoded_tuple = tuple_encoder((1, 2))
    assert isinstance(encoded_tuple, str)
    assert json.loads(encoded_tuple) == [1, 2]


def test_build_statement_config_driver_strategy_preserves_type_map() -> None:
    """Driver strategy should leave type coercion map unmodified except JSON slots."""

    def dummy_serializer(value: Any) -> str:
        return f"json:{value}"

    profile = get_driver_profile("asyncpg")
    config = build_statement_config_from_profile(profile, json_serializer=dummy_serializer)
    parameter_config = config.parameter_config
    assert parameter_config.json_serializer is dummy_serializer
    assert dict not in parameter_config.type_coercion_map
    assert tuple not in parameter_config.type_coercion_map


def test_build_statement_config_driver_strategy_defaults_to_json() -> None:
    """Driver strategy should wire default JSON helpers when overrides absent."""
    profile = get_driver_profile("asyncpg")
    config = build_statement_config_from_profile(profile)
    parameter_config = config.parameter_config
    assert parameter_config.json_serializer is to_json
    assert parameter_config.json_deserializer is from_json
    assert parameter_config.type_coercion_map == dict(profile.custom_type_coercions)


def test_build_statement_config_helper_tuple_strategy_override() -> None:
    """Overriding tuple strategy to tuple should preserve tuple payload."""
    captured: list[Any] = []

    def recorder(value: Any) -> str:
        captured.append(value)
        return f"encoded:{value}"

    profile = get_driver_profile("sqlite")
    config = build_statement_config_from_profile(
        profile, parameter_overrides={"json_tuple_strategy": "tuple"}, json_serializer=recorder
    )
    tuple_encoder = config.parameter_config.type_coercion_map[tuple]
    encoded_value = tuple_encoder((1, 2))
    assert encoded_value == "encoded:(1, 2)"
    assert captured[-1] == (1, 2)


def test_replace_null_parameters_with_literals_numeric_dialect() -> None:
    """Null parameters should render as literals and shrink parameter list."""
    expression = sqlglot.parse_one("INSERT INTO test VALUES ($1, $2)", dialect="postgres")
    validator = ParameterValidator()
    parameter_profile = ParameterProfile(validator.extract_parameters(expression.sql(dialect="postgres")))
    (modified_expression, cleaned_params) = replace_null_parameters_with_literals(
        expression, (42, None), dialect="postgres", parameter_profile=parameter_profile
    )
    assert modified_expression.sql(dialect="postgres") == "INSERT INTO test VALUES ($1, NULL)"
    assert cleaned_params == (42,)


def test_replace_null_parameters_with_literals_named_bigquery() -> None:
    """Named parameters should inline NULL literals and drop None values."""
    expression = sqlglot.parse_one("INSERT INTO test VALUES (@id, @desc)", dialect="bigquery")
    validator = ParameterValidator()
    parameter_profile = ParameterProfile(validator.extract_parameters(expression.sql(dialect="bigquery")))
    (modified_expression, cleaned_params) = replace_null_parameters_with_literals(
        expression, {"id": 1, "desc": None}, dialect="bigquery", parameter_profile=parameter_profile
    )
    assert modified_expression.sql(dialect="bigquery") == "INSERT INTO test VALUES (@id, NULL)"
    assert cleaned_params == {"id": 1}


def test_replace_placeholders_with_literals_basic_sequence() -> None:
    """Placeholders are replaced by literals when provided with positional parameters."""
    expression = sqlglot.parse_one("SELECT ? AS value", dialect="bigquery")
    transformed = replace_placeholders_with_literals(expression, [123], json_serializer=json.dumps)
    assert transformed.sql(dialect="bigquery") == "SELECT 123 AS value"


def test_replace_placeholders_with_literals_named_mapping() -> None:
    """Named parameters in mappings are embedded as string literals."""
    expression = sqlglot.parse_one("SELECT @name AS user", dialect="bigquery")
    transformed = replace_placeholders_with_literals(expression, {"@name": "bob"}, json_serializer=json.dumps)
    assert transformed.sql(dialect="bigquery") == "SELECT 'bob' AS user"


def test_replace_placeholders_with_literals_named_mapping_none_inlines_null() -> None:
    """A None value present in a named mapping inlines as NULL, not a surviving placeholder.

    Regression: a present-but-None mapping value was treated as "missing" and the @param_N
    placeholder survived, producing SQL that BigQuery rejects with "not enough query arguments".
    """
    expression = sqlglot.parse_one(
        "INSERT INTO t (name, value, note) VALUES (@param_0, @param_1, @param_2)", dialect="bigquery"
    )
    transformed = replace_placeholders_with_literals(
        expression, {"param_0": "alpha", "param_1": 1, "param_2": None}, json_serializer=json.dumps
    )
    rendered = transformed.sql(dialect="bigquery")
    assert "@param" not in rendered
    assert rendered == "INSERT INTO t (name, value, note) VALUES ('alpha', 1, NULL)"


@pytest.mark.parametrize(
    ("sql", "parameters"), [("SELECT :name AS name", {":name": "alpha"}), ("SELECT @name AS name", {"@name": "alpha"})]
)
def test_compile_accepts_named_placeholder_text_mapping_keys(sql: str, parameters: dict[str, str]) -> None:
    """Named mappings may use the exact placeholder token accepted by the converter."""
    assert SQL(sql, parameters).compile() == ("SELECT ? AS name", ("alpha",))


def test_build_statement_config_applies_overrides_and_extras() -> None:
    """Overrides and extras should both be reflected in the resulting config."""

    def uppercase(value: str) -> str:
        return value.upper()

    overrides = {"type_coercion_map": {str: uppercase}, "supported_parameter_styles": {ParameterStyle.NAMED_AT}}
    profile = get_driver_profile("bigquery")
    config = build_statement_config_from_profile(profile, parameter_overrides=overrides)
    parameter_config = config.parameter_config
    assert parameter_config.supported_parameter_styles == {ParameterStyle.NAMED_AT}
    assert parameter_config.type_coercion_map[str]("value") == "VALUE"
    assert parameter_config.type_coercion_map[tuple]([1, 2]) == [1, 2]


def test_get_driver_profile_missing_raises() -> None:
    """Unknown adapter keys should raise ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError):
        get_driver_profile("does-not-exist")


def test_mssql_python_parameter_profile_registered() -> None:
    """mssql_python should register a qmark default profile with pyformat support."""
    pytest.importorskip("mssql_python")
    import_module("sqlspec.adapters.mssql_python")

    profile = get_driver_profile("mssql_python")
    assert profile.default_dialect == "tsql"
    assert profile.default_style is ParameterStyle.QMARK
    assert ParameterStyle.QMARK in profile.supported_styles
    assert ParameterStyle.NAMED_PYFORMAT in profile.supported_styles
    assert profile.default_execution_style is ParameterStyle.QMARK
    assert profile.supported_execution_styles == frozenset({ParameterStyle.QMARK})
    assert profile.allow_mixed_parameter_styles is False


def test_register_driver_profile_duplicate_guard() -> None:
    """Registering the same adapter twice without override should fail."""
    profile = DriverParameterProfile(
        name="TestAdapter",
        default_style=ParameterStyle.QMARK,
        supported_styles={ParameterStyle.QMARK},
        default_execution_style=ParameterStyle.QMARK,
        supported_execution_styles={ParameterStyle.QMARK},
        has_native_list_expansion=False,
        preserve_parameter_format=True,
        needs_static_script_compilation=False,
        allow_mixed_parameter_styles=False,
        preserve_original_params_for_many=False,
        json_serializer_strategy="helper",
    )
    key = "test-duplicate"
    DRIVER_PARAMETER_PROFILES.pop(key, None)
    register_driver_profile(key, profile)
    try:
        with pytest.raises(ImproperConfigurationError):
            register_driver_profile(key, profile)
    finally:
        DRIVER_PARAMETER_PROFILES.pop(key, None)


def test_register_driver_profile_allows_override() -> None:
    """allow_override should replace an existing driver profile."""
    base_profile = DriverParameterProfile(
        name="TestAdapter",
        default_style=ParameterStyle.QMARK,
        supported_styles={ParameterStyle.QMARK},
        default_execution_style=ParameterStyle.QMARK,
        supported_execution_styles={ParameterStyle.QMARK},
        has_native_list_expansion=False,
        preserve_parameter_format=True,
        needs_static_script_compilation=False,
        allow_mixed_parameter_styles=False,
        preserve_original_params_for_many=False,
        json_serializer_strategy="helper",
    )
    replacement_profile = DriverParameterProfile(
        name="TestAdapterReplacement",
        default_style=ParameterStyle.NUMERIC,
        supported_styles={ParameterStyle.NUMERIC},
        default_execution_style=ParameterStyle.NUMERIC,
        supported_execution_styles={ParameterStyle.NUMERIC},
        has_native_list_expansion=True,
        preserve_parameter_format=False,
        needs_static_script_compilation=True,
        allow_mixed_parameter_styles=True,
        preserve_original_params_for_many=True,
        json_serializer_strategy="driver",
    )
    key = "test-override"
    DRIVER_PARAMETER_PROFILES.pop(key, None)
    register_driver_profile(key, base_profile)
    try:
        register_driver_profile(key, replacement_profile, allow_override=True)
        resolved_profile = get_driver_profile(key)
        assert resolved_profile is replacement_profile
        assert resolved_profile.default_style is ParameterStyle.NUMERIC
        assert resolved_profile.has_native_list_expansion is True
    finally:
        DRIVER_PARAMETER_PROFILES.pop(key, None)


def test_all_driver_profiles_registered() -> None:
    """All adapter driver profiles should be registered for tests."""
    missing_profiles = [key for key in _ADAPTER_PROFILE_KEYS if key not in DRIVER_PARAMETER_PROFILES]
    assert not missing_profiles


@pytest.mark.parametrize("adapter_key", _ADAPTER_PROFILE_KEYS)
def test_supported_styles_sqlglot_parseable(adapter_key: str) -> None:
    """Supported styles must parse with SQLGlot for the adapter dialect."""
    profile = get_driver_profile(adapter_key)
    dialect = _normalize_sqlglot_dialect(profile.default_dialect)
    for style in profile.supported_styles:
        if style not in _STYLE_PLACEHOLDER:
            continue
        sql = _build_sql_for_style(style)
        try:
            sqlglot.parse_one(sql, dialect=dialect)
        except Exception as exc:
            pytest.fail(f"{adapter_key} {style.value} failed SQLGlot parse ({dialect}): {exc}")


@pytest.mark.parametrize("adapter_key", _ADAPTER_PROFILE_KEYS)
def test_supported_styles_skip_parse_normalization(adapter_key: str) -> None:
    """Supported styles should not trigger parse normalization."""
    profile = get_driver_profile(adapter_key)
    config = build_statement_config_from_profile(profile).parameter_config
    processor = ParameterProcessor()
    validator = ParameterValidator()
    for style in config.supported_parameter_styles:
        if style not in _STYLE_PLACEHOLDER:
            continue
        sql = _build_sql_for_style(style)
        param_info = validator.extract_parameters(sql)
        assert param_info
        needs_normalization = processor._needs_parse_normalization(param_info, config)
        assert needs_normalization is False
    if config.supported_execution_parameter_styles is not None:
        assert config.default_execution_parameter_style in config.supported_execution_parameter_styles


@pytest.mark.parametrize("adapter_key", _ADAPTER_PROFILE_KEYS)
def test_unsupported_styles_require_parse_normalization(adapter_key: str) -> None:
    """Unsupported styles should always trigger parse normalization."""
    profile = get_driver_profile(adapter_key)
    config = build_statement_config_from_profile(profile).parameter_config
    processor = ParameterProcessor()
    validator = ParameterValidator()
    unsupported_styles = set(_STYLE_PLACEHOLDER).difference(config.supported_parameter_styles)
    for style in unsupported_styles:
        sql = _build_sql_for_style(style)
        param_info = validator.extract_parameters(sql)
        assert param_info
        needs_normalization = processor._needs_parse_normalization(param_info, config)
        assert needs_normalization is True


def test_mixed_parameter_style_with_processor() -> None:
    """Test mixed parameter styles through the full processor pipeline."""
    sql = "SELECT :name::text as name, $2::int as age"
    parameters = {"name": "Test", "age": 30}
    config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.NUMERIC,
        supported_parameter_styles={ParameterStyle.NUMERIC, ParameterStyle.NAMED_COLON},
        default_execution_parameter_style=ParameterStyle.NUMERIC,
        supported_execution_parameter_styles={ParameterStyle.NUMERIC},
        allow_mixed_parameter_styles=False,
        preserve_parameter_format=True,
    )
    processor = ParameterProcessor()
    (processed_sql, processed_params) = processor.process(
        sql=sql, parameters=parameters, config=config, dialect="postgres", is_many=False
    )
    assert processed_sql == "SELECT $1::text as name, $2::int as age"
    assert processed_params == ("Test", 30)
    assert len(processed_params) == 2


def test_parameter_processing_result_profile_metadata() -> None:
    """Parameter profile captures placeholder reuse and style information."""
    sql = "SELECT :id::int AS id, :id::int AS other"
    parameters = {"id": 42}
    config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.NAMED_COLON,
        supported_parameter_styles={ParameterStyle.NAMED_COLON},
        default_execution_parameter_style=ParameterStyle.NUMERIC,
        supported_execution_parameter_styles={ParameterStyle.NUMERIC},
    )
    processor = ParameterProcessor()
    result = processor.process(sql=sql, parameters=parameters, config=config, dialect="postgres")
    profile = result.parameter_profile
    assert profile.total_count == 2
    assert profile.placeholder_count("$1") == 2
    assert profile.reused_ordinals == (1,)
    assert profile.styles == (ParameterStyle.NUMERIC.value,)


def test_mixed_parameters_order_sensitivity() -> None:
    """Test that mixed parameters maintain correct order mapping."""
    sql = "SELECT $1::text as first, :middle::text as mid, $3::int as last"
    parameters = {"first": "A", "middle": "B", "last": "C"}
    converter = ParameterConverter()
    (converted_sql, converted_params) = converter.convert_placeholder_style(
        sql, parameters, ParameterStyle.NUMERIC, is_many=False
    )
    assert converted_sql == "SELECT $1::text as first, $2::text as mid, $3::int as last"
    assert converted_params == ("A", "B", "C")
    assert isinstance(converted_params, tuple)
    assert len(converted_params) == 3


def test_mixed_parameters_with_repeated_numeric() -> None:
    """Test mixed parameters with repeated numeric parameters."""
    sql = "SELECT :name::text as name, $2::int as age, $2::int as age2"
    parameters = {"name": "User", "age": 25}
    converter = ParameterConverter()
    (converted_sql, converted_params) = converter.convert_placeholder_style(
        sql, parameters, ParameterStyle.NUMERIC, is_many=False
    )
    assert converted_sql == "SELECT $1::text as name, $2::int as age, $2::int as age2"
    assert converted_params == ("User", 25)
    assert isinstance(converted_params, tuple)
    assert len(converted_params) == 2


def test_repeated_named_params_expand_for_qmark_style() -> None:
    """Test that repeated named params are expanded when converting to QMARK style (Issue #310).

    When converting from NAMED_COLON to QMARK, each occurrence of a named parameter
    like :query_like must produce a separate ? placeholder with the value duplicated.
    """
    sql = "SELECT name FROM skill WHERE LOWER(name) LIKE :query_like OR LOWER(description) LIKE :query_like ORDER BY CASE WHEN LOWER(name) LIKE :query_like THEN 1 ELSE 0 END DESC LIMIT :limit"
    parameters = {"query_like": "%duckdb%", "limit": 10}
    converter = ParameterConverter()
    (converted_sql, converted_params) = converter.convert_placeholder_style(
        sql, parameters, ParameterStyle.QMARK, is_many=False
    )
    assert converted_sql.count("?") == 4
    assert converted_params == ("%duckdb%", "%duckdb%", "%duckdb%", 10)
    assert isinstance(converted_params, tuple)
    assert len(converted_params) == 4


def test_expression_backed_repeated_named_params_match_string_qmark_style() -> None:
    """Expression-backed SQL should expand repeated named params like string SQL."""
    statement = "SELECT id FROM t WHERE a = :wid OR b = :wid"
    expression = sqlglot.parse_one(statement, read="sqlite")

    string_sql, string_parameters = SQL(statement, wid="W").compile()
    expression_sql, expression_parameters = SQL(expression, wid="W").compile()

    assert expression_sql == string_sql
    assert expression_sql.count("?") == 2
    assert expression_parameters == string_parameters == ("W", "W")


def test_expression_backed_repeated_named_params_rebind_cached_qmark_style() -> None:
    """Cached expression-backed SQL should re-expand repeated named params."""
    statement = "SELECT id FROM t WHERE a = :wid OR b = :wid"
    expression = sqlglot.parse_one(statement, read="sqlite")

    first_sql = SQL(expression.copy(), wid="W")
    second_sql = SQL(expression.copy(), wid="X")

    assert first_sql.compile()[1] == ("W", "W")
    assert second_sql.compile()[1] == ("X", "X")


def test_edge_case_all_numeric_parameters() -> None:
    """Test that non-mixed numeric parameters still work correctly."""
    sql = "SELECT $1::text as name, $2::int as age"
    parameters = ("Alice", 30)
    converter = ParameterConverter()
    (converted_sql, converted_params) = converter.convert_placeholder_style(
        sql, parameters, ParameterStyle.NUMERIC, is_many=False
    )
    assert converted_sql == "SELECT $1::text as name, $2::int as age"
    assert converted_params == ("Alice", 30)


def test_edge_case_all_named_parameters() -> None:
    """Test that non-mixed named parameters still work correctly."""
    sql = "SELECT :name::text as name, :age::int as age"
    parameters = {"name": "Bob", "age": 35}
    converter = ParameterConverter()
    (converted_sql, converted_params) = converter.convert_placeholder_style(
        sql, parameters, ParameterStyle.NUMERIC, is_many=False
    )
    assert converted_sql == "SELECT $1::text as name, $2::int as age"
    assert converted_params == ("Bob", 35)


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
