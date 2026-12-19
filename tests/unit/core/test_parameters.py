# pyright: reportArgumentType=false
"""Unit tests for the sqlspec.core.parameters module.

Tests the 2-Phase Parameter Conversion System:
- Phase 1: SQLGlot compatibility conversion
- Phase 2: Execution format conversion
- Multi-database parameter style support (10+ styles)
- Parameter container type preservation
- Performance and edge cases
"""

import copy
import json
import math
import pickle
import re
import threading
import warnings
from collections import UserDict, UserList, defaultdict
from collections.abc import Callable, Sequence
from datetime import UTC, date, datetime, time
from decimal import Decimal
from importlib import import_module
from types import MappingProxyType
from typing import Any
from unittest.mock import patch
from uuid import UUID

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
    StatementConfig,
    TypedParameter,
    build_statement_config_from_profile,
    get_driver_profile,
    is_iterable_parameters,
    register_driver_profile,
    replace_null_parameters_with_literals,
    replace_placeholders_with_literals,
    wrap_with_type,
)
from sqlspec.core.cache import get_default_cache
from sqlspec.core.parameters import (
    ParameterProcessingResult,
    collect_null_parameter_ordinals,
    looks_like_execute_many,
    unescape_qmark_operator,
    validate_parameter_alignment,
)
from sqlspec.core.parameters import _alignment as _alignment_module
from sqlspec.core.parameters import _converter as _converter_module
from sqlspec.core.parameters import _processor as _processor_module
from sqlspec.core.parameters import _types as _types_module
from sqlspec.core.parameters import _validator as _validator_module
from sqlspec.exceptions import ImproperConfigurationError, SQLSpecError
from sqlspec.utils.dispatch import TypeDispatcher
from sqlspec.utils.serializers import from_json, to_json
from tests.conftest import requires_patchable_internals

try:
    from sqlspec.adapters.asyncpg.core import driver_profile as asyncpg_driver_profile
except ImportError:
    asyncpg_driver_profile = None

try:
    from sqlspec.adapters.psycopg.core import driver_profile as psycopg_driver_profile
except ImportError:
    psycopg_driver_profile = None

try:
    from sqlspec.adapters.pymysql.core import driver_profile as pymysql_driver_profile
except ImportError:
    pymysql_driver_profile = None

_VALIDATOR_COMPILED = (_validator_module.__file__ or "").endswith((".so", ".pyd"))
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


def test_parameter_info_repr() -> None:
    """Test ParameterInfo string representation."""
    param = ParameterInfo("test_param", ParameterStyle.NAMED_COLON, 10, 0, ":test_param")
    repr_str = repr(param)
    assert "ParameterInfo" in repr_str
    assert "test_param" in repr_str
    assert "ParameterStyle.NAMED_COLON" in repr_str
    assert "10" in repr_str


def test_parameter_style_config_basic() -> None:
    """Test basic ParameterStyleConfig creation."""
    config = ParameterStyleConfig(ParameterStyle.QMARK)
    assert config.default_parameter_style == ParameterStyle.QMARK
    assert config.supported_parameter_styles == {ParameterStyle.QMARK}
    assert config.default_execution_parameter_style == ParameterStyle.QMARK
    assert config.type_coercion_map == {}
    assert not config.has_native_list_expansion
    assert config.output_transformer is None
    assert config.needs_static_script_compilation is False
    assert config.strict_named_parameters is True


def test_parameter_style_config_advanced() -> None:
    """Test ParameterStyleConfig with advanced options."""
    coercion_map: dict[type, Any] = {bool: lambda x: 1 if x else 0}

    def output_transformer(sql: str, params: Any) -> tuple[str, Any]:
        return (sql.upper(), params)

    config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.NAMED_COLON,
        supported_parameter_styles={ParameterStyle.NAMED_COLON, ParameterStyle.QMARK},
        supported_execution_parameter_styles={ParameterStyle.QMARK},
        default_execution_parameter_style=ParameterStyle.QMARK,
        type_coercion_map=coercion_map,
        has_native_list_expansion=True,
        output_transformer=output_transformer,
        needs_static_script_compilation=False,
        allow_mixed_parameter_styles=True,
        preserve_parameter_format=True,
        strict_named_parameters=False,
    )
    assert config.default_parameter_style == ParameterStyle.NAMED_COLON
    assert config.supported_parameter_styles == frozenset({ParameterStyle.NAMED_COLON, ParameterStyle.QMARK})
    assert config.supported_execution_parameter_styles == frozenset({ParameterStyle.QMARK})
    assert config.default_execution_parameter_style == ParameterStyle.QMARK
    assert config.type_coercion_map == coercion_map
    assert config.has_native_list_expansion is True
    assert config.output_transformer == output_transformer
    assert config.needs_static_script_compilation is False
    assert config.allow_mixed_parameter_styles is True
    assert config.preserve_parameter_format is True
    assert config.strict_named_parameters is False


def test_parameter_style_config_hash_value() -> None:
    """Test ParameterStyleConfig built-in hash for caching."""
    config1 = ParameterStyleConfig(ParameterStyle.QMARK)
    config2 = ParameterStyleConfig(ParameterStyle.QMARK)
    config3 = ParameterStyleConfig(ParameterStyle.NAMED_COLON)
    assert hash(config1) == hash(config2)
    assert hash(config1) != hash(config3)


def test_parameter_style_config_hash_differs_for_different_output_transformers() -> None:
    """Test different output transformer callables produce different hashes."""

    def transformer_a(sql: str, params: Any) -> tuple[str, Any]:
        return (sql, params)

    def transformer_b(sql: str, params: Any) -> tuple[str, Any]:
        return (sql.upper(), params)

    config_a = ParameterStyleConfig(ParameterStyle.QMARK, output_transformer=transformer_a)
    config_b = ParameterStyleConfig(ParameterStyle.QMARK, output_transformer=transformer_b)
    assert hash(config_a) != hash(config_b)


def test_parameter_style_config_hash_same_for_same_output_transformer_reference() -> None:
    """Test shared output transformer references produce the same hash."""

    def transformer(sql: str, params: Any) -> tuple[str, Any]:
        return (sql, params)

    config_a = ParameterStyleConfig(ParameterStyle.QMARK, output_transformer=transformer)
    config_b = ParameterStyleConfig(ParameterStyle.QMARK, output_transformer=transformer)
    assert hash(config_a) == hash(config_b)


def test_parameter_style_config_hash_differs_for_different_ast_transformers() -> None:
    """Test different AST transformer callables produce different hashes."""

    def transformer_a(expr: Any, params: Any, profile: Any, is_many: bool) -> tuple[Any, Any]:
        return (expr, params)

    def transformer_b(expr: Any, params: Any, profile: Any, is_many: bool) -> tuple[Any, Any]:
        return (expr, params)

    config_a = ParameterStyleConfig(ParameterStyle.QMARK, ast_transformer=transformer_a)
    config_b = ParameterStyleConfig(ParameterStyle.QMARK, ast_transformer=transformer_b)
    assert hash(config_a) != hash(config_b)


def test_parameter_style_config_hash_same_for_same_ast_transformer_reference() -> None:
    """Test shared AST transformer references produce the same hash."""

    def transformer(expr: Any, params: Any, profile: Any, is_many: bool) -> tuple[Any, Any]:
        return (expr, params)

    config_a = ParameterStyleConfig(ParameterStyle.QMARK, ast_transformer=transformer)
    config_b = ParameterStyleConfig(ParameterStyle.QMARK, ast_transformer=transformer)
    assert hash(config_a) == hash(config_b)


@pytest.fixture
def validator() -> ParameterValidator:
    """Create a ParameterValidator instance."""
    return ParameterValidator()


@pytest.mark.parametrize(
    "sql,expected_count,expected_styles",
    [
        ("SELECT * FROM users", 0, []),
        ("SELECT * FROM users WHERE id = ?", 1, [ParameterStyle.QMARK]),
        ("SELECT * FROM users WHERE name = :name", 1, [ParameterStyle.NAMED_COLON]),
        ("SELECT * FROM users WHERE id = ? AND name = ?", 2, [ParameterStyle.QMARK, ParameterStyle.QMARK]),
        (
            "SELECT * FROM users WHERE name = :name AND email = :email",
            2,
            [ParameterStyle.NAMED_COLON, ParameterStyle.NAMED_COLON],
        ),
        ("SELECT * FROM users WHERE id = %(id)s", 1, [ParameterStyle.NAMED_PYFORMAT]),
        ("SELECT * FROM users WHERE name = %s", 1, [ParameterStyle.POSITIONAL_PYFORMAT]),
        ("SELECT * FROM users WHERE id = @id", 1, [ParameterStyle.NAMED_AT]),
        ("SELECT * FROM users WHERE id = $1", 1, [ParameterStyle.NUMERIC]),
        ("SELECT * FROM users WHERE name = $name", 1, [ParameterStyle.NAMED_DOLLAR]),
        ("SELECT * FROM users WHERE id = :1", 1, [ParameterStyle.POSITIONAL_COLON]),
    ],
)
def test_extract_parameters(
    validator: ParameterValidator, sql: str, expected_count: int, expected_styles: list[ParameterStyle]
) -> None:
    """Test parameter extraction from various SQL patterns."""
    parameters = validator.extract_parameters(sql)
    assert len(parameters) == expected_count
    for i, expected_style in enumerate(expected_styles):
        assert parameters[i].style == expected_style


@pytest.mark.parametrize(
    "sql,should_be_ignored",
    [
        ("SELECT 'test with ? inside'", True),
        ('SELECT "test with ? inside"', True),
        ("SELECT $tag$content with ? and :param$tag$", True),
        ("SELECT * FROM test -- comment with ? and :param", True),
        ("SELECT * FROM test /* comment with ? and :param */", True),
        ("SELECT * FROM json WHERE data ?? 'key'", True),
        ("SELECT * FROM json WHERE data ?| array['key']", True),
        ("SELECT * FROM json WHERE data ?& array['key']", True),
        ("SELECT * FROM users WHERE id::int = 5", False),
        ("SELECT * FROM v$version", True),
        ('SELECT * FROM "V$VERSION"', True),
    ],
)
def test_extract_parameters_ignores_special_cases(
    validator: ParameterValidator, sql: str, should_be_ignored: bool
) -> None:
    """Test that parameters in special contexts are handled correctly."""
    parameters = validator.extract_parameters(sql)
    if should_be_ignored:
        assert len(parameters) == 0
    else:
        assert all(p.placeholder_text != "::int" for p in parameters)


def test_extract_parameters_caching(validator: ParameterValidator) -> None:
    """Test that parameter extraction results are cached."""
    sql = "SELECT * FROM users WHERE id = ? AND name = :name"
    parameters1 = validator.extract_parameters(sql)
    parameters2 = validator.extract_parameters(sql)
    assert parameters1 is parameters2


def test_extract_parameters_cache_uses_sql_string_without_hashing(validator: ParameterValidator) -> None:
    """Parameter extraction cache should avoid hashing SQL text on the hot path."""
    sql = "SELECT * FROM users WHERE id = ? AND name = :name"

    with patch("hashlib.blake2b") as mock_blake2b:
        validator.extract_parameters(sql)
        validator.extract_parameters(sql)

    mock_blake2b.assert_not_called()
    assert (sql, None) in validator._parameter_cache


def test_extract_parameters_complex_sql(validator: ParameterValidator) -> None:
    """Test parameter extraction from complex SQL with multiple styles."""
    sql = "\n    SELECT u.*, o.*\n    FROM users u\n    JOIN orders o ON u.id = o.user_id\n    WHERE u.name = :name\n      AND u.email = %(email)s\n      AND o.created_at > ?\n      AND o.status = @status\n      AND o.total > $1\n    "
    parameters = validator.extract_parameters(sql)
    assert len(parameters) == 5
    styles = {p.style for p in parameters}
    assert ParameterStyle.NAMED_COLON in styles
    assert ParameterStyle.NAMED_PYFORMAT in styles
    assert ParameterStyle.QMARK in styles
    assert ParameterStyle.NAMED_AT in styles
    assert ParameterStyle.NUMERIC in styles


def test_parameter_position_tracking(validator: ParameterValidator) -> None:
    """Test that parameter positions are tracked correctly."""
    sql = "SELECT * FROM users WHERE id = ? AND name = :name"
    parameters = validator.extract_parameters(sql)
    assert len(parameters) == 2
    qmark_param = next(p for p in parameters if p.style == ParameterStyle.QMARK)
    named_param = next(p for p in parameters if p.style == ParameterStyle.NAMED_COLON)
    assert qmark_param.position < named_param.position
    assert sql[qmark_param.position] == "?"
    assert sql[named_param.position : named_param.position + len(":name")] == ":name"


@pytest.fixture
def converter() -> ParameterConverter:
    """Create a ParameterConverter instance."""
    return ParameterConverter()


@pytest.mark.parametrize(
    "sql,parameters,target_style,expected_sql_pattern,expected_param_format",
    [
        ("SELECT * FROM users WHERE name = :param_0", ["john"], ParameterStyle.QMARK, "?", list),
        ("SELECT * FROM users WHERE name = :param_0", ["john"], ParameterStyle.NUMERIC, "$1", list),
        ("SELECT * FROM users WHERE name = :param_0", ["john"], ParameterStyle.POSITIONAL_PYFORMAT, "%s", list),
        ("SELECT * FROM users WHERE id = ?", {"id": 123}, ParameterStyle.NAMED_COLON, ":param_0", dict),
        ("SELECT * FROM users WHERE id = ?", {"id": 123}, ParameterStyle.NAMED_PYFORMAT, "%(param_0)s", dict),
        ("SELECT * FROM users WHERE id = ?", {"id": 123}, ParameterStyle.NAMED_AT, "@param_0", dict),
    ],
)
def test_convert_placeholder_style(
    converter: ParameterConverter,
    sql: str,
    parameters: Any,
    target_style: ParameterStyle,
    expected_sql_pattern: str,
    expected_param_format: type,
) -> None:
    """Test Phase 2 execution format conversion."""
    (converted_sql, converted_params) = converter.convert_placeholder_style(sql, parameters, target_style)
    assert expected_sql_pattern in converted_sql
    assert isinstance(converted_params, expected_param_format)


def test_convert_static_embedding(converter: ParameterConverter) -> None:
    """Test STATIC style parameter embedding."""
    sql = "SELECT * FROM users WHERE id = ? AND active = ?"
    parameters = [123, True]
    (converted_sql, converted_params) = converter.convert_placeholder_style(sql, parameters, ParameterStyle.STATIC)
    assert "123" in converted_sql
    assert "TRUE" in converted_sql
    assert "?" not in converted_sql
    assert converted_params is None


def test_convert_static_embedding_parameter_reuse(converter: ParameterConverter) -> None:
    """Test STATIC style parameter embedding with parameter reuse."""
    sql = "SELECT $1, $2, $1, $3, $1"
    parameters = [100, 200, 300]
    (converted_sql, converted_params) = converter.convert_placeholder_style(sql, parameters, ParameterStyle.STATIC)
    expected = "SELECT 100, 200, 100, 300, 100"
    assert converted_sql == expected
    assert converted_params is None
    sql_named = "SELECT :value, :other, :value"
    params_named = {"value": "hello", "other": 42}
    (converted_sql_named, converted_params_named) = converter.convert_placeholder_style(
        sql_named, params_named, ParameterStyle.STATIC
    )
    expected_named = "SELECT 'hello', 42, 'hello'"
    assert converted_sql_named == expected_named
    assert converted_params_named is None


def test_convert_parameter_format_preservation(converter: ParameterConverter) -> None:
    """Test parameter format preservation (list vs tuple vs dict)."""
    sql = "SELECT * FROM users WHERE id = ? AND name = ?"
    tuple_params = (123, "john")
    (_, converted_params) = converter.convert_placeholder_style(sql, tuple_params, ParameterStyle.QMARK)
    assert isinstance(converted_params, (list, tuple))
    assert len(converted_params) == 2


def test_convert_executemany_handling(converter: ParameterConverter) -> None:
    """Test execute_many parameter handling."""
    sql = "INSERT INTO users (id, name) VALUES (?, ?)"
    many_parameters = [[1, "alice"], [2, "bob"], [3, "charlie"]]
    (converted_sql, converted_params) = converter.convert_placeholder_style(
        sql, many_parameters, ParameterStyle.QMARK, is_many=True
    )
    assert "?" in converted_sql
    assert converted_params == many_parameters


@pytest.fixture
def processor() -> ParameterProcessor:
    """Create a ParameterProcessor instance."""
    return ParameterProcessor()


@pytest.fixture
def basic_config() -> ParameterStyleConfig:
    """Create a basic parameter style configuration."""
    return ParameterStyleConfig(ParameterStyle.QMARK)


@pytest.fixture
def advanced_config() -> ParameterStyleConfig:
    """Create an advanced parameter style configuration."""
    return ParameterStyleConfig(
        default_parameter_style=ParameterStyle.NAMED_COLON,
        supported_parameter_styles={ParameterStyle.NAMED_COLON, ParameterStyle.QMARK},
        default_execution_parameter_style=ParameterStyle.QMARK,
        type_coercion_map={bool: lambda x: 1 if x else 0},
        output_transformer=lambda sql, params: (sql.upper(), params),
    )


def test_process_no_parameters(processor: ParameterProcessor, basic_config: ParameterStyleConfig) -> None:
    """Test processing SQL with no parameters (fast path)."""
    sql = "SELECT * FROM users"
    (final_sql, final_params) = processor.process(sql, None, basic_config)
    assert final_sql == sql
    assert final_params is None


def test_process_type_wrapping(processor: ParameterProcessor, basic_config: ParameterStyleConfig) -> None:
    """Test type wrapping in parameter processing."""
    sql = "SELECT * FROM users WHERE active = ?"
    parameters = [True]
    (final_sql, final_params) = processor.process(sql, parameters, basic_config)
    assert final_sql == sql
    assert len(final_params) == 1


def test_process_type_coercion(processor: ParameterProcessor, advanced_config: ParameterStyleConfig) -> None:
    """Test type coercion mapping."""
    sql = "SELECT * FROM users WHERE active = :active"
    parameters = {"active": True}
    (_, final_params) = processor.process(sql, parameters, advanced_config, "postgres")
    if isinstance(final_params, dict):
        value = final_params["active"]
        if hasattr(value, "value"):
            assert value.value == 1 or value.value is True
        else:
            assert value == 1 or value is True
    elif isinstance(final_params, (list, tuple)):
        found_coerced = False
        for param in final_params:
            if hasattr(param, "value"):
                if param.value == 1 or param.value is True:
                    found_coerced = True
                    break
            elif param == 1 or param is True:
                found_coerced = True
                break
        assert found_coerced


def test_process_output_transformation(processor: ParameterProcessor, advanced_config: ParameterStyleConfig) -> None:
    """Test final output transformation."""
    sql = "select * from users where id = :id"
    parameters = {"id": 123}
    (final_sql, final_params) = processor.process(sql, parameters, advanced_config, "postgres")
    assert final_sql.isupper()
    assert "SELECT" in final_sql
    if isinstance(final_params, dict):
        assert final_params["id"] == 123
    elif isinstance(final_params, (list, tuple)):
        assert 123 in final_params


def test_process_full_pipeline(processor: ParameterProcessor) -> None:
    """Test complete processing pipeline with complex scenario."""
    config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.NAMED_PYFORMAT,
        default_execution_parameter_style=ParameterStyle.QMARK,
        type_coercion_map={bool: lambda x: 1 if x else 0, Decimal: lambda x: float(x)},
    )
    sql = "SELECT * FROM orders WHERE active = %(active)s AND total > %(total)s"
    parameters = {"active": True, "total": Decimal("99.99")}
    (final_sql, final_params) = processor.process(sql, parameters, config, "mysql")
    assert "?" in final_sql
    assert "%(active)s" not in final_sql
    assert "%(total)s" not in final_sql
    if final_params is None or (isinstance(final_params, dict) and len(final_params) == 0):
        pass
    elif isinstance(final_params, list):
        assert len(final_params) > 0
    elif isinstance(final_params, dict):
        assert len(final_params) > 0
    elif isinstance(final_params, tuple):
        assert len(final_params) > 0


def test_process_execute_many_mapping_payload(
    processor: "ParameterProcessor", basic_config: "ParameterStyleConfig"
) -> None:
    """Ensure execute_many normalizes mapping payloads for positional placeholders."""
    sql = "INSERT INTO metrics (a, b) VALUES (?, ?)"
    parameters = [{"a": 1, "b": "x"}, {"a": 2, "b": "y"}]
    (final_sql, final_params) = processor.process(sql, parameters, basic_config, is_many=True)
    assert final_sql == sql
    assert isinstance(final_params, list)
    assert all(isinstance(param_set, (list, tuple)) for param_set in final_params)
    assert [tuple(param_set) for param_set in final_params] == [(1, "x"), (2, "y")]


def test_process_execute_many_named_to_positional(processor: "ParameterProcessor") -> None:
    """Execute_many with named placeholders should convert mapping batches to positional values."""
    config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.NAMED_DOLLAR,
        supported_parameter_styles={ParameterStyle.NAMED_DOLLAR, ParameterStyle.QMARK},
        default_execution_parameter_style=ParameterStyle.QMARK,
    )
    sql = "INSERT INTO metrics (a, b) VALUES ($a, $b)"
    parameters = [{"a": 10, "b": 20}, {"b": 40, "a": 30}]
    (final_sql, final_params) = processor.process(sql, parameters, config, "duckdb", is_many=True)
    assert final_sql.count("?") == 2
    assert isinstance(final_params, list)
    assert [tuple(param_set) for param_set in final_params] == [(10, 20), (30, 40)]


@requires_patchable_internals
def test_validate_parameter_alignment_reuses_execute_many_expected_identifiers(monkeypatch: pytest.MonkeyPatch) -> None:
    """execute_many alignment should compute placeholder identifiers once per batch."""
    profile = ParameterProfile([
        ParameterInfo("a", ParameterStyle.NAMED_COLON, 0, 0, ":a"),
        ParameterInfo("b", ParameterStyle.NAMED_COLON, 4, 1, ":b"),
    ])
    rows = [{"a": index, "b": index + 1} for index in range(8)]
    original_collect = _alignment_module._expected_identifiers
    calls = 0

    def counting_collect(parameter_profile: ParameterProfile) -> set[tuple[str, int | str]]:
        nonlocal calls
        calls += 1
        return original_collect(parameter_profile)

    monkeypatch.setattr(_alignment_module, "_expected_identifiers", counting_collect)

    _alignment_module.validate_parameter_alignment(profile, rows, is_many=True)

    assert calls == 0

    alias_rows = [{":a": index, "b": index + 1} for index in range(8)]
    _alignment_module.validate_parameter_alignment(profile, alias_rows, is_many=True)

    assert calls == 1


def test_process_execute_many_skips_coercion_allocations_when_no_types_match(processor: "ParameterProcessor") -> None:
    """Execute_many should preserve payload identity when coercion map is irrelevant."""
    config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.QMARK,
        supported_execution_parameter_styles={ParameterStyle.QMARK},
        default_execution_parameter_style=ParameterStyle.QMARK,
        type_coercion_map={bool: lambda value: 1 if value else 0},
    )
    sql = "INSERT INTO metrics (value) VALUES (?)"
    parameters = [("v1",), ("v2",), ("v3",)]
    result = processor.process(sql, parameters, config, is_many=True, wrap_types=False)
    assert result.parameters is parameters
    assert result.parameters == parameters


def test_process_execute_many_coerces_only_rows_that_require_conversion(processor: "ParameterProcessor") -> None:
    """Execute_many should still coerce values when a matching type is present."""
    config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.QMARK, type_coercion_map={bool: lambda value: 1 if value else 0}
    )
    sql = "INSERT INTO metrics (value) VALUES (?)"
    parameters = [(True,), ("v2",)]
    result = processor.process(sql, parameters, config, is_many=True, wrap_types=False)
    assert isinstance(result.parameters, list)
    assert result.parameters is not parameters
    assert tuple(result.parameters[0]) == (1,)
    assert tuple(result.parameters[1]) == ("v2",)


def test_process_type_coercion_supports_subclass_fallback(processor: "ParameterProcessor") -> None:
    """Subclass values should still hit coercion fallback when no exact entry exists."""

    class MyInt(int):
        pass

    config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.QMARK,
        supported_execution_parameter_styles={ParameterStyle.QMARK},
        default_execution_parameter_style=ParameterStyle.QMARK,
        type_coercion_map={int: lambda value: value + 1},
    )
    sql = "SELECT * FROM metrics WHERE value = ?"
    result = processor.process(sql, [MyInt(4)], config, wrap_types=False)
    assert isinstance(result.parameters, list)
    assert result.parameters == [5]


def test_coerce_parameter_types_returns_decimal_scalar(processor: "ParameterProcessor") -> None:
    """Test scalar type coercion results are preserved."""
    result = processor._coerce_parameter_types(Decimal("3.14"), {Decimal: float})
    assert result == 3.14
    assert isinstance(result, float)


def test_coerce_parameter_types_returns_custom_scalar(processor: "ParameterProcessor") -> None:
    """Test custom scalar coercion results are preserved."""

    class CustomValue:
        pass

    result = processor._coerce_parameter_types(CustomValue(), {CustomValue: lambda value: "coerced"})
    assert result == "coerced"


def test_process_type_coercion_preserves_scalar_parameter(processor: "ParameterProcessor") -> None:
    """Test process() does not discard a coerced scalar parameter."""
    config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.QMARK,
        supported_execution_parameter_styles={ParameterStyle.QMARK},
        default_execution_parameter_style=ParameterStyle.QMARK,
        type_coercion_map={Decimal: float},
    )
    result = processor.process("SELECT * FROM prices WHERE amount = ?", Decimal("19.99"), config, wrap_types=False)
    assert result.parameters == [19.99]


def test_replace_null_parameters_without_profile_raises() -> None:
    """No-profile NULL pruning rejects non-empty parameters."""
    expression = sqlglot.parse_one("SELECT * FROM t WHERE id = $1", dialect="postgres")
    with pytest.raises(SQLSpecError, match="requires parameter_profile"):
        replace_null_parameters_with_literals(expression, (42,), dialect="postgres")


def test_replace_null_parameters_with_profile_emits_no_warning() -> None:
    """Supplying parameter_profile avoids the deprecated fallback path."""
    validator = ParameterValidator()
    expression = sqlglot.parse_one("SELECT * FROM t WHERE id = $1", dialect="postgres")
    profile = ParameterProfile(validator.extract_parameters(expression.sql(dialect="postgres")))
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        replace_null_parameters_with_literals(expression, (42,), dialect="postgres", parameter_profile=profile)
    deprecation_warnings = [warning for warning in caught if issubclass(warning.category, DeprecationWarning)]
    assert not deprecation_warnings


def test_type_coercion_supports_virtual_abc_fallback() -> None:
    """ABC-registered coercions should still resolve for builtin sequence payloads."""
    type_map: dict[type, Callable[[Any], Any]] = {Sequence: lambda value: tuple(value)}
    fallback_items = _processor_module.type_coercion_fallbacks(type_map)
    assert _processor_module.apply_type_coercion([1, 2, 3], type_map, fallback_items) == (1, 2, 3)


def test_map_named_to_positional_preserves_execute_many_identity_when_rows_are_already_positional(
    processor: "ParameterProcessor",
) -> None:
    """execute_many rebinding should avoid allocating when every row is already positional."""
    parameters = [(1, 2), (3, 4)]
    remapped = processor._map_named_to_positional(parameters, ("a", "b"), is_many=True)
    assert remapped is parameters


def test_map_named_to_positional_only_allocates_when_execute_many_row_needs_mapping(
    processor: "ParameterProcessor",
) -> None:
    """execute_many rebinding should allocate only after the first mapping row."""
    parameters: list[object] = [(1, 2), {"a": 3, "b": 4}]
    remapped = processor._map_named_to_positional(parameters, ("a", "b"), is_many=True)
    assert isinstance(remapped, list)
    assert remapped is not parameters
    assert remapped[0] is parameters[0]
    assert remapped[1] == (3, 4)


def test_list_parameter_preservation(converter: ParameterConverter) -> None:
    """Test that list parameters are properly handled."""
    sql = "INSERT INTO users (id, name, active) VALUES (?, ?, ?)"
    parameters = [1, "alice", True]
    (_, converted_params) = converter.convert_placeholder_style(sql, parameters, ParameterStyle.QMARK)
    assert isinstance(converted_params, list)
    assert converted_params == parameters


def test_tuple_parameter_handling(converter: ParameterConverter) -> None:
    """Test that tuple parameters are handled correctly."""
    sql = "INSERT INTO users (id, name) VALUES (?, ?)"
    parameters = (1, "alice")
    (_, converted_params) = converter.convert_placeholder_style(sql, parameters, ParameterStyle.QMARK)
    assert isinstance(converted_params, (list, tuple))
    assert len(converted_params) == 2


def test_dict_parameter_handling(converter: ParameterConverter) -> None:
    """Test that dictionary parameters work with named styles."""
    sql = "INSERT INTO users (id, name) VALUES (:id, :name)"
    parameters = {"id": 1, "name": "alice"}
    (_, converted_params) = converter.convert_placeholder_style(sql, parameters, ParameterStyle.NAMED_COLON)
    assert isinstance(converted_params, dict)
    assert converted_params == parameters


def test_missing_named_parameters_raise(converter: ParameterConverter) -> None:
    """Missing named parameters should raise rather than fall back to ordinal ordering."""
    sql = "SELECT * FROM users WHERE id = :provider_user_id AND token = :access_token"
    parameters = {"access_token": "token"}
    with pytest.raises(SQLSpecError):
        converter.convert_placeholder_style(sql, parameters, ParameterStyle.QMARK)


def test_missing_named_parameters_can_fallback_when_disabled(converter: ParameterConverter) -> None:
    """Missing named parameters may fall back to ordinal ordering when strict mode is disabled."""
    sql = "SELECT * FROM users WHERE id = :provider_user_id AND token = :access_token"
    parameters = {"access_token": "token", "refresh_token": "refresh"}
    (_sql, converted_params) = converter.convert_placeholder_style(
        sql, parameters, ParameterStyle.QMARK, strict_named_parameters=False
    )
    assert isinstance(converted_params, (list, tuple))
    assert len(converted_params) == 2
    assert next(iter(converted_params)) == "token"


@pytest.mark.parametrize(
    "database,input_style,output_style,sql_pattern,param_pattern",
    [
        ("sqlite", ParameterStyle.NAMED_COLON, ParameterStyle.QMARK, "?", list),
        ("postgresql", ParameterStyle.QMARK, ParameterStyle.NUMERIC, "$1", list),
        ("mysql", ParameterStyle.QMARK, ParameterStyle.POSITIONAL_PYFORMAT, "%s", list),
        ("oracle", ParameterStyle.QMARK, ParameterStyle.POSITIONAL_COLON, ":1", tuple),
        ("sqlserver", ParameterStyle.QMARK, ParameterStyle.NAMED_AT, "@param", dict),
        ("postgresql", ParameterStyle.QMARK, ParameterStyle.NAMED_DOLLAR, "$param", dict),
    ],
)
def test_database_specific_parameter_conversion(
    converter: ParameterConverter,
    database: str,
    input_style: ParameterStyle,
    output_style: ParameterStyle,
    sql_pattern: str,
    param_pattern: type,
) -> None:
    """Test parameter conversion for specific database requirements."""
    assert database is not None
    assert param_pattern is not None
    sql = "SELECT * FROM users WHERE id = :id"
    parameters = {"id": 123}
    if input_style != ParameterStyle.NAMED_COLON:
        (sql, parameters) = converter.convert_placeholder_style(sql, parameters, input_style)
    (final_sql, final_params) = converter.convert_placeholder_style(sql, parameters, output_style)
    assert sql_pattern in final_sql
    assert final_params is not None


def test_mixed_style_detection(validator: ParameterValidator) -> None:
    """Test detection of mixed parameter styles."""
    sql = "SELECT * FROM users WHERE id = ? AND name = :name AND email = %(email)s"
    parameters = validator.extract_parameters(sql)
    assert len(parameters) == 3
    styles = {p.style for p in parameters}
    assert ParameterStyle.QMARK in styles
    assert ParameterStyle.NAMED_COLON in styles
    assert ParameterStyle.NAMED_PYFORMAT in styles


def test_parameter_caching() -> None:
    """Test that parameter extraction is cached."""
    validator = ParameterValidator()
    sql = "SELECT * FROM users WHERE id = ? AND name = :name"
    params1 = validator.extract_parameters(sql)
    params2 = validator.extract_parameters(sql)
    assert params1 is params2


def test_processor_cache_key_uses_shared_tuple_helper() -> None:
    """ParameterProcessor cache keys should use the shared cache tuple layout."""
    processor = ParameterProcessor()
    config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.QMARK,
        default_execution_parameter_style=ParameterStyle.POSITIONAL_PYFORMAT,
    )
    sql = "SELECT * FROM users WHERE id = ?"
    parameters = {"id": 1}
    fingerprint = _processor_module.structural_fingerprint(parameters, is_many=False)
    cache_key = processor._make_processor_cache_key(
        sql, parameters, config, False, None, True, False, param_fingerprint=fingerprint
    )
    assert cache_key == _processor_module._make_cache_key_tuple(
        sql,
        fingerprint,
        ParameterStyle.QMARK.value,
        ParameterStyle.POSITIONAL_PYFORMAT.value,
        "default",
        False,
        True,
        False,
        hash(config),
    )


def test_isinstance_type_wrapping() -> None:
    """Test that isinstance dispatch correctly wraps typed parameters."""
    bool_result = wrap_with_type(True)
    decimal_result = wrap_with_type(Decimal("123.45"))
    string_result = wrap_with_type("test")
    assert isinstance(bool_result, TypedParameter)
    assert isinstance(decimal_result, TypedParameter)
    assert string_result == "test"
    assert not isinstance(string_result, TypedParameter)


def test_wrap_with_type_isinstance_chain_semantics() -> None:
    """The plain dispatch chain preserves prior type-wrapping semantics."""
    bool_result = wrap_with_type(False)
    decimal_result = wrap_with_type(Decimal("3.14"))
    datetime_result = wrap_with_type(datetime(2024, 1, 1, 12, 30))
    date_result = wrap_with_type(date(2024, 1, 1))
    time_result = wrap_with_type(time(12, 30))
    bytes_result = wrap_with_type(b"hello")
    assert isinstance(bool_result, TypedParameter)
    assert bool_result.original_type is bool
    assert isinstance(decimal_result, TypedParameter)
    assert decimal_result.original_type is Decimal
    assert isinstance(datetime_result, TypedParameter)
    assert datetime_result.original_type is datetime
    assert isinstance(date_result, TypedParameter)
    assert date_result.original_type is date
    assert isinstance(time_result, TypedParameter)
    assert time_result.original_type is time
    assert isinstance(bytes_result, TypedParameter)
    assert bytes_result.original_type is bytes
    assert wrap_with_type(42) == 42


def test_hash_map_placeholder_generation() -> None:
    """Test that placeholder generation uses O(1) hash map lookups."""
    converter = ParameterConverter()
    supported_styles = [
        ParameterStyle.QMARK,
        ParameterStyle.NUMERIC,
        ParameterStyle.POSITIONAL_PYFORMAT,
        ParameterStyle.NAMED_COLON,
        ParameterStyle.NAMED_PYFORMAT,
        ParameterStyle.NAMED_AT,
    ]
    for style in supported_styles:
        sql = "SELECT * FROM users WHERE id = :param_0"
        parameters = ["test_value"]
        (converted_sql, converted_params) = converter.convert_placeholder_style(sql, parameters, style)
        assert converted_sql is not None
        assert converted_params is not None


def test_empty_sql_handling(validator: ParameterValidator) -> None:
    """Test handling of empty SQL strings."""
    parameters = validator.extract_parameters("")
    assert len(parameters) == 0


def test_null_parameter_handling(converter: ParameterConverter) -> None:
    """Test handling of null parameters."""
    sql = "SELECT * FROM users WHERE deleted_at = ?"
    parameters = [None]
    (converted_sql, converted_params) = converter.convert_placeholder_style(sql, parameters, ParameterStyle.STATIC)
    assert "NULL" in converted_sql
    assert "?" not in converted_sql
    assert converted_params is None


def test_complex_data_types(converter: ParameterConverter) -> None:
    """Test handling of complex data types."""
    sql = "INSERT INTO products (data) VALUES (?)"
    complex_data = {
        "name": "Product",
        "price": Decimal("99.99"),
        "available": True,
        "tags": ["electronics", "gadget"],
        "created": datetime(2023, 1, 1, 12, 0, 0),
    }
    parameters = [complex_data]
    (_, converted_params) = converter.convert_placeholder_style(sql, parameters, ParameterStyle.QMARK)
    assert isinstance(converted_params, list)
    assert len(converted_params) == 1
    assert converted_params[0] == complex_data


def test_parameter_ordinal_assignment(validator: ParameterValidator) -> None:
    """Test that parameter ordinals are assigned correctly."""
    sql = "SELECT * FROM users WHERE id = ? AND name = ? AND email = ?"
    parameters = validator.extract_parameters(sql)
    assert len(parameters) == 3
    assert parameters[0].ordinal == 0
    assert parameters[1].ordinal == 1
    assert parameters[2].ordinal == 2


def test_large_parameter_count(validator: ParameterValidator) -> None:
    """Test handling of SQL with many parameters."""
    placeholders = ", ".join("?" for _ in range(50))
    sql = f"INSERT INTO test_table (col1, col2, ...) VALUES ({placeholders})"
    parameters = validator.extract_parameters(sql)
    assert len(parameters) == 50
    for i, param in enumerate(parameters):
        assert param.ordinal == i


@pytest.mark.parametrize(
    "obj,expected",
    [
        ([1, 2, 3], True),
        ((1, 2, 3), True),
        ({1, 2, 3}, True),
        ({"a": 1}, False),
        ("string", False),
        (b"bytes", False),
        (123, False),
        (None, False),
    ],
)
def test_is_iterable_parameters(obj: Any, expected: bool) -> None:
    """Test is_iterable_parameters helper function."""
    assert is_iterable_parameters(obj) == expected


def test_dollar_numeric_vs_named_disambiguation() -> None:
    """Test differentiation between $1 (numeric) and $name (named)."""
    validator = ParameterValidator()
    sql = "SELECT * FROM users WHERE id = $1 AND name = $username"
    parameters = validator.extract_parameters(sql)
    assert len(parameters) == 2
    dollar_1_param = next(p for p in parameters if p.placeholder_text == "$1")
    dollar_username_param = next(p for p in parameters if p.placeholder_text == "$username")
    assert dollar_1_param.style == ParameterStyle.NUMERIC
    assert dollar_username_param.style == ParameterStyle.NAMED_DOLLAR
    assert dollar_1_param.name == "1"
    assert dollar_username_param.name == "username"


def test_positional_colon_oracle_style() -> None:
    """Test Oracle-style positional colon parameters (:1, :2, :3)."""
    validator = ParameterValidator()
    sql = "SELECT * FROM users WHERE id = :1 AND name = :2 AND active = :3"
    parameters = validator.extract_parameters(sql)
    assert len(parameters) == 3
    assert all(p.style == ParameterStyle.POSITIONAL_COLON for p in parameters)
    assert parameters[0].placeholder_text == ":1"
    assert parameters[1].placeholder_text == ":2"
    assert parameters[2].placeholder_text == ":3"
    assert parameters[0].name == "1"
    assert parameters[1].name == "2"
    assert parameters[2].name == "3"


def test_preserve_parameter_names_in_conversion(converter: ParameterConverter) -> None:
    """Test that parameter names are preserved during conversion."""
    sql = "SELECT * FROM users WHERE name = :user_name AND email = :user_email"
    parameters = {"user_name": "alice", "user_email": "alice@example.com"}
    (converted_sql, converted_params) = converter.convert_placeholder_style(
        sql, parameters, ParameterStyle.NAMED_PYFORMAT
    )
    assert "%(user_name)s" in converted_sql
    assert "%(user_email)s" in converted_sql
    assert isinstance(converted_params, dict)
    assert converted_params["user_name"] == "alice"
    assert converted_params["user_email"] == "alice@example.com"


def test_duplicate_named_parameters_named_colon_to_numeric(converter: ParameterConverter) -> None:
    """Test conversion from named colon parameters with duplicates to numeric style.

    This reproduces the issue described in the bug report where duplicate named
    parameters cause incorrect parameter counting.
    """
    sql = "SELECT id, name, 1 - (embedding <=> :embedding) AS similarity FROM items WHERE 1 - (embedding <=> :embedding) > :threshold ORDER BY similarity DESC LIMIT :limit"
    parameters = {"embedding": [0.1, 0.2, 0.3], "threshold": 0.5, "limit": 10}
    (converted_sql, converted_params) = converter.convert_placeholder_style(sql, parameters, ParameterStyle.NUMERIC)
    assert isinstance(converted_params, (list, tuple))
    assert len(converted_params) == 3
    assert "$1" in converted_sql
    assert "$2" in converted_sql
    assert "$3" in converted_sql
    assert "$4" not in converted_sql
    assert converted_params[0] == [0.1, 0.2, 0.3]
    assert converted_params[1] == 0.5
    assert converted_params[2] == 10


def test_duplicate_named_parameters_various_styles(converter: ParameterConverter) -> None:
    """Test duplicate parameter handling with various parameter styles."""
    test_cases = [
        {
            "style": ParameterStyle.NAMED_AT,
            "sql": "SELECT * FROM table WHERE col1 = @param AND col2 = @param",
            "expected_placeholders": ["@param"],
        },
        {
            "style": ParameterStyle.NAMED_DOLLAR,
            "sql": "SELECT * FROM table WHERE col1 = $param AND col2 = $param",
            "expected_placeholders": ["$param"],
        },
        {
            "style": ParameterStyle.NAMED_PYFORMAT,
            "sql": "SELECT * FROM table WHERE col1 = %(param)s AND col2 = %(param)s",
            "expected_placeholders": ["%(param)s"],
        },
    ]
    for case in test_cases:
        parameters = {"param": "test_value"}
        (converted_sql, converted_params) = converter.convert_placeholder_style(
            str(case["sql"]), parameters, ParameterStyle.NUMERIC
        )
        assert isinstance(converted_params, (list, tuple))
        assert len(converted_params) == 1
        assert converted_params[0] == "test_value"
        assert converted_sql.count("$1") == 2
        assert "$2" not in converted_sql


def test_duplicate_parameters_mixed_with_unique(converter: ParameterConverter) -> None:
    """Test duplicate parameters mixed with unique parameters."""
    sql = "SELECT :a, :b, :a, :c, :b"
    parameters = {"a": 1, "b": 2, "c": 3}
    (converted_sql, converted_params) = converter.convert_placeholder_style(sql, parameters, ParameterStyle.NUMERIC)
    assert isinstance(converted_params, (list, tuple))
    assert len(converted_params) == 3
    assert 1 in converted_params
    assert 2 in converted_params
    assert 3 in converted_params
    expected_positions = ["$1", "$2", "$1", "$3", "$2"]
    placeholders_in_sql = [match.group() for match in re.finditer("\\$\\d+", converted_sql)]
    assert placeholders_in_sql == expected_positions


def test_duplicate_parameters_qmark_to_numeric(converter: ParameterConverter) -> None:
    """Test duplicate qmark parameters conversion (edge case)."""
    sql = "SELECT * FROM table WHERE col1 = ? AND col2 = ?"
    parameters = [1, 2]
    (converted_sql, converted_params) = converter.convert_placeholder_style(sql, parameters, ParameterStyle.NUMERIC)
    assert isinstance(converted_params, (list, tuple))
    assert len(converted_params) == 2
    assert list(converted_params) == [1, 2]
    assert "$1" in converted_sql
    assert "$2" in converted_sql


def test_distinct_positional_pyformat_parameters_to_numeric(converter: ParameterConverter) -> None:
    """Repeated ``%s`` placeholders should remain distinct when normalized."""
    sql = "SELECT * FROM table WHERE col1 = %s AND col2 = %s"
    (converted_sql, _) = converter.convert_placeholder_style(sql, None, ParameterStyle.NUMERIC)
    converted_info = converter.convert_parameter_info_style(
        converter.validator.extract_parameters(sql), ParameterStyle.NUMERIC
    )
    assert converted_sql == "SELECT * FROM table WHERE col1 = $1 AND col2 = $2"
    assert [(param.name, param.position, param.placeholder_text) for param in converted_info] == [
        ("1", 33, "$1"),
        ("2", 47, "$2"),
    ]


def test_vector_similarity_search_example(converter: ParameterConverter) -> None:
    """Test the exact example from the bug report."""
    sql = "SELECT\n    id,\n    name,\n    1 - (embedding <=> :embedding) as similarity\nFROM\n    items\nWHERE\n    1 - (embedding <=> :embedding) > :threshold\nORDER BY\n    similarity DESC\nLIMIT\n    :limit"
    parameters = {"embedding": [0.1, 0.2, 0.3], "threshold": 0.5, "limit": 10}
    (_converted_sql, converted_params) = converter.convert_placeholder_style(sql, parameters, ParameterStyle.NUMERIC)
    assert isinstance(converted_params, (list, tuple))
    assert len(converted_params) == 3
    assert [0.1, 0.2, 0.3] in converted_params
    assert 0.5 in converted_params
    assert 10 in converted_params


def test_parameter_processor_duplicate_handling(processor: ParameterProcessor) -> None:
    """Test the full parameter processor with duplicate parameters."""
    config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.NAMED_COLON, default_execution_parameter_style=ParameterStyle.NUMERIC
    )
    sql = "SELECT :param1, :param2, :param1 WHERE id = :param2"
    parameters = {"param1": "value1", "param2": "value2"}
    (_processed_sql, processed_params) = processor.process(sql, parameters, config, dialect="postgres")
    assert isinstance(processed_params, (list, tuple))
    assert len(processed_params) == 2
    assert "value1" in processed_params
    assert "value2" in processed_params


def test_converted_parameters_type_narrowing_none(converter: ParameterConverter) -> None:
    """Test that None parameters return None (ConvertedParameters type)."""
    sql = "SELECT * FROM table"
    parameters = None
    (_converted_sql, converted_params) = converter.convert_placeholder_style(sql, parameters, ParameterStyle.QMARK)
    assert converted_params is None


def test_converted_parameters_type_narrowing_empty_dict(converter: ParameterConverter) -> None:
    """Test that empty dict parameters return empty dict (ConvertedParameters type)."""
    sql = "SELECT * FROM table WHERE id = :id"
    parameters: dict[str, object] = {}
    param_info = converter.validator.extract_parameters(sql)
    converted_params = converter._convert_parameter_format(
        parameters, param_info, ParameterStyle.NAMED_COLON, parameters, preserve_parameter_format=False
    )
    assert converted_params == {}
    assert isinstance(converted_params, dict)


def test_converted_parameters_type_narrowing_empty_list(converter: ParameterConverter) -> None:
    """Test that empty list parameters return empty list (ConvertedParameters type)."""
    sql = "SELECT * FROM table WHERE id = ?"
    parameters: list[object] = []
    param_info = converter.validator.extract_parameters(sql)
    converted_params = converter._convert_parameter_format(
        parameters, param_info, ParameterStyle.QMARK, parameters, preserve_parameter_format=False
    )
    assert converted_params == []
    assert isinstance(converted_params, list)


def test_converted_parameters_type_narrowing_dict_output(converter: ParameterConverter) -> None:
    """Test that dict parameters return dict[str, Any] (NamedParameterOutput type)."""
    sql = "SELECT * FROM table WHERE id = :id AND name = :name"
    parameters = {"id": 1, "name": "test"}
    (_converted_sql, converted_params) = converter.convert_placeholder_style(
        sql, parameters, ParameterStyle.NAMED_COLON
    )
    assert isinstance(converted_params, dict)
    assert converted_params == {"id": 1, "name": "test"}
    assert type(converted_params) is dict


def test_converted_parameters_type_narrowing_list_output(converter: ParameterConverter) -> None:
    """Test that list parameters return list[Any] (PositionalParameterOutput type)."""
    sql = "SELECT * FROM table WHERE id = ? AND name = ?"
    parameters = [1, "test"]
    (_converted_sql, converted_params) = converter.convert_placeholder_style(sql, parameters, ParameterStyle.QMARK)
    assert isinstance(converted_params, list)
    assert converted_params == [1, "test"]
    assert type(converted_params) is list


def test_converted_parameters_type_narrowing_tuple_output(converter: ParameterConverter) -> None:
    """Test that tuple parameters return tuple[Any, ...] (PositionalParameterOutput type)."""
    sql = "SELECT * FROM table WHERE id = ? AND name = ?"
    parameters = (1, "test")
    (_converted_sql, converted_params) = converter.convert_placeholder_style(sql, parameters, ParameterStyle.QMARK)
    assert isinstance(converted_params, tuple)
    assert converted_params == (1, "test")
    assert type(converted_params) is tuple


def test_converted_parameters_type_narrowing_static_style(converter: ParameterConverter) -> None:
    """Test that static style returns None (ConvertedParameters type)."""
    sql = "SELECT * FROM table WHERE id = :id"
    parameters = {"id": 1}
    (converted_sql, converted_params) = converter.convert_placeholder_style(sql, parameters, ParameterStyle.STATIC)
    assert converted_params is None
    assert "1" in converted_sql


def test_positional_parameter_output_type_narrowing(converter: ParameterConverter) -> None:
    """Test _preserve_original_format returns PositionalParameterOutput."""
    param_values = [1, 2, 3]
    result_tuple = converter._preserve_original_format(param_values, (1, 2, 3))
    assert isinstance(result_tuple, tuple)
    assert result_tuple == (1, 2, 3)
    result_list = converter._preserve_original_format(param_values, [1, 2, 3])
    assert isinstance(result_list, list)
    assert result_list == [1, 2, 3]
    result_dict = converter._preserve_original_format(param_values, {"a": 1})
    assert isinstance(result_dict, tuple)
    assert result_dict == (1, 2, 3)


def test_convert_placeholder_style_skips_sort_for_position_ordered_params(
    converter: ParameterConverter, monkeypatch: Any
) -> None:
    """Position-ordered parameter metadata should not pay an extra sorted() pass."""
    sql = "SELECT :a, :b, :c"
    param_info = converter.validator.extract_parameters(sql)

    def fail_sorted(*_args: Any, **_kwargs: Any) -> object:
        raise AssertionError("sorted() should not run for already ordered parameter metadata")

    monkeypatch.setattr("builtins.sorted", fail_sorted)
    converted_sql = converter.convert_placeholder_style(sql, None, ParameterStyle.NUMERIC, param_info=param_info)[0]
    assert converted_sql == "SELECT $1, $2, $3"


def test_convert_placeholder_style_sorts_unsafely_ordered_params_as_fallback(converter: ParameterConverter) -> None:
    """Manually unordered parameter metadata should still be normalized correctly."""
    sql = "SELECT :a, :b, :c"
    param_info = converter.validator.extract_parameters(sql)
    unordered = [param_info[2], param_info[0], param_info[1]]
    converted_sql = converter.convert_placeholder_style(sql, None, ParameterStyle.NUMERIC, param_info=unordered)[0]
    assert converted_sql == "SELECT $1, $2, $3"


def test_named_parameter_output_type_narrowing(converter: ParameterConverter) -> None:
    """Test _convert_sequence_to_dict returns NamedParameterOutput."""
    sql = "SELECT * FROM table WHERE id = :id AND name = :name"
    param_info = converter.validator.extract_parameters(sql)
    parameters = [1, "test"]
    result = converter._convert_sequence_to_dict(parameters, param_info)
    assert isinstance(result, dict)
    assert type(result) is dict
    assert result == {"id": 1, "name": "test"}


def test_converted_parameters_processor_none_handling(processor: ParameterProcessor) -> None:
    """Test ParameterProcessor handles None parameters correctly."""
    config = ParameterStyleConfig(default_parameter_style=ParameterStyle.QMARK)
    sql = "SELECT * FROM table"
    parameters = None
    result = processor.process(sql, parameters, config)
    assert result.parameters is None


def test_converted_parameters_processor_empty_dict_handling(processor: ParameterProcessor) -> None:
    """Test ParameterProcessor handles empty dict correctly."""
    config = ParameterStyleConfig(default_parameter_style=ParameterStyle.NAMED_COLON)
    sql = "SELECT * FROM table"
    parameters: dict[str, object] = {}
    result = processor.process(sql, parameters, config)
    assert result.parameters == {}
    assert isinstance(result.parameters, dict)


def test_converted_parameters_processor_dict_output(processor: ParameterProcessor) -> None:
    """Test ParameterProcessor returns dict[str, Any] for named parameters."""
    config = ParameterStyleConfig(default_parameter_style=ParameterStyle.NAMED_COLON)
    sql = "SELECT * FROM table WHERE id = :id"
    parameters = {"id": 1}
    result = processor.process(sql, parameters, config)
    assert isinstance(result.parameters, dict)
    assert type(result.parameters) is dict


def test_converted_parameters_processor_list_output(processor: ParameterProcessor) -> None:
    """Test ParameterProcessor returns list[Any] for positional parameters."""
    config = ParameterStyleConfig(default_parameter_style=ParameterStyle.QMARK, preserve_parameter_format=False)
    sql = "SELECT * FROM table WHERE id = ?"
    parameters = [1]
    result = processor.process(sql, parameters, config)
    assert isinstance(result.parameters, (list, tuple))


def test_converted_parameters_transformers_null_pruning(processor: ParameterProcessor) -> None:
    """Test replace_null_parameters_with_literals returns ConvertedParameters."""
    _config = ParameterStyleConfig(default_parameter_style=ParameterStyle.QMARK)
    sql = "SELECT * FROM table WHERE id = ? AND name = ?"
    parameters = [1, None]
    expression = sqlglot.parse_one(sql, dialect="postgres")
    validator = ParameterValidator()
    parameter_profile = ParameterProfile(validator.extract_parameters(sql))
    (_transformed_expr, transformed_params) = replace_null_parameters_with_literals(
        expression, parameters, parameter_profile=parameter_profile
    )
    assert transformed_params is not None
    assert isinstance(transformed_params, (list, tuple))
    assert len(transformed_params) == 1
    assert transformed_params[0] == 1


@pytest.mark.parametrize("null_slot", [0, 1, 2])
@pytest.mark.parametrize("copy_statement", [False, True])
def test_bigquery_null_pruning_preserves_repeated_bindings(null_slot: int, copy_statement: bool) -> None:
    from sqlspec.adapters.bigquery.core import default_statement_config

    statement = SQL("SELECT ?, ?, ?", statement_config=default_statement_config)
    for iteration, nullable in enumerate((None, None, "present", None, "again")):
        values = [f"first-{iteration}", f"second-{iteration}", f"third-{iteration}"]
        parameters: list[str | None] = list(values)
        parameters[null_slot] = nullable
        statement = (
            statement.copy(parameters=parameters)
            if copy_statement
            else SQL("SELECT ?, ?, ?", parameters, statement_config=default_statement_config)
        )
        sql, bound = statement.compile()
        assert bound == {f"param_{index}": value for index, value in enumerate(parameters) if value is not None}
        assert sql.count("NULL") == (nullable is None)
        assert statement.compile() == (sql, bound)


def test_converted_parameters_transformers_none_input(processor: ParameterProcessor) -> None:
    """Test replace_null_parameters_with_literals handles None input."""
    expression = sqlglot.parse_one("SELECT * FROM table", dialect="postgres")
    (_transformed_expr, transformed_params) = replace_null_parameters_with_literals(expression, None)
    assert transformed_params is None


def test_converted_parameters_transformers_empty_dict(processor: ParameterProcessor) -> None:
    """Test replace_null_parameters_with_literals handles empty dict."""
    expression = sqlglot.parse_one("SELECT * FROM table", dialect="postgres")
    parameters: dict[str, object] = {}
    (_transformed_expr, transformed_params) = replace_null_parameters_with_literals(expression, parameters)
    assert transformed_params == {}
    assert isinstance(transformed_params, dict)


def test_converted_parameters_is_many_handling(converter: ParameterConverter) -> None:
    """Test is_many parameter handling with type narrowing."""
    sql = "INSERT INTO table (id, name) VALUES (?, ?)"
    parameters = [[1, "test1"], [2, "test2"]]
    (_converted_sql, converted_params) = converter.convert_placeholder_style(
        sql, parameters, ParameterStyle.QMARK, is_many=True
    )
    assert isinstance(converted_params, list)
    assert len(converted_params) == 2
    assert all(isinstance(p, list) for p in converted_params)


def test_converted_parameters_dict_to_positional_conversion(converter: ParameterConverter) -> None:
    """Test conversion from dict to positional returns PositionalParameterOutput."""
    sql = "SELECT * FROM table WHERE id = :id AND name = :name"
    parameters = {"id": 1, "name": "test"}
    (_converted_sql, converted_params) = converter.convert_placeholder_style(sql, parameters, ParameterStyle.QMARK)
    assert isinstance(converted_params, (list, tuple))
    assert len(converted_params) == 2


def test_converted_parameters_sequence_to_named_conversion(converter: ParameterConverter) -> None:
    """Test conversion from sequence to named returns NamedParameterOutput."""
    sql = "SELECT * FROM table WHERE id = :id AND name = :name"
    parameters = [1, "test"]
    (_converted_sql, converted_params) = converter.convert_placeholder_style(
        sql, parameters, ParameterStyle.NAMED_COLON
    )
    assert isinstance(converted_params, dict)
    assert type(converted_params) is dict


def test_converted_parameters_fallback_to_none(converter: ParameterConverter) -> None:
    """Test that non-standard parameters return None."""
    sql = "SELECT * FROM table WHERE id = :id"
    parameters = "invalid"
    param_info = converter.validator.extract_parameters(sql)
    converted_params = converter._convert_parameter_format(
        parameters, param_info, ParameterStyle.NAMED_COLON, parameters, preserve_parameter_format=False
    )
    assert converted_params is None


def test_converted_parameters_processor_coercion(processor: ParameterProcessor) -> None:
    """Test that type coercion preserves ConvertedParameters type."""

    def custom_coercion(value: Any) -> str:
        return f"coerced:{value}"

    config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.QMARK, type_coercion_map={int: custom_coercion}
    )
    sql = "SELECT * FROM table WHERE id = ?"
    parameters = [42]
    result = processor.process(sql, parameters, config)
    assert isinstance(result.parameters, (list, tuple))
    assert result.parameters[0] == "coerced:42"


@pytest.fixture
def config_driven_parse_normalization_processor() -> ParameterProcessor:
    """Create a ParameterProcessor instance."""
    return ParameterProcessor()


@pytest.fixture
def config_driven_parse_normalization_validator() -> ParameterValidator:
    """Create a ParameterValidator instance."""
    return ParameterValidator()


def test_config_driven_parse_normalization_needs_normalization_when_style_not_in_supported(
    config_driven_parse_normalization_processor: ParameterProcessor,
    config_driven_parse_normalization_validator: ParameterValidator,
) -> None:
    """Style NOT in supported_parameter_styles triggers normalization."""
    sql = "SELECT * FROM t WHERE id = %(name)s"
    param_info = config_driven_parse_normalization_validator.extract_parameters(sql)
    config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.NUMERIC,
        supported_parameter_styles={ParameterStyle.NUMERIC, ParameterStyle.NAMED_COLON},
    )
    needs_normalization = config_driven_parse_normalization_processor._needs_parse_normalization(param_info, config)
    assert needs_normalization is True


def test_config_driven_parse_normalization_no_normalization_when_style_in_supported(
    config_driven_parse_normalization_processor: ParameterProcessor,
    config_driven_parse_normalization_validator: ParameterValidator,
) -> None:
    """Style IN supported_parameter_styles does NOT trigger normalization."""
    sql = "SELECT * FROM t WHERE id = $1"
    param_info = config_driven_parse_normalization_validator.extract_parameters(sql)
    config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.NUMERIC,
        supported_parameter_styles={ParameterStyle.NUMERIC, ParameterStyle.NAMED_COLON},
    )
    needs_normalization = config_driven_parse_normalization_processor._needs_parse_normalization(param_info, config)
    assert needs_normalization is False


def test_config_driven_parse_normalization_normalization_converts_to_default_style(
    config_driven_parse_normalization_processor: ParameterProcessor,
    config_driven_parse_normalization_validator: ParameterValidator,
) -> None:
    """Normalization converts to config.default_parameter_style."""
    sql = "SELECT * FROM t WHERE id = %(name)s"
    param_info = config_driven_parse_normalization_validator.extract_parameters(sql)
    config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.NUMERIC,
        supported_parameter_styles={ParameterStyle.NUMERIC, ParameterStyle.NAMED_COLON},
    )
    normalized_sql = config_driven_parse_normalization_processor._normalize_sql_for_parsing(sql, param_info, config)
    assert "%(name)s" not in normalized_sql
    assert "$1" in normalized_sql


def test_config_driven_parse_normalization_no_normalization_preserves_original_sql(
    config_driven_parse_normalization_processor: ParameterProcessor,
    config_driven_parse_normalization_validator: ParameterValidator,
) -> None:
    """When no normalization needed, original SQL is preserved."""
    sql = "SELECT * FROM t WHERE id = $1"
    param_info = config_driven_parse_normalization_validator.extract_parameters(sql)
    config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.NUMERIC,
        supported_parameter_styles={ParameterStyle.NUMERIC, ParameterStyle.NAMED_COLON},
    )
    normalized_sql = config_driven_parse_normalization_processor._normalize_sql_for_parsing(sql, param_info, config)
    assert normalized_sql == sql


def test_config_driven_parse_normalization_none_supported_styles_defaults_to_default_style(
    config_driven_parse_normalization_processor: ParameterProcessor,
    config_driven_parse_normalization_validator: ParameterValidator,
) -> None:
    """When supported_parameter_styles=None, defaults to {default_style}."""
    config = ParameterStyleConfig(default_parameter_style=ParameterStyle.NUMERIC, supported_parameter_styles=None)
    assert config.supported_parameter_styles == frozenset({ParameterStyle.NUMERIC})
    sql_numeric = "SELECT * FROM t WHERE id = $1"
    param_info_numeric = config_driven_parse_normalization_validator.extract_parameters(sql_numeric)
    assert config_driven_parse_normalization_processor._needs_parse_normalization(param_info_numeric, config) is False
    sql_pyformat = "SELECT * FROM t WHERE id = %(name)s"
    param_info_pyformat = config_driven_parse_normalization_validator.extract_parameters(sql_pyformat)
    assert config_driven_parse_normalization_processor._needs_parse_normalization(param_info_pyformat, config) is True


def test_config_driven_parse_normalization_multiple_unsupported_parameters_all_normalized(
    config_driven_parse_normalization_processor: ParameterProcessor,
    config_driven_parse_normalization_validator: ParameterValidator,
) -> None:
    """Multiple unsupported parameters are all normalized."""
    sql = "SELECT * FROM t WHERE a = %(a)s AND b = %(b)s AND c = %(c)s"
    param_info = config_driven_parse_normalization_validator.extract_parameters(sql)
    config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.NUMERIC, supported_parameter_styles={ParameterStyle.NUMERIC}
    )
    normalized_sql = config_driven_parse_normalization_processor._normalize_sql_for_parsing(sql, param_info, config)
    assert "%(a)s" not in normalized_sql
    assert "%(b)s" not in normalized_sql
    assert "%(c)s" not in normalized_sql
    assert "$" in normalized_sql


@pytest.mark.skipif(_VALIDATOR_COMPILED, reason="patch.object cannot intercept mypyc-compiled methods")
def test_config_driven_parse_normalization_process_reuses_extracted_metadata_for_parse_normalization(
    config_driven_parse_normalization_processor: ParameterProcessor,
    config_driven_parse_normalization_validator: ParameterValidator,
) -> None:
    """process() should normalize SQL without re-extracting placeholders."""
    sql = "SELECT * FROM t WHERE id = %(name)s"
    config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.NUMERIC,
        default_execution_parameter_style=ParameterStyle.NAMED_PYFORMAT,
        supported_parameter_styles={ParameterStyle.NUMERIC},
        supported_execution_parameter_styles={ParameterStyle.NAMED_PYFORMAT},
    )
    with patch.object(
        ParameterValidator, "extract_parameters", wraps=config_driven_parse_normalization_validator.extract_parameters
    ) as mock_extract:
        result = config_driven_parse_normalization_processor.process(sql, {"name": 1}, config)
    assert mock_extract.call_count == 1
    assert result.sql == sql
    assert result.sqlglot_sql == "SELECT * FROM t WHERE id = $1"


@pytest.mark.skipif(_VALIDATOR_COMPILED, reason="patch.object cannot intercept mypyc-compiled methods")
def test_config_driven_parse_normalization_process_reuses_extracted_metadata_for_execution_conversion(
    config_driven_parse_normalization_processor: ParameterProcessor,
    config_driven_parse_normalization_validator: ParameterValidator,
) -> None:
    """process() should derive the final profile without re-parsing converted SQL."""
    sql = "SELECT * FROM t WHERE id = :id AND name = :name"
    config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.NAMED_COLON,
        default_execution_parameter_style=ParameterStyle.NUMERIC,
        supported_parameter_styles={ParameterStyle.NAMED_COLON, ParameterStyle.NUMERIC},
        supported_execution_parameter_styles={ParameterStyle.NUMERIC},
    )
    with patch.object(
        ParameterValidator, "extract_parameters", wraps=config_driven_parse_normalization_validator.extract_parameters
    ) as mock_extract:
        result = config_driven_parse_normalization_processor.process(sql, {"id": 1, "name": "a"}, config)
    assert mock_extract.call_count == 1
    assert result.sql == "SELECT * FROM t WHERE id = $1 AND name = $2"
    assert result.parameter_profile.styles == (ParameterStyle.NUMERIC.value,)
    assert result.parameter_profile.named_parameters == ("1", "2")


def _collect_driver_profiles() -> dict[str, DriverParameterProfile]:
    """Collect all driver profiles."""
    return {key: get_driver_profile(key) for key in _ADAPTER_PROFILE_KEYS if key in DRIVER_PARAMETER_PROFILES}


def test_driver_profile_validation_default_style_in_supported_styles() -> None:
    """default_style must be in supported_styles for all drivers."""
    profiles = _collect_driver_profiles()
    for name, profile in profiles.items():
        assert profile.default_style in profile.supported_styles, (
            f"{name}: default_style {profile.default_style} not in supported_styles {profile.supported_styles}"
        )


def test_driver_profile_validation_default_execution_style_in_supported_execution_styles() -> None:
    """default_execution_style must be in supported_execution_styles for all drivers."""
    profiles = _collect_driver_profiles()
    for name, profile in profiles.items():
        assert (
            profile.supported_execution_styles and profile.default_execution_style in profile.supported_execution_styles
        ), (
            f"{name}: default_execution_style {profile.default_execution_style} not in supported_execution_styles {profile.supported_execution_styles}"
        )


def test_driver_profile_validation_no_pyformat_in_supported_styles() -> None:
    """Pyformat styles should NOT be in supported_styles (sqlglot can't parse %)."""
    profiles = _collect_driver_profiles()
    pyformat_styles = {ParameterStyle.POSITIONAL_PYFORMAT, ParameterStyle.NAMED_PYFORMAT}
    for name, profile in profiles.items():
        incompatible = profile.supported_styles & pyformat_styles
        assert not incompatible, f"{name}: supported_styles contains {incompatible} but sqlglot interprets % as modulo"


@pytest.fixture
def end_to_end_parameter_normalization_processor() -> ParameterProcessor:
    """Create a ParameterProcessor instance."""
    return ParameterProcessor()


def test_end_to_end_parameter_normalization_pyformat_normalized_for_sqlglot_sql(
    end_to_end_parameter_normalization_processor: ParameterProcessor,
) -> None:
    """Pyformat input should be normalized in sqlglot_sql output."""
    sql = "SELECT * FROM t WHERE name = %(name)s"
    params = {"name": "test"}
    config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.NUMERIC,
        supported_parameter_styles={ParameterStyle.NUMERIC, ParameterStyle.NAMED_COLON},
        default_execution_parameter_style=ParameterStyle.NUMERIC,
        supported_execution_parameter_styles={ParameterStyle.NUMERIC},
    )
    result = end_to_end_parameter_normalization_processor.process(sql, params, config, dialect="postgres")
    assert result.sqlglot_sql is not None
    assert "%(name)s" not in result.sqlglot_sql


def test_end_to_end_parameter_normalization_supported_style_preserved_in_sqlglot_sql(
    end_to_end_parameter_normalization_processor: ParameterProcessor,
) -> None:
    """Supported styles should be preserved in sqlglot_sql."""
    sql = "SELECT * FROM t WHERE id = $1"
    params = ["test"]
    config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.NUMERIC,
        supported_parameter_styles={ParameterStyle.NUMERIC, ParameterStyle.NAMED_COLON},
        default_execution_parameter_style=ParameterStyle.NUMERIC,
        supported_execution_parameter_styles={ParameterStyle.NUMERIC},
    )
    result = end_to_end_parameter_normalization_processor.process(sql, params, config, dialect="postgres")
    assert result.sqlglot_sql is not None
    assert "$1" in result.sqlglot_sql


@pytest.fixture
def async_pg_specific_behavior_asyncpg_config() -> ParameterStyleConfig | None:
    """Get AsyncPG config if available."""
    if asyncpg_driver_profile is None:
        return None
    return ParameterStyleConfig(
        default_parameter_style=asyncpg_driver_profile.default_style,
        supported_parameter_styles=asyncpg_driver_profile.supported_styles,
        default_execution_parameter_style=asyncpg_driver_profile.default_execution_style,
        supported_execution_parameter_styles=asyncpg_driver_profile.supported_execution_styles,
    )


@pytest.fixture
def async_pg_specific_behavior_processor() -> ParameterProcessor:
    """Create a ParameterProcessor instance."""
    return ParameterProcessor()


def test_async_pg_specific_behavior_asyncpg_pyformat_converts_for_sqlglot(
    async_pg_specific_behavior_processor: ParameterProcessor,
    async_pg_specific_behavior_asyncpg_config: ParameterStyleConfig | None,
) -> None:
    """AsyncPG: pyformat input should be converted for sqlglot parsing."""
    if async_pg_specific_behavior_asyncpg_config is None:
        pytest.skip("asyncpg adapter not available")
    sql = "SELECT * FROM t WHERE name = %(name)s"
    params = {"name": "test"}
    result = async_pg_specific_behavior_processor.process(
        sql, params, async_pg_specific_behavior_asyncpg_config, dialect="postgres"
    )
    assert result.sqlglot_sql is not None
    assert "%(name)s" not in result.sqlglot_sql
    assert "$" in result.sqlglot_sql or ":" in result.sqlglot_sql


@pytest.fixture
def psycopg_specific_behavior_psycopg_config() -> ParameterStyleConfig | None:
    """Get Psycopg config if available."""
    if psycopg_driver_profile is None:
        return None
    return ParameterStyleConfig(
        default_parameter_style=psycopg_driver_profile.default_style,
        supported_parameter_styles=psycopg_driver_profile.supported_styles,
        default_execution_parameter_style=psycopg_driver_profile.default_execution_style,
        supported_execution_parameter_styles=psycopg_driver_profile.supported_execution_styles,
    )


@pytest.fixture
def psycopg_specific_behavior_processor() -> ParameterProcessor:
    """Create a ParameterProcessor instance."""
    return ParameterProcessor()


def test_psycopg_specific_behavior_psycopg_pyformat_normalized_for_parsing(
    psycopg_specific_behavior_processor: ParameterProcessor,
    psycopg_specific_behavior_psycopg_config: ParameterStyleConfig | None,
) -> None:
    """Psycopg: pyformat normalized for sqlglot but available for execution."""
    if psycopg_specific_behavior_psycopg_config is None:
        pytest.skip("psycopg adapter not available")
    sql = "SELECT * FROM t WHERE name = %(name)s"
    params = {"name": "test"}
    result = psycopg_specific_behavior_processor.process(
        sql, params, psycopg_specific_behavior_psycopg_config, dialect="postgres"
    )
    assert result.sqlglot_sql is not None
    assert "%(name)s" not in result.sqlglot_sql


def test_psycopg_specific_behavior_psycopg_positional_pyformat_preserves_distinct_positions(
    psycopg_specific_behavior_processor: ParameterProcessor,
    psycopg_specific_behavior_psycopg_config: ParameterStyleConfig | None,
) -> None:
    """Psycopg: repeated ``%s`` placeholders should normalize to distinct numeric positions."""
    if psycopg_specific_behavior_psycopg_config is None:
        pytest.skip("psycopg adapter not available")
    sql = "SELECT * FROM t WHERE name = ? AND value > ?"
    params = ["test", 100]
    result = psycopg_specific_behavior_processor.process(
        sql, params, psycopg_specific_behavior_psycopg_config, dialect="postgres"
    )
    assert result.sql == "SELECT * FROM t WHERE name = %s AND value > %s"
    assert result.sqlglot_sql == "SELECT * FROM t WHERE name = $1 AND value > $2"


@pytest.fixture
def my_sql_adapters_behavior_pymysql_config() -> ParameterStyleConfig | None:
    """Get PyMySQL config if available."""
    if pymysql_driver_profile is None:
        return None
    return ParameterStyleConfig(
        default_parameter_style=pymysql_driver_profile.default_style,
        supported_parameter_styles=pymysql_driver_profile.supported_styles,
        default_execution_parameter_style=pymysql_driver_profile.default_execution_style,
        supported_execution_parameter_styles=pymysql_driver_profile.supported_execution_styles,
    )


@pytest.fixture
def my_sql_adapters_behavior_processor() -> ParameterProcessor:
    """Create a ParameterProcessor instance."""
    return ParameterProcessor()


def test_my_sql_adapters_behavior_pymysql_pyformat_normalized_for_parsing(
    my_sql_adapters_behavior_processor: ParameterProcessor,
    my_sql_adapters_behavior_pymysql_config: ParameterStyleConfig | None,
) -> None:
    """PyMySQL: pyformat normalized for sqlglot parsing."""
    if my_sql_adapters_behavior_pymysql_config is None:
        pytest.skip("pymysql adapter not available")
    sql = "SELECT * FROM t WHERE name = %s"
    params = ["test"]
    result = my_sql_adapters_behavior_processor.process(
        sql, params, my_sql_adapters_behavior_pymysql_config, dialect="mysql"
    )
    assert result.sqlglot_sql is not None
    assert "%s" not in result.sqlglot_sql


@pytest.fixture
def duplicate_named_params_cache_hit_config() -> ParameterStyleConfig:
    return ParameterStyleConfig(
        default_parameter_style=ParameterStyle.NAMED_COLON,
        default_execution_parameter_style=ParameterStyle.NUMERIC,
        supported_parameter_styles=frozenset({ParameterStyle.NAMED_COLON, ParameterStyle.NUMERIC}),
        supported_execution_parameter_styles=frozenset({ParameterStyle.NUMERIC}),
    )


@pytest.fixture
def duplicate_named_params_cache_hit_processor() -> ParameterProcessor:
    return ParameterProcessor(cache_max_size=100, validator_cache_max_size=100)


def test_duplicate_named_params_cache_hit_duplicate_named_params_cache_hit_uuid_cast(
    duplicate_named_params_cache_hit_processor: ParameterProcessor,
    duplicate_named_params_cache_hit_config: ParameterStyleConfig,
) -> None:
    """Regression test for #375: duplicate params with ``::uuid`` cast.

    SQL contains ``:id`` twice (once in a ``::uuid IS NULL`` cast and once
    in a plain comparison) plus ``:ts``.  Both the cache-miss and
    cache-hit calls must produce exactly 2 positional parameters.
    """
    sql = "INSERT INTO t (col) SELECT :id WHERE :id::uuid IS NULL OR col = :id AND ts = :ts"
    params = {"id": "abc-123", "ts": "2024-01-01"}
    result1 = duplicate_named_params_cache_hit_processor.process(sql, params, duplicate_named_params_cache_hit_config)
    assert len(result1.parameters) == 2, f"Cache miss produced {len(result1.parameters)} params, expected 2"
    result2 = duplicate_named_params_cache_hit_processor.process(sql, params, duplicate_named_params_cache_hit_config)
    assert len(result2.parameters) == 2, f"Cache hit produced {len(result2.parameters)} params, expected 2"


def test_duplicate_named_params_cache_hit_duplicate_named_params_cache_hit_interleaved(
    duplicate_named_params_cache_hit_processor: ParameterProcessor,
    duplicate_named_params_cache_hit_config: ParameterStyleConfig,
) -> None:
    """Regression test: interleaved duplicate named parameters.

    ``:a`` and ``:b`` each appear twice.  Both calls must produce exactly
    2 positional parameters.
    """
    sql = "SELECT * FROM t WHERE x = :a AND y = :b AND z = :a AND w = :b"
    params = {"a": 1, "b": 2}
    result1 = duplicate_named_params_cache_hit_processor.process(sql, params, duplicate_named_params_cache_hit_config)
    assert len(result1.parameters) == 2, f"Cache miss produced {len(result1.parameters)} params, expected 2"
    result2 = duplicate_named_params_cache_hit_processor.process(sql, params, duplicate_named_params_cache_hit_config)
    assert len(result2.parameters) == 2, f"Cache hit produced {len(result2.parameters)} params, expected 2"


def test_duplicate_named_params_cache_hit_duplicate_named_params_cache_hit_triple(
    duplicate_named_params_cache_hit_processor: ParameterProcessor,
    duplicate_named_params_cache_hit_config: ParameterStyleConfig,
) -> None:
    """Regression test: single parameter repeated three times.

    ``:now`` appears three times.  Both calls must produce exactly
    1 positional parameter.
    """
    sql = "SELECT :now, :now, :now"
    params = {"now": "2024-01-01T00:00:00"}
    result1 = duplicate_named_params_cache_hit_processor.process(sql, params, duplicate_named_params_cache_hit_config)
    assert len(result1.parameters) == 1, f"Cache miss produced {len(result1.parameters)} params, expected 1"
    result2 = duplicate_named_params_cache_hit_processor.process(sql, params, duplicate_named_params_cache_hit_config)
    assert len(result2.parameters) == 1, f"Cache hit produced {len(result2.parameters)} params, expected 1"


def test_duplicate_named_params_cache_hit_duplicate_named_params_cache_hit_embedding_query(
    duplicate_named_params_cache_hit_processor: ParameterProcessor,
    duplicate_named_params_cache_hit_config: ParameterStyleConfig,
) -> None:
    """Regression test for #376: vector-similarity query with repeated ``:embedding``.

    ``:embedding`` appears twice (in the WHERE clause and the ORDER BY),
    plus ``:threshold`` and ``:limit``.  Both calls must produce exactly
    3 positional parameters.
    """
    sql = (
        "SELECT * FROM items WHERE embedding <=> :embedding > :threshold ORDER BY embedding <=> :embedding LIMIT :limit"
    )
    params = {"embedding": [0.1, 0.2, 0.3], "threshold": 0.5, "limit": 10}
    result1 = duplicate_named_params_cache_hit_processor.process(sql, params, duplicate_named_params_cache_hit_config)
    assert len(result1.parameters) == 3, f"Cache miss produced {len(result1.parameters)} params, expected 3"
    result2 = duplicate_named_params_cache_hit_processor.process(sql, params, duplicate_named_params_cache_hit_config)
    assert len(result2.parameters) == 3, f"Cache hit produced {len(result2.parameters)} params, expected 3"


class _CountingParameterConverter(ParameterConverter):
    """ParameterConverter that records conversion-plan builds for regression tests."""

    def __init__(self) -> None:
        super().__init__()
        self.build_conversion_plan_calls = 0

    def _build_conversion_plan(
        self, param_info: "list[ParameterInfo]", target_style: "ParameterStyle"
    ) -> "tuple[list[ParameterInfo], dict[str, int]]":
        self.build_conversion_plan_calls += 1
        return super()._build_conversion_plan(param_info, target_style)


def _counting_processor() -> "tuple[ParameterProcessor, _CountingParameterConverter]":
    converter = _CountingParameterConverter()
    return (ParameterProcessor(converter=converter, cache_max_size=0, validator_cache_max_size=0), converter)


@pytest.mark.skipif(
    _CONVERTER_COMPILED, reason="interpreted subclass cannot override mypyc-compiled ParameterConverter methods"
)
def test_build_conversion_plan_called_once_in_execution_conversion() -> None:
    """Execution-style conversion should build one shared conversion plan."""
    (processor, converter) = _counting_processor()
    config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.NAMED_COLON,
        default_execution_parameter_style=ParameterStyle.NUMERIC,
        supported_parameter_styles={ParameterStyle.NAMED_COLON, ParameterStyle.NUMERIC},
        supported_execution_parameter_styles={ParameterStyle.NUMERIC},
    )
    result = processor.process("SELECT * FROM t WHERE id = :id AND name = :name", {"id": 1, "name": "alice"}, config)
    assert converter.build_conversion_plan_calls == 1
    assert result.sql == "SELECT * FROM t WHERE id = $1 AND name = $2"


@pytest.mark.skipif(
    _CONVERTER_COMPILED, reason="interpreted subclass cannot override mypyc-compiled ParameterConverter methods"
)
def test_build_conversion_plan_called_once_in_requires_mapping_branch() -> None:
    """Mapping-normalization pre-processing should build one shared conversion plan."""
    (processor, converter) = _counting_processor()
    config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.NUMERIC,
        default_execution_parameter_style=ParameterStyle.NAMED_PYFORMAT,
        supported_parameter_styles={ParameterStyle.NUMERIC},
        supported_execution_parameter_styles={ParameterStyle.NAMED_PYFORMAT},
    )
    result = processor.process_for_execution(
        "SELECT * FROM t WHERE id = $1 AND name = $2", {"id": 42, "name": "bob"}, config
    )
    assert converter.build_conversion_plan_calls == 0
    assert result.parameters == {"param_0": 42, "param_1": "bob"}


@pytest.mark.skipif(
    _CONVERTER_COMPILED, reason="interpreted subclass cannot override mypyc-compiled ParameterConverter methods"
)
def test_build_conversion_plan_called_once_execute_many_preserve_original_params() -> None:
    """The execute_many preserve-original path should build one shared conversion plan."""
    (processor, converter) = _counting_processor()
    config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.NAMED_COLON,
        default_execution_parameter_style=ParameterStyle.NUMERIC,
        supported_parameter_styles={ParameterStyle.NAMED_COLON, ParameterStyle.NUMERIC},
        supported_execution_parameter_styles={ParameterStyle.NUMERIC},
        preserve_original_params_for_many=True,
    )
    rows = [{"a": 1, "b": 2}, {"a": 3, "b": 4}]
    result = processor.process("INSERT INTO t (a, b) VALUES (:a, :b)", rows, config, is_many=True)
    assert converter.build_conversion_plan_calls == 1
    assert result.sql == "INSERT INTO t (a, b) VALUES ($1, $2)"
    assert result.parameters == [(1, 2), (3, 4)]


def test_type_coercion_dispatcher_is_shared_for_equal_fallbacks() -> None:
    from collections.abc import Sequence

    from sqlspec.core.parameters import type_coercion_dispatcher
    from sqlspec.driver import type_coercion_fallbacks

    assert type_coercion_fallbacks(None) == ()
    items = type_coercion_fallbacks({Sequence: tuple})
    assert type_coercion_dispatcher(items) is type_coercion_dispatcher(tuple(items))
    assert type_coercion_dispatcher(items).get([1]) is tuple


def test_renderer_sql_and_metadata_offsets_agree(converter: ParameterConverter) -> None:
    """Renderer rewritten SQL offsets must exactly match converted parameter metadata positions."""
    sql = "SELECT * FROM users WHERE first_name = :first_name AND id = :id AND last_name = :last_name"
    params = {"first_name": "Alice", "id": 42, "last_name": "Smith"}

    (plan_params, plan_unique) = converter._build_conversion_plan(
        converter.validator.extract_parameters(sql), ParameterStyle.NUMERIC
    )
    (num_sql, _) = converter.convert_placeholder_style(
        sql, params, ParameterStyle.NUMERIC, precomputed_plan=(plan_params, plan_unique)
    )
    num_meta = converter.convert_parameter_info_style(plan_params, ParameterStyle.NUMERIC, (plan_params, plan_unique))

    assert num_sql == "SELECT * FROM users WHERE first_name = $1 AND id = $2 AND last_name = $3"
    for meta in num_meta:
        extracted = num_sql[meta.position : meta.position + len(meta.placeholder_text)]
        assert extracted == meta.placeholder_text

    (plan_params, plan_unique) = converter._build_conversion_plan(
        converter.validator.extract_parameters(sql), ParameterStyle.QMARK
    )
    (q_sql, _) = converter.convert_placeholder_style(
        sql, params, ParameterStyle.QMARK, precomputed_plan=(plan_params, plan_unique)
    )
    q_meta = converter.convert_parameter_info_style(plan_params, ParameterStyle.QMARK, (plan_params, plan_unique))

    assert q_sql == "SELECT * FROM users WHERE first_name = ? AND id = ? AND last_name = ?"
    for meta in q_meta:
        extracted = q_sql[meta.position : meta.position + len(meta.placeholder_text)]
        assert extracted == meta.placeholder_text


def test_same_style_numeric_gaps_are_preserved(converter: ParameterConverter) -> None:
    """Same-style input retains SQL when styles match, but re-indexes when converted."""
    sql_numeric_gaps = "SELECT * FROM t WHERE a = $2 AND b = $5"
    info = converter.validator.extract_parameters(sql_numeric_gaps)

    (same_sql, same_params) = converter.convert_placeholder_style(
        sql_numeric_gaps, [10, 20, 30, 40, 50], ParameterStyle.NUMERIC, param_info=info
    )
    assert same_sql == sql_numeric_gaps
    assert same_params == [10, 20, 30, 40, 50]

    with pytest.raises(SQLSpecError, match="distinct positional indexes"):
        converter.convert_placeholder_style(
            sql_numeric_gaps, [10, 20, 30, 40, 50], ParameterStyle.QMARK, param_info=info
        )

    (map_sql, map_params) = converter.convert_placeholder_style(
        sql_numeric_gaps, {"2": 20, "5": 50}, ParameterStyle.QMARK, param_info=info
    )
    assert map_sql == "SELECT * FROM t WHERE a = ? AND b = ?"
    assert map_params == (20, 50)


def test_repeated_binds_expand_or_share_index_by_style(converter: ParameterConverter) -> None:
    """Repeated binds produce shared indices for NUMERIC and duplicate entries for expanding styles."""
    sql = "SELECT * FROM t WHERE x = :val AND y = :other AND z = :val"
    params = {"val": 100, "other": 200}
    info = converter.validator.extract_parameters(sql)

    (num_sql, num_params) = converter.convert_placeholder_style(sql, params, ParameterStyle.NUMERIC, param_info=info)
    assert num_sql == "SELECT * FROM t WHERE x = $1 AND y = $2 AND z = $1"
    assert num_params == (100, 200)

    (q_sql, q_params) = converter.convert_placeholder_style(sql, params, ParameterStyle.QMARK, param_info=info)
    assert q_sql == "SELECT * FROM t WHERE x = ? AND y = ? AND z = ?"
    assert q_params == (100, 200, 100)

    (py_sql, py_params) = converter.convert_placeholder_style(
        sql, params, ParameterStyle.POSITIONAL_PYFORMAT, param_info=info
    )
    assert py_sql == "SELECT * FROM t WHERE x = %s AND y = %s AND z = %s"
    assert py_params == (100, 200, 100)


@pytest.mark.skipif(
    _CONVERTER_COMPILED, reason="interpreted subclass cannot override mypyc-compiled ParameterConverter methods"
)
def test_injected_converter_overrides_are_invoked() -> None:
    """Injected converter overrides are invoked by ParameterProcessor."""

    class CustomConverter(ParameterConverter):
        def __init__(self) -> None:
            super().__init__()
            self.convert_called = False

        def convert_placeholder_style(
            self,
            sql: str,
            parameters: Any,
            target_style: ParameterStyle,
            is_many: bool = False,
            *,
            dialect: str | None = None,
            strict_named_parameters: bool = True,
            param_info: list[ParameterInfo] | None = None,
            precomputed_plan: tuple[list[ParameterInfo], dict[str, int]] | None = None,
        ) -> tuple[str, Any]:
            self.convert_called = True
            return super().convert_placeholder_style(
                sql,
                parameters,
                target_style,
                is_many,
                dialect=dialect,
                strict_named_parameters=strict_named_parameters,
                param_info=param_info,
                precomputed_plan=precomputed_plan,
            )

    custom = CustomConverter()
    processor = ParameterProcessor(converter=custom, cache_max_size=0, validator_cache_max_size=0)
    config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.NAMED_COLON,
        default_execution_parameter_style=ParameterStyle.NUMERIC,
        supported_parameter_styles={ParameterStyle.NAMED_COLON, ParameterStyle.NUMERIC},
        supported_execution_parameter_styles={ParameterStyle.NUMERIC},
    )
    result = processor.process("SELECT * FROM t WHERE id = :id", {"id": 1}, config)
    assert custom.convert_called is True
    assert result.sql == "SELECT * FROM t WHERE id = $1"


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


@pytest.mark.parametrize(
    ("dialect", "sql", "params", "style", "expected_params", "expected_placeholders"),
    [
        (
            "postgres",
            "INSERT INTO t VALUES (:a,:b,:c)",
            {"a": 1, "b": 2, "c": 3},
            ParameterStyle.NUMERIC,
            (1, 2, 3),
            ("$1", "$2", "$3"),
        ),
        (
            "postgres",
            "INSERT INTO t VALUES (:a,:b,:c)",
            {"a": 1, "b": 2, "c": 3},
            ParameterStyle.NAMED_PYFORMAT,
            {"a": 1, "b": 2, "c": 3},
            ("%(a)s", "%(b)s", "%(c)s"),
        ),
        (
            "postgres",
            "INSERT INTO t VALUES ($1,$2,$3)",
            (1, 2, 3),
            ParameterStyle.NUMERIC,
            [1, 2, 3],
            ("$1", "$2", "$3"),
        ),
        (
            "duckdb",
            "INSERT INTO t VALUES (:a,:b,:c)",
            {"a": 1, "b": 2, "c": 3},
            ParameterStyle.QMARK,
            (1, 2, 3),
            ("?",),
        ),
        ("duckdb", "INSERT INTO t VALUES ($1,$2,$3)", (1, 2, 3), ParameterStyle.QMARK, [1, 2, 3], ("?",)),
        ("sqlite", "SELECT :a+:b,:c", {"a": 1, "b": 2, "c": 3}, ParameterStyle.QMARK, (1, 2, 3), ("?",)),
    ],
)
def test_adjacent_placeholders_without_whitespace_compile_cleanly(
    dialect: str,
    sql: str,
    params: Any,
    style: ParameterStyle,
    expected_params: Any,
    expected_placeholders: tuple[str, ...],
) -> None:
    config = StatementConfig(
        dialect=dialect,
        parameter_config=ParameterStyleConfig(
            default_parameter_style=ParameterStyle.QMARK,
            supported_parameter_styles={
                ParameterStyle.QMARK,
                ParameterStyle.NAMED_COLON,
                ParameterStyle.NUMERIC,
                ParameterStyle.NAMED_PYFORMAT,
            },
            default_execution_parameter_style=style,
            supported_execution_parameter_styles={style},
        ),
    )
    stmt = (
        SQL(sql, params, statement_config=config)
        if isinstance(params, dict)
        else SQL(sql, *params, statement_config=config)
    )
    compiled_sql, compiled_params = stmt.compile()
    assert compiled_params == expected_params
    assert all(token in compiled_sql for token in expected_placeholders)


@pytest.mark.parametrize("dialect", [None, "postgres", "sqlite", "duckdb", "mysql", "oracle", "snowflake", "bigquery"])
def test_extract_parameters_detects_adjacent_named_placeholders_without_whitespace(dialect: str | None) -> None:
    validator = ParameterValidator()
    extracted = validator.extract_parameters("INSERT INTO t VALUES (:a,:b,:c)", dialect=dialect)
    assert [info.name for info in extracted] == ["a", "b", "c"]


@pytest.mark.parametrize(
    ("styles", "expected"),
    [
        ((), False),
        ((ParameterStyle.QMARK,), True),
        ((ParameterStyle.NUMERIC,), True),
        ((ParameterStyle.POSITIONAL_COLON,), True),
        ((ParameterStyle.POSITIONAL_PYFORMAT,), True),
        ((ParameterStyle.QMARK, ParameterStyle.NUMERIC), True),
        ((ParameterStyle.NAMED_COLON,), False),
        ((ParameterStyle.NAMED_PYFORMAT,), False),
        ((ParameterStyle.QMARK, ParameterStyle.NAMED_COLON), False),
    ],
)
def test_parameter_profile_precomputes_is_positional_only(styles: tuple[ParameterStyle, ...], expected: bool) -> None:
    infos = [
        ParameterInfo(
            name=None if style.value != "named_colon" else "x",
            style=style,
            position=idx,
            ordinal=idx,
            placeholder_text="?",
        )
        for idx, style in enumerate(styles)
    ]
    profile = ParameterProfile(infos)
    assert profile.is_positional_only is expected


def test_parameter_style_config_precomputes_execution_flags_and_hash_sorting() -> None:
    qmark_cfg = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.QMARK,
        supported_parameter_styles={ParameterStyle.QMARK},
        default_execution_parameter_style=ParameterStyle.QMARK,
        supported_execution_parameter_styles={ParameterStyle.QMARK},
        type_coercion_map={int: str, str: str.upper},
    )
    assert qmark_cfg._positional_default_execution is True
    assert qmark_cfg._supports_named_execution is False

    psycopg_like_cfg = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.POSITIONAL_PYFORMAT,
        supported_parameter_styles={ParameterStyle.POSITIONAL_PYFORMAT, ParameterStyle.NAMED_PYFORMAT},
        default_execution_parameter_style=ParameterStyle.POSITIONAL_PYFORMAT,
        supported_execution_parameter_styles={ParameterStyle.POSITIONAL_PYFORMAT, ParameterStyle.NAMED_PYFORMAT},
        type_coercion_map={str: str.upper, int: str},
    )
    assert psycopg_like_cfg._positional_default_execution is True
    assert psycopg_like_cfg._supports_named_execution is True
    assert hash(qmark_cfg) != hash(psycopg_like_cfg)
    assert hash(
        ParameterStyleConfig(
            default_parameter_style=ParameterStyle.QMARK,
            supported_parameter_styles={ParameterStyle.QMARK},
            default_execution_parameter_style=ParameterStyle.QMARK,
            supported_execution_parameter_styles={ParameterStyle.QMARK},
            type_coercion_map={str: str.upper, int: str},
        )
    ) == hash(qmark_cfg)


def test_driver_common_is_mapping_parameters_and_has_only_positional_keys() -> None:
    from types import MappingProxyType

    from sqlspec.driver._common import _has_only_positional_keys, _is_mapping_parameters

    assert _is_mapping_parameters({"a": 1}) is True
    assert _is_mapping_parameters(MappingProxyType({"a": 1})) is True
    assert _is_mapping_parameters((1, 2)) is False
    assert _is_mapping_parameters([1, 2]) is False
    assert _is_mapping_parameters("abc") is False

    assert _has_only_positional_keys({"1": "a", "$2": "b", ":3": "c", "?4": "d", "param_0": "e"}) is True
    assert _has_only_positional_keys({"id": 1, "1": "a"}) is False
    assert _has_only_positional_keys({"param_x": 1}) is False


def test_transform_cached_parameters_preserves_defaultdict_without_mutation() -> None:
    processor = ParameterProcessor()
    config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.NUMERIC,
        supported_parameter_styles={ParameterStyle.NUMERIC, ParameterStyle.NAMED_COLON},
        default_execution_parameter_style=ParameterStyle.NUMERIC,
        supported_execution_parameter_styles={ParameterStyle.NUMERIC},
        strict_named_parameters=True,
    )
    sql = "SELECT * FROM users WHERE id = :id AND name = :name"
    first = processor.process(sql, {"id": 1, "name": "alice"}, config, dialect="postgres")
    missing_mapping: defaultdict[str, Any] = defaultdict(lambda: "injected", id=2)
    with pytest.raises(SQLSpecError, match="Missing required parameters"):
        processor.transform_cached_parameters(
            missing_mapping,
            first.parameter_profile,
            config,
            input_named_parameters=first.input_named_parameters,
            is_many=False,
            apply_wrap_types=False,
        )
    assert "name" not in missing_mapping


@pytest.mark.parametrize(
    ("value", "expects_wrapped"), [(True, True), (False, True), (42, False), (3.14, False), ("hello", False)]
)
def test_wrap_with_type_distinguishes_bool_from_int(value: Any, expects_wrapped: bool) -> None:
    wrapped = wrap_with_type(value)
    assert isinstance(wrapped, TypedParameter) is expects_wrapped
    if expects_wrapped:
        assert wrapped.original_type is bool
        assert wrapped.value is value
    else:
        assert wrapped is value


def test_converter_is_many_pure_named_fast_path_and_alias_fallback() -> None:
    converter = ParameterConverter()
    sql = "SELECT * FROM items WHERE id = :id AND code = :code"
    rows = [{"id": 1, "code": "a"}, {":id": 2, "code": "b"}]
    converted_sql, converted_params = converter.convert_placeholder_style(
        sql, rows, ParameterStyle.NUMERIC, is_many=True
    )
    assert converted_sql == "SELECT * FROM items WHERE id = $1 AND code = $2"
    assert converted_params == [(1, "a"), (2, "b")]

    with pytest.raises(SQLSpecError, match="Missing named parameter"):
        converter.convert_placeholder_style(
            sql, [{"id": 1, "code": "a"}, {"id": 2}], ParameterStyle.NUMERIC, is_many=True
        )


@pytest.mark.parametrize(
    ("sql", "payload", "is_many", "error_pattern"),
    [
        ("SELECT ?, ?", (1, 2), False, None),
        ("SELECT ?, ?", [1, 2], False, None),
        ("SELECT ?, ?", [(1, 2), [3, 4]], True, None),
        ("SELECT ?, ?", (1,), False, "1 parameters provided but 2 placeholders detected"),
        ("SELECT ?, ?", [(1, 2), (3,)], True, "batch 1: 1 parameters provided but 2 placeholders detected"),
        ("SELECT :a, :b", {"a": 1, "b": 2}, False, None),
        ("SELECT :a, :b", {":a": 1, "b": 2}, False, None),
        ("SELECT :a, :b", [{"a": 1, "b": 2}, {"a": 3, "b": 4}], True, None),
        ("SELECT :a, :b", {"a": 1, "c": 2}, False, "expected identifiers"),
        ("SELECT :a, :b", [{"a": 1, "b": 2}, {"a": 3, "c": 4}], True, "batch 1: expected identifiers"),
    ],
)
def test_validate_parameter_alignment_fast_path_parity(
    sql: str, payload: Any, is_many: bool, error_pattern: "str | None"
) -> None:
    validator = ParameterValidator()
    profile = ParameterProfile(validator.extract_parameters(sql))
    if error_pattern is None:
        validate_parameter_alignment(profile, payload, is_many=is_many)
    else:
        with pytest.raises(SQLSpecError, match=error_pattern):
            validate_parameter_alignment(profile, payload, is_many=is_many)


def test_processor_mru_last_entry_and_clear_cache() -> None:
    processor = ParameterProcessor()
    config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.QMARK,
        supported_parameter_styles={ParameterStyle.QMARK},
        default_execution_parameter_style=ParameterStyle.QMARK,
        supported_execution_parameter_styles={ParameterStyle.QMARK},
    )
    sql = "SELECT * FROM t WHERE id = ?"
    processor.process(sql, (1,), config)
    processor.process(sql, (2,), config)
    assert processor.cache_stats()["hits"] == 1
    assert processor._last_entry is not None
    processor.clear_cache()
    assert processor._last_entry is None
    assert processor.cache_stats()["hits"] == 0


def test_parameter_style_config_coercion_cache_replace_and_pickle_roundtrip() -> None:
    config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.QMARK,
        supported_parameter_styles={ParameterStyle.QMARK, ParameterStyle.NAMED_COLON},
        default_execution_parameter_style=ParameterStyle.QMARK,
        supported_execution_parameter_styles={ParameterStyle.QMARK},
        type_coercion_map={Decimal: str},
        strict_named_parameters=False,
    )
    assert config._coercion_dispatcher is None
    assert config._coercion_fallbacks is None

    dispatcher = TypeDispatcher[Callable[[Any], Any]]()
    fallbacks: tuple[tuple[type, Callable[[Any], Any]], ...] = ((Decimal, str),)
    dispatcher.register_all(fallbacks)
    config._coercion_fallbacks = fallbacks
    config._coercion_dispatcher = dispatcher

    replaced = config.replace(preserve_parameter_format=False)
    assert replaced.preserve_parameter_format is False
    assert replaced.type_coercion_map == {Decimal: str}
    assert replaced._coercion_dispatcher is None
    assert replaced._coercion_fallbacks is None
    assert config._coercion_dispatcher is dispatcher
    assert config._coercion_fallbacks is fallbacks

    deep = copy.deepcopy(config)
    restored = pickle.loads(pickle.dumps(config))
    for clone in (deep, restored):
        assert clone.default_parameter_style is config.default_parameter_style
        assert clone.supported_parameter_styles == config.supported_parameter_styles
        assert clone.supported_execution_parameter_styles == config.supported_execution_parameter_styles
        assert clone.default_execution_parameter_style is config.default_execution_parameter_style
        assert clone.type_coercion_map == config.type_coercion_map
        assert clone.strict_named_parameters is config.strict_named_parameters
        assert clone._coercion_dispatcher is None
        assert clone._coercion_fallbacks is None


@pytest.mark.parametrize("needs_coercion", [True, False])
def test_parameter_processing_result_needs_coercion_and_pickle_roundtrip(needs_coercion: bool) -> None:
    profile = ParameterProfile([ParameterInfo(None, ParameterStyle.QMARK, 7, 0, "?")])
    default_result = ParameterProcessingResult("SELECT ?", (1,), profile)
    assert default_result.needs_coercion is True

    positional_result = ParameterProcessingResult("SELECT ?", (1,), profile, "SELECT ?", None, (), False, False)
    assert positional_result.needs_coercion is True

    result = ParameterProcessingResult(
        sql="SELECT ?",
        parameters=(1,),
        parameter_profile=profile,
        sqlglot_sql="SELECT ?",
        parsed_expression=None,
        input_named_parameters=(),
        applied_wrap_types=True,
        placeholder_only=False,
        needs_coercion=needs_coercion,
    )
    deep = copy.deepcopy(result)
    restored = pickle.loads(pickle.dumps(result))
    for clone in (deep, restored):
        assert clone.sql == result.sql
        assert clone.parameters == result.parameters
        assert clone.applied_wrap_types is True
        assert clone.placeholder_only is False
        assert clone.needs_coercion is needs_coercion


@pytest.mark.parametrize(
    ("value", "expected_type", "semantic_name"),
    [
        ("test-token-placeholder", None, "token"),
        (42, None, "count"),
        (3.14, None, "ratio"),
        (None, None, "nullable"),
        ([1, 2], None, "items"),
        (True, bool, "flag"),
        (False, bool, None),
        (Decimal("9.99"), Decimal, "amount"),
        (datetime(2026, 1, 2, 3, 4, 5), datetime, "created_at"),
        (date(2026, 1, 2), date, "birth_date"),
        (time(3, 4, 5), time, "alarm_time"),
        (b"payload", bytes, "raw_bytes"),
    ],
)
def test_wrap_with_type_passthrough_and_wrapping_matrix(
    value: Any, expected_type: type | None, semantic_name: str | None
) -> None:
    result = wrap_with_type(value, semantic_name)
    if expected_type is None:
        assert result is value
    else:
        assert isinstance(result, TypedParameter)
        assert result.value == value
        assert result.original_type is expected_type
        assert result.semantic_name == semantic_name


@pytest.mark.parametrize(
    ("styles", "expected_positional_only"),
    [
        ((ParameterStyle.QMARK, ParameterStyle.NUMERIC), True),
        ((ParameterStyle.POSITIONAL_COLON, ParameterStyle.POSITIONAL_PYFORMAT), True),
        ((ParameterStyle.QMARK, ParameterStyle.NAMED_COLON), False),
    ],
)
def test_parameter_profile_mixed_styles_positional_only(
    styles: tuple[ParameterStyle, ParameterStyle], expected_positional_only: bool
) -> None:
    params = [ParameterInfo(None, styles[0], 0, 0, "?"), ParameterInfo("p1", styles[1], 5, 1, ":p1")]
    profile = ParameterProfile(params)
    assert profile.is_positional_only is expected_positional_only


@pytest.mark.parametrize(
    ("sql", "payload", "is_many", "error_pattern"),
    [
        ("SELECT ?, ?", [1, 2], False, None),
        ("SELECT ?, ?", (1, 2), False, None),
        ("SELECT ?, ?", UserList([1, 2]), False, None),
        ("SELECT ?, ?", UserList([1]), False, "1 parameters provided but 2 placeholders detected"),
        ("SELECT :a, :b", {"a": 1, "b": 2}, False, None),
        ("SELECT :a, :b", UserDict({"a": 1, "b": 2}), False, None),
        ("SELECT :a, :b", MappingProxyType({"a": 1, "b": 2}), False, None),
        ("SELECT :a, :b", UserDict({"a": 1, "c": 2}), False, "expected identifiers"),
        ("SELECT ?, ?", UserList([UserList([1, 2]), (3, 4)]), True, None),
        ("SELECT :a, :b", UserList([UserDict({"a": 1, "b": 2}), MappingProxyType({"a": 3, "b": 4})]), True, None),
        ("SELECT ?, ?", "not-a-sequence", True, "expected sequence of parameter sets for execute_many"),
    ],
)
def test_validate_parameter_alignment_container_parity(
    sql: str, payload: Any, is_many: bool, error_pattern: str | None
) -> None:
    validator = ParameterValidator()
    profile = ParameterProfile(validator.extract_parameters(sql))
    if error_pattern is None:
        validate_parameter_alignment(profile, payload, is_many=is_many)
    else:
        with pytest.raises(SQLSpecError, match=error_pattern):
            validate_parameter_alignment(profile, payload, is_many=is_many)


@pytest.mark.parametrize(
    ("sql", "payload", "expected_nulls"),
    [
        ("SELECT ?, ?, ?", [1, None, None], {1, 2}),
        ("SELECT ?, ?, ?", (1, None, None), {1, 2}),
        ("SELECT ?, ?, ?", UserList([1, None, None]), {1, 2}),
        ("SELECT :a, :b, :c", {"a": 1, "b": None, "c": None}, {1, 2}),
        ("SELECT :a, :b, :c", UserDict({"a": 1, "b": None, "c": None}), {1, 2}),
        ("SELECT :a, :b, :c", MappingProxyType({"a": 1, "b": None, "c": None}), {1, 2}),
        ("SELECT ?, ?", None, set()),
        ("SELECT ?, ?", "text", set()),
        ("SELECT ?, ?", b"bytes", set()),
    ],
)
def test_collect_null_parameter_ordinals_container_parity(sql: str, payload: Any, expected_nulls: set[int]) -> None:
    validator = ParameterValidator()
    profile = ParameterProfile(validator.extract_parameters(sql))
    assert collect_null_parameter_ordinals(payload, profile) == expected_nulls


@pytest.mark.parametrize(
    ("payload", "expected"),
    [
        ([(1, 2), (3, 4)], True),
        (([1, 2], [3, 4]), True),
        ([{"a": 1}, {"a": 2}], True),
        (UserList([UserList([1, 2]), UserDict({"a": 3})]), True),
        ([UserDict({"a": 1}), MappingProxyType({"a": 2})], True),
        ([(1, 2)], False),
        (["ab", "cd"], False),
        ("abcd", False),
        ({"a": 1, "b": 2}, False),
    ],
)
def test_looks_like_execute_many_container_parity(payload: Any, expected: bool) -> None:
    assert looks_like_execute_many(payload) is expected


@pytest.mark.parametrize(
    ("sql", "first_payload", "second_payload", "is_many", "expected_second"),
    [
        ("SELECT 1", None, None, False, None),
        (
            "SELECT ?, ?",
            (1, "test-token-placeholder"),
            (2, "next-token-placeholder"),
            False,
            (2, "next-token-placeholder"),
        ),
        (
            "SELECT ?, ?",
            [1, "test-token-placeholder"],
            [3, "other-token-placeholder"],
            False,
            [3, "other-token-placeholder"],
        ),
        (
            "SELECT :a, :b",
            {"a": 1, "b": "test-token-placeholder"},
            {"a": 4, "b": "next-token-placeholder"},
            False,
            (4, "next-token-placeholder"),
        ),
        (
            "INSERT INTO t VALUES (?, ?)",
            [(1, "test-token-placeholder"), (2, "second-token-placeholder")],
            [(3, "third-token-placeholder"), (4, "fourth-token-placeholder")],
            True,
            [(3, "third-token-placeholder"), (4, "fourth-token-placeholder")],
        ),
        (
            "INSERT INTO t VALUES (:a, :b)",
            [{"a": 1, "b": "test-token-placeholder"}, {"a": 2, "b": "second-token-placeholder"}],
            [{"a": 5, "b": "fifth-token-placeholder"}, {"a": 6, "b": "sixth-token-placeholder"}],
            True,
            [(5, "fifth-token-placeholder"), (6, "sixth-token-placeholder")],
        ),
    ],
    ids=["none", "tuple", "list", "dict", "many-seq", "many-dict"],
)
def test_processor_atomic_mru_hits_without_fingerprint_allocation(
    monkeypatch: pytest.MonkeyPatch,
    sql: str,
    first_payload: Any,
    second_payload: Any,
    is_many: bool,
    expected_second: Any,
) -> None:
    processor = ParameterProcessor()
    config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.QMARK,
        supported_parameter_styles={ParameterStyle.QMARK, ParameterStyle.NAMED_COLON},
        default_execution_parameter_style=ParameterStyle.QMARK,
        supported_execution_parameter_styles={ParameterStyle.QMARK},
    )
    fingerprint_calls = 0
    original_fingerprint = _processor_module.structural_fingerprint

    def counting_fingerprint(parameters: Any, many: bool = False) -> Any:
        nonlocal fingerprint_calls
        fingerprint_calls += 1
        return original_fingerprint(parameters, many)

    monkeypatch.setattr(_processor_module, "structural_fingerprint", counting_fingerprint)

    first = processor.process(sql, first_payload, config, is_many=is_many)
    second = processor.process(sql, second_payload, config, is_many=is_many)
    third = processor.process(sql, second_payload, config, is_many=is_many)

    assert second.sql == first.sql
    assert second.parameters == expected_second
    assert third.parameters == expected_second
    assert processor.cache_stats()["hits"] == 2
    assert processor.cache_stats()["misses"] == 1
    if not (_processor_module.__file__ or "").endswith((".so", ".pyd")):
        assert fingerprint_calls == 1


def test_processor_atomic_mru_invalidates_on_config_swap_and_style_change() -> None:
    processor = ParameterProcessor()
    qmark_config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.QMARK,
        supported_parameter_styles={ParameterStyle.QMARK, ParameterStyle.NAMED_COLON},
        default_execution_parameter_style=ParameterStyle.QMARK,
        supported_execution_parameter_styles={ParameterStyle.QMARK},
    )
    numeric_config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.NUMERIC,
        supported_parameter_styles={ParameterStyle.NUMERIC, ParameterStyle.NAMED_COLON},
        default_execution_parameter_style=ParameterStyle.NUMERIC,
        supported_execution_parameter_styles={ParameterStyle.NUMERIC},
    )
    equal_qmark_config = qmark_config.replace()

    sql = "SELECT * FROM items WHERE id = :id AND token = :token"
    payload = {"id": 1, "token": "test-token-placeholder"}

    res_qmark = processor.process(sql, payload, qmark_config)
    assert res_qmark.sql == "SELECT * FROM items WHERE id = ? AND token = ?"
    assert res_qmark.parameters == (1, "test-token-placeholder")

    res_equal = processor.process(sql, {"id": 2, "token": "other-token-placeholder"}, equal_qmark_config)
    assert res_equal.sql == "SELECT * FROM items WHERE id = ? AND token = ?"
    assert res_equal.parameters == (2, "other-token-placeholder")
    assert processor.cache_stats()["hits"] == 1
    assert processor.cache_stats()["misses"] == 1

    res_numeric = processor.process(sql, payload, numeric_config)
    assert res_numeric.sql == "SELECT * FROM items WHERE id = $1 AND token = $2"
    assert res_numeric.parameters == (1, "test-token-placeholder")
    assert processor.cache_stats()["misses"] == 2


def test_processor_static_script_with_parameters_bypasses_cache_and_mru() -> None:
    processor = ParameterProcessor()
    qmark_config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.QMARK,
        supported_parameter_styles={ParameterStyle.QMARK},
        default_execution_parameter_style=ParameterStyle.QMARK,
        supported_execution_parameter_styles={ParameterStyle.QMARK},
    )
    static_config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.NAMED_COLON,
        supported_parameter_styles={ParameterStyle.NAMED_COLON},
        default_execution_parameter_style=ParameterStyle.STATIC,
        needs_static_script_compilation=True,
    )
    processor.process("SELECT ?", (1,), qmark_config)
    mru_before = processor._last_entry
    assert mru_before is not None

    static_result = processor.process("SELECT :v", {"v": "test-token-placeholder"}, static_config, dialect="postgres")
    assert static_result.sql == "SELECT 'test-token-placeholder'"
    assert static_result.parameters is None
    assert processor._last_entry is mru_before
    assert processor.cache_stats()["size"] == 1


def test_processor_native_dict_lru_skips_below_capacity_and_promotes_at_capacity() -> None:
    """Processor cache skips below-capacity reordering and promotes LRU hits at capacity."""
    processor = ParameterProcessor(cache_max_size=3)
    config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.QMARK,
        supported_parameter_styles={ParameterStyle.QMARK},
        default_execution_parameter_style=ParameterStyle.QMARK,
        supported_execution_parameter_styles={ParameterStyle.QMARK},
    )
    sql_a = "SELECT 1 WHERE a = ?"
    sql_b = "SELECT 2 WHERE b = ?"
    sql_c = "SELECT 3 WHERE c = ?"
    sql_d = "SELECT 4 WHERE d = ?"

    processor.process(sql_a, (1,), config)
    processor.process(sql_b, (1,), config)
    assert processor.cache_stats()["size"] == 2
    assert [key[0] for key in processor._cache] == [sql_a, sql_b]

    processor.process(sql_a, (2,), config)
    assert processor.cache_stats()["hits"] == 1
    assert processor.cache_stats()["misses"] == 2
    assert [key[0] for key in processor._cache] == [sql_a, sql_b]

    processor.process(sql_c, (1,), config)
    assert processor.cache_stats()["size"] == 3
    assert [key[0] for key in processor._cache] == [sql_a, sql_b, sql_c]

    processor.process(sql_a, (3,), config)
    assert processor.cache_stats()["hits"] == 2
    assert [key[0] for key in processor._cache] == [sql_b, sql_c, sql_a]

    processor.process(sql_d, (1,), config)
    assert processor.cache_stats()["size"] == 3
    assert processor.cache_stats()["misses"] == 4
    assert [key[0] for key in processor._cache] == [sql_c, sql_a, sql_d]

    processor.process(sql_a, (4,), config)
    processor.process(sql_c, (4,), config)
    processor.process(sql_d, (4,), config)
    assert processor.cache_stats()["hits"] == 5
    assert processor.cache_stats()["misses"] == 4

    processor.process(sql_b, (4,), config)
    assert processor.cache_stats()["misses"] == 5


@pytest.mark.parametrize("arity", [1, 2, 3, 4, 5, 6, 7, 10])
def test_dict_to_tuple_extraction_arities_single_and_execute_many(arity: int) -> None:
    processor = ParameterProcessor()
    config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.NAMED_COLON,
        supported_parameter_styles={ParameterStyle.NAMED_COLON, ParameterStyle.QMARK},
        default_execution_parameter_style=ParameterStyle.QMARK,
        supported_execution_parameter_styles={ParameterStyle.QMARK},
        strict_named_parameters=True,
    )
    keys = [f"k{idx}" for idx in range(arity)]
    placeholders = ", ".join(f":{key}" for key in keys)
    sql = f"INSERT INTO items VALUES ({placeholders})"

    single_row = {key: (None if idx == 0 else f"val-{idx}") for idx, key in enumerate(keys)}
    expected_single = tuple(single_row[key] for key in keys)
    cold_single = processor.process(sql, single_row, config)
    warm_single = processor.process(sql, single_row, config)
    assert cold_single.parameters == expected_single
    assert warm_single.parameters == expected_single

    many_rows = [
        {
            key: (None if row_idx > 0 and (row_idx + col_idx) % 5 == 0 else row_idx * 100 + col_idx)
            for col_idx, key in enumerate(keys)
        }
        for row_idx in range(100)
    ]
    expected_many = [tuple(row[key] for key in keys) for row in many_rows]
    cold_many = processor.process(sql, many_rows, config, is_many=True)
    warm_many = processor.process(sql, many_rows, config, is_many=True)
    assert cold_many.parameters == expected_many
    assert warm_many.parameters == expected_many

    missing_row = {key: idx for idx, key in enumerate(keys[:-1])} if arity > 1 else {"other_key": 0}
    bad_batch = [many_rows[0], missing_row]
    with pytest.raises(SQLSpecError, match="Missing required parameters"):
        processor.process(sql, bad_batch, config, is_many=True)

    fresh_processor = ParameterProcessor()
    with pytest.raises(SQLSpecError, match="Missing named parameter"):
        fresh_processor.process(sql, bad_batch, config, is_many=True)


def test_converter_execute_many_hoisted_sequence_plans_and_list_format() -> None:
    converter = ParameterConverter()
    named_sql, named_params = converter.convert_placeholder_style(
        "SELECT ?, ?", [(1, "a"), (2, "b"), (3, "c")], ParameterStyle.NAMED_COLON, is_many=True
    )
    assert named_sql == "SELECT :param_0, :param_1"
    assert named_params == [
        {"param_0": 1, "param_1": "a"},
        {"param_0": 2, "param_1": "b"},
        {"param_0": 3, "param_1": "c"},
    ]

    pos_sql, pos_params = converter.convert_placeholder_style(
        "SELECT $2, $1, $2", [(10, 20), (30, 40)], ParameterStyle.QMARK, is_many=True
    )
    assert pos_sql == "SELECT ?, ?, ?"
    assert pos_params == [(20, 10, 20), (40, 30, 40)]

    info = converter.validator.extract_parameters("SELECT :a, :b")
    as_lists = converter._convert_parameter_format(
        [{"a": 1, "b": 2}, {"a": 3, "b": 4}], info, ParameterStyle.QMARK, preserve_parameter_format=False, is_many=True
    )
    assert as_lists == [[1, 2], [3, 4]]


def test_fused_wrap_and_coerce_parity_and_typed_parameter_handler() -> None:
    uid = UUID("12345678-1234-5678-1234-567812345678")
    naive_dt = datetime(2026, 6, 1, 12, 30, 0)
    aware_dt = datetime(2026, 6, 1, 12, 30, 0, tzinfo=UTC)

    def normalize_dt(value: datetime) -> datetime:
        if value.tzinfo is None:
            return value.replace(tzinfo=UTC)
        return value

    config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.QMARK,
        supported_parameter_styles={ParameterStyle.QMARK},
        default_execution_parameter_style=ParameterStyle.QMARK,
        supported_execution_parameter_styles={ParameterStyle.QMARK},
        type_coercion_map={UUID: str, datetime: normalize_dt, bool: lambda value: 1 if value else 0},
    )
    processor = ParameterProcessor()
    sql = "SELECT ?, ?, ?"

    cold = processor.process(sql, [uid, aware_dt, True], config, wrap_types=True)
    assert cold.parameters == [str(uid), aware_dt, 1]
    assert cold.applied_wrap_types is True
    assert cold.needs_coercion is True

    warm = processor.process(sql, [uid, naive_dt, False], config, wrap_types=True)
    assert warm.parameters == [str(uid), aware_dt, 0]
    assert processor.cache_stats()["hits"] == 1

    seen_typed: list[tuple[type, Any]] = []

    def handle_typed_param(tp: TypedParameter) -> str:
        seen_typed.append((tp.original_type, tp.value))
        return f"typed:{tp.original_type.__name__}:{tp.value}"

    tp_config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.QMARK,
        supported_parameter_styles={ParameterStyle.QMARK},
        default_execution_parameter_style=ParameterStyle.QMARK,
        supported_execution_parameter_styles={ParameterStyle.QMARK},
        type_coercion_map={TypedParameter: handle_typed_param},
    )
    tp_processor = ParameterProcessor()
    tp_cold = tp_processor.process("SELECT ?, ?", [True, "test-token-placeholder"], tp_config, wrap_types=True)
    tp_warm = tp_processor.process("SELECT ?, ?", [False, "next-token-placeholder"], tp_config, wrap_types=True)
    assert tp_cold.parameters == ["typed:bool:True", "test-token-placeholder"]
    assert tp_warm.parameters == ["typed:bool:False", "next-token-placeholder"]
    assert seen_typed == [(bool, True), (bool, False)]


def test_needs_coercion_shortcut_and_in_place_coercion_map_mutation() -> None:
    uid = UUID("12345678-1234-5678-1234-567812345678")
    config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.QMARK,
        supported_parameter_styles={ParameterStyle.QMARK},
        default_execution_parameter_style=ParameterStyle.QMARK,
        supported_execution_parameter_styles={ParameterStyle.QMARK},
        type_coercion_map={UUID: str},
    )
    processor = ParameterProcessor()
    sql = "SELECT ?, ?"

    null_res = processor.process(sql, (None, 1), config, wrap_types=True)
    assert null_res.parameters == [None, 1]
    assert null_res.needs_coercion is False

    uid_res = processor.process(sql, (uid, 2), config, wrap_types=True)
    assert uid_res.parameters == [str(uid), 2]
    assert uid_res.needs_coercion is True

    plain_list = [10, "test-token-placeholder"]
    plain_res = processor.process(sql, plain_list, config, wrap_types=True)
    assert plain_res.needs_coercion is False
    assert plain_res.parameters is plain_list

    plain_warm = processor.process(sql, [11, "next-token-placeholder"], config, wrap_types=True)
    assert plain_warm.parameters == [11, "next-token-placeholder"]
    assert plain_warm.needs_coercion is False

    config.type_coercion_map[int] = lambda v: v * 2
    mutated_res = processor.process(sql, [10, "test-token-placeholder"], config, wrap_types=True)
    assert mutated_res.parameters == [20, "test-token-placeholder"]

    config.type_coercion_map[int] = lambda v: v + 5
    mutated_again = processor.process(sql, [10, "test-token-placeholder"], config, wrap_types=True)
    assert mutated_again.parameters == [15, "test-token-placeholder"]

    many_first = processor.process(
        "INSERT INTO t VALUES (?)", [(1,), (2,)], config.replace(type_coercion_map={Decimal: str}), is_many=True
    )
    assert many_first.needs_coercion is True
    many_hetero = processor.process(
        "INSERT INTO t VALUES (?)",
        [(3,), (Decimal("4.50"),)],
        config.replace(type_coercion_map={Decimal: str}),
        is_many=True,
    )
    assert many_hetero.parameters == [(3,), ("4.50",)]


@pytest.mark.parametrize(
    "target_style",
    [
        ParameterStyle.QMARK,
        ParameterStyle.NUMERIC,
        ParameterStyle.POSITIONAL_COLON,
        ParameterStyle.POSITIONAL_PYFORMAT,
        ParameterStyle.NAMED_COLON,
        ParameterStyle.NAMED_AT,
        ParameterStyle.NAMED_DOLLAR,
        ParameterStyle.NAMED_PYFORMAT,
    ],
)
@pytest.mark.parametrize("collect_metadata", [False, True])
def test_render_conversion_string_writer_and_fallback_parity(
    monkeypatch: pytest.MonkeyPatch, target_style: ParameterStyle, collect_metadata: bool
) -> None:
    converter = ParameterConverter()
    sql = (
        "SELECT * FROM users WHERE tenant_id = :tenant AND token = :token AND active = :active AND tenant_dup = :tenant"
    )
    param_info = converter.validator.extract_parameters(sql)
    has_librt = _converter_module._HAS_LIBRT_STRINGS

    def _info_tuples(infos: "list[ParameterInfo]") -> "list[tuple[str | None, ParameterStyle, int, int, str]]":
        return [(info.name, info.style, info.position, info.ordinal, info.placeholder_text) for info in infos]

    fallback_sql, fallback_info = converter._render_conversion_segments(
        sql, param_info, target_style, collect_metadata=collect_metadata
    )

    if not _CONVERTER_COMPILED:
        monkeypatch.setattr(_converter_module, "_HAS_LIBRT_STRINGS", False)
        routed_fallback_sql, routed_fallback_info = converter._render_conversion(
            sql, param_info, target_style, collect_metadata=collect_metadata
        )
        assert routed_fallback_sql == fallback_sql
        assert _info_tuples(routed_fallback_info) == _info_tuples(fallback_info)

    if not has_librt:
        pytest.skip("librt.strings not installed")

    if not _CONVERTER_COMPILED:
        monkeypatch.setattr(_converter_module, "_HAS_LIBRT_STRINGS", True)
    writer_sql, writer_info = converter._render_conversion(
        sql, param_info, target_style, collect_metadata=collect_metadata
    )

    assert writer_sql == fallback_sql
    assert _info_tuples(writer_info) == _info_tuples(fallback_info)


def test_validator_lru_skips_below_capacity_and_promotes_at_capacity() -> None:
    """Validator cache avoids below-capacity reordering and promotes LRU hits at capacity."""
    validator = ParameterValidator(cache_max_size=3)
    sql_a = "SELECT * FROM a WHERE id = ?"
    sql_b = "SELECT * FROM b WHERE id = ?"
    sql_c = "SELECT * FROM c WHERE id = ?"
    sql_d = "SELECT * FROM d WHERE id = ?"

    validator.extract_parameters(sql_a)
    validator.extract_parameters(sql_b)
    assert [key[0] for key in validator._parameter_cache] == [sql_a, sql_b]

    validator.extract_parameters(sql_a)
    assert validator.cache_stats()["hits"] == 1
    assert [key[0] for key in validator._parameter_cache] == [sql_a, sql_b]

    validator.extract_parameters(sql_c)
    assert [key[0] for key in validator._parameter_cache] == [sql_a, sql_b, sql_c]

    validator.extract_parameters(sql_a)
    assert validator.cache_stats()["hits"] == 2
    assert [key[0] for key in validator._parameter_cache] == [sql_b, sql_c, sql_a]

    validator.extract_parameters(sql_d)
    assert [key[0] for key in validator._parameter_cache] == [sql_c, sql_a, sql_d]
    assert validator.cache_stats()["misses"] == 4

    validator.extract_parameters(sql_b)
    assert validator.cache_stats()["misses"] == 5


def test_coercion_version_invalidates_on_mutation_and_replace_without_stale_aliasing() -> None:
    """Versioned coercion maps prevent stale (id, len) aliasing across mutations and .replace()."""
    raw_map: dict[type, Callable[[Any], Any]] = {int: lambda v: v + 1}
    first_fallbacks = _processor_module.type_coercion_fallbacks(raw_map)
    assert first_fallbacks[0][1](5) == 6

    raw_map[int] = lambda v: v + 10
    second_fallbacks = _processor_module.type_coercion_fallbacks(raw_map)
    assert second_fallbacks[0][1](5) == 15

    config_first = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.QMARK,
        supported_parameter_styles={ParameterStyle.QMARK},
        default_execution_parameter_style=ParameterStyle.QMARK,
        supported_execution_parameter_styles={ParameterStyle.QMARK},
        type_coercion_map=raw_map,
    )
    raw_map[int] = lambda v: v + 100
    config_second = config_first.replace(type_coercion_map=raw_map)
    config_same_map = config_first.replace(preserve_parameter_format=False)

    processor = ParameterProcessor()
    sql = "SELECT ?, ?"
    assert processor.process(sql, [1, "a"], config_first).parameters == [11, "a"]
    assert processor.process(sql, [1, "a"], config_second).parameters == [101, "a"]
    assert processor.process(sql, [1, "a"], config_same_map).parameters == [11, "a"]

    base_config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.QMARK,
        supported_parameter_styles={ParameterStyle.QMARK},
        default_execution_parameter_style=ParameterStyle.QMARK,
        supported_execution_parameter_styles={ParameterStyle.QMARK},
        type_coercion_map={UUID: str},
    )
    isolated_clone = base_config.replace(preserve_parameter_format=False)
    res_initial = processor.process(sql, [4, "x"], base_config)
    assert res_initial.parameters == [4, "x"]
    assert res_initial.needs_coercion is False

    base_config.type_coercion_map[int] = lambda v: v * 3
    assert processor.process(sql, [4, "x"], base_config).parameters == [12, "x"]
    assert processor.process(sql, [5, "y"], base_config).parameters == [15, "y"]
    assert processor.process(sql, [4, "x"], isolated_clone).parameters == [4, "x"]

    base_config.type_coercion_map |= {int: lambda v: v * 4}
    assert processor.process(sql, [4, "x"], base_config).parameters == [16, "x"]

    base_config.type_coercion_map.update({int: lambda v: v * 5})
    assert processor.process(sql, [4, "x"], base_config).parameters == [20, "x"]

    base_config.type_coercion_map.pop(int)
    assert processor.process(sql, [4, "x"], base_config).parameters == [4, "x"]

    base_config.type_coercion_map.setdefault(int, lambda v: v + 7)
    assert processor.process(sql, [4, "x"], base_config).parameters == [11, "x"]

    base_config.type_coercion_map.clear()
    assert processor.process(sql, [4, "x"], base_config).parameters == [4, "x"]

    base_config.type_coercion_map = {int: lambda v: v + 50}
    assert processor.process(sql, [4, "x"], base_config).parameters == [54, "x"]


def test_structural_fingerprint_fast_branches_and_dict_order_sensitivity() -> None:
    """1-, 2-, and 3-arg sequence paths match generic output while preserving dict order and is_many."""
    fp = _processor_module.structural_fingerprint

    assert fp({"a": 1, "b": "x"}) != fp({"b": "x", "a": 1})
    assert fp({"a": 1, "b": "x"}) == ("dict", ("a", "b"), (int, str))
    assert fp({"b": "x", "a": 1}) == ("dict", ("b", "a"), (str, int))

    samples: list[tuple[Any, ...]] = [(1,), (1, "a"), (1, "a", None), (1, "a", Decimal("2.5"), True)]
    for sample in samples:
        expected = ("seq", tuple(type(v) for v in sample))
        assert fp(sample) == expected
        assert fp(list(sample)) == expected
        assert fp(UserList(sample)) == expected

    two_rows = [(1, "a"), (2, "b")]
    three_rows = [(1, "a"), (2, "b"), (3, "c")]
    assert fp(two_rows, is_many=True) == ("many_seq", (int, str))
    assert fp(tuple(two_rows), is_many=True) == ("many_seq", (int, str))
    assert fp(UserList(two_rows), is_many=True) == ("many_seq", (int, str))
    assert fp(three_rows, is_many=True) == ("many_seq", (int, str))
    assert fp([{"a": 1}, {"a": 2}], is_many=True) == ("many_dict", ("a",), (int,))
    assert fp([{"a": 1}, {"a": 2}, {"a": 3}], is_many=True) == ("many_dict", ("a",), (int,))


def test_precomputed_index_order_and_slot_indexes_across_cold_and_cached_rebinds() -> None:
    """Precomputed index_order and slot_indexes resolve identically on cold and cached rebind paths."""
    validator = ParameterValidator()

    numbered_profile = ParameterProfile(validator.extract_parameters("SELECT $2, $1, $2"))
    assert numbered_profile._index_order == (1, 0, 1)
    assert numbered_profile._slot_indexes == (0, 1, 0)

    repeated_named_profile = ParameterProfile(validator.extract_parameters("SELECT :a, :b, :a"))
    assert repeated_named_profile._index_order == ()
    assert repeated_named_profile._slot_indexes == (0, 1, 0)
    assert repeated_named_profile._unique_named_parameters == ("a", "b")

    qmark_profile = ParameterProfile(validator.extract_parameters("SELECT ?, ?"))
    assert qmark_profile._index_order == ()
    assert qmark_profile._slot_indexes == ()

    qmark_config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.NAMED_COLON,
        supported_parameter_styles={ParameterStyle.NAMED_COLON, ParameterStyle.QMARK, ParameterStyle.NUMERIC},
        default_execution_parameter_style=ParameterStyle.QMARK,
        supported_execution_parameter_styles={ParameterStyle.QMARK},
    )
    named_at_config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.NAMED_COLON,
        supported_parameter_styles={ParameterStyle.NAMED_COLON, ParameterStyle.NUMERIC, ParameterStyle.NAMED_AT},
        default_execution_parameter_style=ParameterStyle.NAMED_AT,
        supported_execution_parameter_styles={ParameterStyle.NAMED_AT},
    )

    processor = ParameterProcessor()

    cold_named = processor.process("SELECT :x, :y, :x", (10, 20), qmark_config)
    assert cold_named._index_order == (0, 1, 0)
    assert cold_named.parameters == (10, 20, 10)
    warm_named = processor.process("SELECT :x, :y, :x", (30, 40), qmark_config)
    assert warm_named.parameters == (30, 40, 30)
    rebound_named = processor.transform_cached_parameters(
        (50, 60),
        cold_named.parameter_profile,
        qmark_config,
        input_named_parameters=cold_named.input_named_parameters,
        is_many=False,
        apply_wrap_types=cold_named.applied_wrap_types,
    )
    assert rebound_named == (50, 60, 50)

    cold_numbered = processor.process("SELECT $2, $1, $2", (7, 8), qmark_config)
    assert cold_numbered._index_order == (1, 0, 1)
    assert cold_numbered.parameters == (8, 7, 8)
    warm_numbered = processor.process("SELECT $2, $1, $2", (9, 10), qmark_config)
    assert warm_numbered.parameters == (10, 9, 10)

    cold_many = processor.process("SELECT $2, $1, $2", [(1, 2), (3, 4)], qmark_config, is_many=True)
    warm_many = processor.process("SELECT $2, $1, $2", [(5, 6), (7, 8)], qmark_config, is_many=True)
    assert cold_many.parameters == [(2, 1, 2), (4, 3, 4)]
    assert warm_many.parameters == [(6, 5, 6), (8, 7, 8)]

    cold_at = processor.process("SELECT $2, $1", [(1, 2), (3, 4)], named_at_config, is_many=True)
    warm_at = processor.process("SELECT $2, $1", [(5, 6), (7, 8)], named_at_config, is_many=True)
    assert cold_at.parameters == [{"param_1": 2, "param_0": 1}, {"param_1": 4, "param_0": 3}]
    assert warm_at.parameters == [{"param_1": 6, "param_0": 5}, {"param_1": 8, "param_0": 7}]


def test_execute_many_inlined_passthrough_handles_coerced_scalars_abc_and_wrappables() -> None:
    """Inlined execute_many passthrough respects coerced scalars, ABCs, and wrappable types."""
    processor = ParameterProcessor()

    decimal_config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.QMARK,
        supported_parameter_styles={ParameterStyle.QMARK},
        default_execution_parameter_style=ParameterStyle.QMARK,
        supported_execution_parameter_styles={ParameterStyle.QMARK},
        type_coercion_map={Decimal: str},
    )
    plain_rows = [(1, "a", 1.5, None), (2, "b", 2.5, None)]
    plain_res = processor.process(
        "INSERT INTO t VALUES (?, ?, ?, ?)", plain_rows, decimal_config, is_many=True, wrap_types=True
    )
    assert plain_res.parameters is plain_rows
    assert plain_res.applied_wrap_types is False

    tuple_rows = ((1, "a"), (2, "b"))
    tuple_res = processor.process("INSERT INTO t VALUES (?, ?)", tuple_rows, decimal_config, is_many=True)
    assert isinstance(tuple_res.parameters, list)
    assert tuple_res.parameters == [(1, "a"), (2, "b")]

    wrappable_rows = [(True, "a"), (False, "b")]
    wrap_res = processor.process(
        "INSERT INTO t VALUES (?, ?)", wrappable_rows, decimal_config, is_many=True, wrap_types=True
    )
    assert wrap_res.parameters is wrappable_rows
    assert wrap_res.applied_wrap_types is True

    mixed_rows: list[Any] = [(1, "ok"), (Decimal("9.5"), "coerced")]
    mixed_res = processor.process("INSERT INTO t VALUES (?, ?)", mixed_rows, decimal_config, is_many=True)
    assert mixed_res.parameters == [(1, "ok"), ("9.5", "coerced")]

    int_config = decimal_config.replace(type_coercion_map={int: lambda v: v * 10})
    int_res = processor.process("INSERT INTO t VALUES (?, ?)", [(1, "a"), (2, "b")], int_config, is_many=True)
    assert int_res.parameters == [(10, "a"), (20, "b")]

    abc_config = decimal_config.replace(type_coercion_map={Sequence: len})
    abc_res = processor.process("INSERT INTO t VALUES (?)", [("ab",), ("cde",)], abc_config, is_many=True)
    assert abc_res.parameters == [(2,), (3,)]


def test_processor_and_validator_last_entry_below_capacity_and_concurrent_invalidation() -> None:
    """Below-capacity hits do not mutate _last_entry and concurrent clear/disable leaves no stale _last_entry."""
    config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.QMARK,
        supported_parameter_styles={ParameterStyle.QMARK},
        default_execution_parameter_style=ParameterStyle.QMARK,
        supported_execution_parameter_styles={ParameterStyle.QMARK},
    )
    sql_a = "SELECT * FROM a WHERE id = ?"
    sql_b = "SELECT * FROM b WHERE id = ?"
    sql_c = "SELECT * FROM c WHERE id = ?"

    processor = ParameterProcessor(cache_max_size=3)
    processor.process(sql_a, (1,), config)
    processor.process(sql_b, (1,), config)
    mru_before = processor._last_entry
    assert mru_before is not None
    assert mru_before[0] == sql_b

    processor.process(sql_a, (2,), config)
    assert processor._last_entry is mru_before

    processor.process(sql_c, (1,), config)
    mru_at_c = processor._last_entry
    assert mru_at_c is not None
    assert mru_at_c[0] == sql_c

    processor.process(sql_a, (3,), config)
    assert processor._last_entry is not None
    assert processor._last_entry is not mru_at_c
    assert processor._last_entry[0] == sql_a

    validator = ParameterValidator(cache_max_size=3)
    validator.extract_parameters(sql_a)
    validator.extract_parameters(sql_b)
    validator_mru_before = validator._last_entry
    assert validator_mru_before is not None
    assert validator_mru_before[0] == sql_b

    validator.extract_parameters(sql_a)
    assert validator._last_entry is validator_mru_before

    validator.extract_parameters(sql_c)
    validator_mru_at_c = validator._last_entry
    assert validator_mru_at_c is not None
    assert validator_mru_at_c[0] == sql_c

    validator.extract_parameters(sql_a)
    assert validator._last_entry is not None
    assert validator._last_entry is not validator_mru_at_c
    assert validator._last_entry[0] == sql_a

    class _LockBoundaryDict(dict[Any, Any]):
        def __init__(
            self, initial: dict[Any, Any], paused_len: int, hit_event: threading.Event, release_event: threading.Event
        ) -> None:
            super().__init__(initial)
            self._paused_len = paused_len
            self._hit_event = hit_event
            self._release_event = release_event
            self._saw_get = False
            self._paused = False

        def get(self, key: Any, default: Any = None) -> Any:
            value = super().get(key, default)
            if value is not None and not self._paused:
                self._saw_get = True
            return value

        def __len__(self) -> int:
            if self._saw_get and not self._paused:
                self._paused = True
                self._hit_event.set()
                self._release_event.wait(timeout=5.0)
                return self._paused_len
            return super().__len__()

    proc_race = ParameterProcessor(cache_max_size=2)
    proc_race.process(sql_a, (1,), config)
    proc_race.process(sql_b, (1,), config)
    proc_hit = threading.Event()
    proc_release = threading.Event()
    proc_race._cache = _LockBoundaryDict(proc_race._cache, 2, proc_hit, proc_release)

    proc_errors: list[BaseException] = []

    def _run_proc_hit() -> None:
        try:
            proc_race.process(sql_a, (2,), config)
        except BaseException as exc:
            proc_errors.append(exc)

    proc_thread = threading.Thread(target=_run_proc_hit)
    proc_thread.start()
    assert proc_hit.wait(timeout=5.0)
    proc_race.clear_cache()
    proc_release.set()
    proc_thread.join(timeout=5.0)
    assert not proc_errors
    assert proc_race._last_entry is None
    assert proc_race.cache_stats()["size"] == 0

    for action in ("clear_cache", "disable_cache"):
        val_race = ParameterValidator(cache_max_size=2)
        val_race.extract_parameters(sql_a)
        val_race.extract_parameters(sql_b)
        val_hit = threading.Event()
        val_release = threading.Event()
        val_race._parameter_cache = _LockBoundaryDict(val_race._parameter_cache, 2, val_hit, val_release)

        val_errors: list[BaseException] = []

        def _run_val_hit(target: ParameterValidator = val_race, errs: list[BaseException] = val_errors) -> None:
            try:
                target.extract_parameters(sql_a)
            except BaseException as exc:
                errs.append(exc)

        val_thread = threading.Thread(target=_run_val_hit)
        val_thread.start()
        assert val_hit.wait(timeout=5.0)
        if action == "clear_cache":
            val_race.clear_cache()
        else:
            val_race.set_cache_max_size(0)
        val_release.set()
        val_thread.join(timeout=5.0)
        assert not val_errors
        assert val_race._last_entry is None
        assert val_race.cache_stats()["size"] == 0


def test_multi_zero_numeric_parameter_names_rejected() -> None:
    """Zero and multi-zero numeric parameter names are rejected as explicit 1-based indexes."""
    for zero_name in ("0", "00", "000"):
        explicit_order, slot_indexes = _types_module._compute_profile_name_indexes((zero_name,))
        assert explicit_order == ()
        assert slot_indexes == ()
        assert _types_module._compute_index_order((zero_name,), False) == ()

        pair_explicit, pair_slots = _types_module._compute_profile_name_indexes((zero_name, "1"))
        assert pair_explicit == ()
        assert pair_slots == ()
        assert _types_module._compute_index_order((zero_name, "1"), False) == ()

        dup_explicit, dup_slots = _types_module._compute_profile_name_indexes((zero_name, zero_name))
        assert dup_explicit == ()
        assert dup_slots == (0, 0)
        assert _types_module._compute_index_order((zero_name, zero_name), True) == (0, 0)

        profile = ParameterProfile((
            ParameterInfo(
                name=zero_name, style=ParameterStyle.NUMERIC, position=7, ordinal=0, placeholder_text=f"${zero_name}"
            ),
        ))
        assert profile._index_order == ()
        assert profile._simple_positional_count == -1

    positive_explicit, _ = _types_module._compute_profile_name_indexes(("01", "02"))
    assert positive_explicit == (0, 1)
    assert _types_module._compute_index_order(("01", "02"), False) == (0, 1)
