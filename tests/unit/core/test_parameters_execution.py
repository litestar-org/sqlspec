"""Unit tests for the sqlspec.core.parameters module."""

import re
from datetime import date, datetime, time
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
    TypedParameter,
    is_iterable_parameters,
    replace_null_parameters_with_literals,
    wrap_with_type,
)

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
def converter() -> ParameterConverter:
    """Create a ParameterConverter instance."""
    return ParameterConverter()


@pytest.fixture
def processor() -> ParameterProcessor:
    """Create a ParameterProcessor instance."""
    return ParameterProcessor()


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


def test_processor_cache_reuses_entry_for_same_shape() -> None:
    """ParameterProcessor caches execution plans across repeated calls with identical shape."""
    processor = ParameterProcessor()
    config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.QMARK,
        default_execution_parameter_style=ParameterStyle.POSITIONAL_PYFORMAT,
    )
    sql = "SELECT * FROM users WHERE id = ?"
    first = processor.process_for_execution(sql, [1], config)
    second = processor.process_for_execution(sql, [2], config)
    stats = processor.cache_stats()
    assert first.sql == second.sql == "SELECT * FROM users WHERE id = %s"
    assert first.parameters == [1]
    assert second.parameters == [2]
    assert stats["misses"] == 1
    assert stats["hits"] == 1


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
