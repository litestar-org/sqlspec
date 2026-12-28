"""Unit tests for the sqlspec.core.parameters module."""

import warnings
from collections.abc import Callable, Sequence
from decimal import Decimal
from importlib import import_module
from typing import Any
from unittest.mock import patch

import pytest
import sqlglot

from sqlspec.core import (
    DriverParameterProfile,
    ParameterConverter,
    ParameterInfo,
    ParameterProcessor,
    ParameterProfile,
    ParameterStyle,
    ParameterStyleConfig,
    ParameterValidator,
    replace_null_parameters_with_literals,
)
from sqlspec.core.parameters import _alignment as _alignment_module
from sqlspec.core.parameters import _processor as _processor_module
from sqlspec.exceptions import SQLSpecError
from tests.conftest import requires_patchable_internals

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
    config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.QMARK,
        supported_execution_parameter_styles={ParameterStyle.QMARK},
        default_execution_parameter_style=ParameterStyle.QMARK,
        type_coercion_map={Decimal: float},
    )
    result = processor.process("SELECT ?", Decimal("3.14"), config, wrap_types=False)
    assert isinstance(result.parameters, list)
    assert result.parameters == [3.14]
    assert isinstance(result.parameters[0], float)


def test_coerce_parameter_types_returns_custom_scalar(processor: "ParameterProcessor") -> None:
    """Test custom scalar coercion results are preserved."""

    class CustomValue:
        pass

    config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.QMARK,
        supported_execution_parameter_styles={ParameterStyle.QMARK},
        default_execution_parameter_style=ParameterStyle.QMARK,
        type_coercion_map={CustomValue: lambda value: "coerced"},
    )
    result = processor.process("SELECT ?", CustomValue(), config, wrap_types=False)
    assert result.parameters == ["coerced"]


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
    ("target_style", "expected_sql", "expected_params"),
    [
        (ParameterStyle.NAMED_COLON, "SELECT :param_0, :param_0, :param_1", {"param_0": 10, "param_1": 20}),
        (ParameterStyle.QMARK, "SELECT ?, ?, ?", (10, 10, 20)),
        (ParameterStyle.NUMERIC, "SELECT $1, $1, $2", (10, 20)),
        (ParameterStyle.POSITIONAL_COLON, "SELECT :1, :2, :3", (10, 10, 20)),
        (ParameterStyle.STATIC, "SELECT 10, 10, 20", None),
    ],
)
def test_positional_colon_converts_by_written_index(
    converter: ParameterConverter, target_style: ParameterStyle, expected_sql: str, expected_params: Any
) -> None:
    """POSITIONAL_COLON binds input placeholders by written index and expands to sequential slots on Oracle output."""
    sql = "SELECT :1, :1, :2"
    converted_sql, converted_params = converter.convert_placeholder_style(sql, (10, 20), target_style)
    assert converted_sql == expected_sql
    assert converted_params == expected_params
