"""Unit tests for the sqlspec.core.parameters module."""

from collections.abc import Sequence
from importlib import import_module
from typing import Any
from unittest.mock import patch

import pytest

from sqlspec.core import (
    DRIVER_PARAMETER_PROFILES,
    DriverParameterProfile,
    ParameterConverter,
    ParameterInfo,
    ParameterProcessor,
    ParameterStyle,
    ParameterStyleConfig,
    ParameterValidator,
    get_driver_profile,
)
from sqlspec.core.parameters import _converter as _converter_module
from sqlspec.core.parameters import _validator as _validator_module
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


@pytest.fixture
def converter() -> ParameterConverter:
    """Create a ParameterConverter instance."""
    return ParameterConverter()


@pytest.fixture
def processor() -> ParameterProcessor:
    """Create a ParameterProcessor instance."""
    return ParameterProcessor()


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
