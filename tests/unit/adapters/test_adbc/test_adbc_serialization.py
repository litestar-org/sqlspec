"""Unit tests for ADBC JSON serializer configuration."""

from typing import Any

import pytest

from sqlspec.adapters.adbc import AdbcConfig
from sqlspec.adapters.adbc.core import (
    apply_driver_features,
    get_statement_config,
    prepare_parameters_with_casts,
    prepare_postgres_parameters,
)
from sqlspec.adapters.adbc.type_converter import ADBCOutputConverter
from sqlspec.core import SQL
from sqlspec.utils.serializers import to_json


def test_default_json_serializer() -> None:
    """Test that ADBC config defaults to standard to_json serializer."""
    config = AdbcConfig()

    assert "json_serializer" in config.driver_features
    assert config.driver_features["json_serializer"] is to_json


def test_custom_json_serializer_function() -> None:
    """Test that custom JSON serializer function can be provided."""

    def custom_serializer(data: Any) -> str:
        """Custom JSON serializer for testing."""
        return f"custom:{data}"

    config = AdbcConfig(driver_features={"json_serializer": custom_serializer})

    assert config.driver_features["json_serializer"] is custom_serializer
    assert config.driver_features["json_serializer"]({"key": "value"}) == "custom:{'key': 'value'}"


def test_custom_json_serializer_orjson() -> None:
    """Test that orjson can be used as custom JSON serializer."""
    pytest.importorskip("orjson")
    import orjson

    def orjson_serializer(data: Any) -> str:
        """Wrapper for orjson serializer."""
        return orjson.dumps(data).decode("utf-8")

    config = AdbcConfig(driver_features={"json_serializer": orjson_serializer})

    test_data = {"key": "value", "number": 42}
    result = config.driver_features["json_serializer"](test_data)

    assert isinstance(result, str)
    assert "key" in result
    assert "value" in result


def test_custom_json_serializer_msgspec() -> None:
    """Test that msgspec can be used as custom JSON serializer."""
    pytest.importorskip("msgspec")
    import msgspec.json

    def msgspec_serializer(data: Any) -> str:
        """Wrapper for msgspec JSON serializer."""
        return msgspec.json.encode(data).decode("utf-8")

    config = AdbcConfig(driver_features={"json_serializer": msgspec_serializer})

    test_data = {"key": "value", "number": 42}
    result = config.driver_features["json_serializer"](test_data)

    assert isinstance(result, str)
    assert "key" in result
    assert "value" in result


def test_json_serializer_type_annotation() -> None:
    """Test that json_serializer accepts Callable[[Any], str]."""
    from collections.abc import Callable

    def typed_serializer(data: Any) -> str:
        """Typed JSON serializer for testing."""
        return str(data)

    config = AdbcConfig(driver_features={"json_serializer": typed_serializer})

    serializer: Callable[[Any], str] = config.driver_features["json_serializer"]
    assert callable(serializer)
    assert serializer({"test": "data"}) == "{'test': 'data'}"


def test_driver_features_defaults() -> None:
    """Test that all driver features have appropriate defaults."""
    config = AdbcConfig()

    assert config.driver_features["json_serializer"] is to_json
    assert config.driver_features["enable_cast_detection"] is True
    assert config.driver_features["enable_strict_type_coercion"] is False
    assert config.driver_features["enable_arrow_extension_types"] is True


def test_driver_features_override() -> None:
    """Test that driver features can be overridden selectively."""

    def custom_serializer(data: Any) -> str:
        return "custom"

    config = AdbcConfig(
        driver_features={
            "json_serializer": custom_serializer,
            "enable_cast_detection": False,
            "enable_strict_type_coercion": True,
        }
    )

    assert config.driver_features["json_serializer"] is custom_serializer
    assert config.driver_features["enable_cast_detection"] is False
    assert config.driver_features["enable_strict_type_coercion"] is True
    assert config.driver_features["enable_arrow_extension_types"] is True


def test_backward_compatibility_no_serializer() -> None:
    """Test backward compatibility when no json_serializer is provided."""
    config = AdbcConfig(driver_features={"enable_cast_detection": True})

    assert "json_serializer" in config.driver_features
    assert config.driver_features["json_serializer"] is to_json


def test_pg_textsearch_converter_keeps_postgres_json_and_array_handling() -> None:
    converter = ADBCOutputConverter("pg_textsearch")
    assert converter.convert_dict({"value": 1}) == to_json({"value": 1})
    assert converter.convert_sequence([1, None, 3]) == [1, None, 3]


def test_adbc_output_converter_respects_custom_json_serializer_and_nested_containers() -> None:
    """ADBCOutputConverter should use custom json_serializer and convert nested containers."""
    pg_converter = ADBCOutputConverter("postgres", json_serializer=lambda val: f"json:{val}")
    assert pg_converter.convert_dict({"a": 1}) == "json:{'a': 1}"
    assert pg_converter.convert_sequence([{"a": 1}, [2, {"b": 3}]]) == ["json:{'a': 1}", [2, "json:{'b': 3}"]]

    duck_converter = ADBCOutputConverter("duckdb", json_serializer=lambda val: f"duck:{val}")
    assert duck_converter.convert_dict({"nested": (1, 2)}) == {"nested": [1, 2]}


@pytest.mark.parametrize("cast_type", ["JSON", "JSONB", "TYPE.JSON", "TYPE.JSONB"])
@pytest.mark.parametrize(
    ("value", "expected"), [({"a": 1}, '{"a":1}'), ([1, 2], "[1,2]"), ((1, 2), "[1,2]"), ([], "[]"), ((), "[]")]
)
def test_adbc_prepare_parameters_with_casts_serializes_json_containers(
    cast_type: str, value: Any, expected: str
) -> None:
    """ADBC JSON/JSONB cast coercion serializes dict, list, and tuple values and unwraps TypedParameter."""
    from sqlspec.adapters.adbc.core import apply_driver_features, get_statement_config, prepare_parameters_with_casts
    from sqlspec.core import TypedParameter
    from sqlspec.utils.serializers._json import to_json

    stmt_config, _ = apply_driver_features(get_statement_config("postgres"), {})
    assert prepare_parameters_with_casts(
        [value], {1: cast_type}, stmt_config, dialect="postgres", json_serializer=to_json
    ) == [expected]
    assert prepare_parameters_with_casts(
        [TypedParameter(value, type(value), "jsonb")],
        {1: cast_type},
        stmt_config,
        dialect="postgres",
        json_serializer=to_json,
    ) == [expected]


@pytest.mark.parametrize("value", [[], (), [1, 2], {"a": 1}, True])
def test_adbc_declared_json_coercer_serializes_and_pickles(value: Any) -> None:
    """ADBC apply_driver_features wires a picklable declared JSON coercer."""
    import pickle

    from sqlspec.adapters.adbc.core import apply_driver_features, get_statement_config
    from sqlspec.utils.serializers._json import to_json

    stmt_config, _ = apply_driver_features(get_statement_config("postgres"), {})
    coercer = stmt_config.parameter_config.declared_json_coercer
    assert coercer is not None
    assert coercer(value, "jsonb") == to_json(value)
    restored = pickle.loads(pickle.dumps(coercer))
    assert restored == coercer
    assert hash(restored) == hash(coercer)


@pytest.mark.parametrize("cast_type", ["JSON", "JSONB", "TYPE.JSON", "TYPE.JSONB"])
@pytest.mark.parametrize("payload", [[{"a": 1}], ({"a": 1},)])
def test_adbc_prepare_postgres_parameters_avoids_double_encoding_json_sequences(cast_type: str, payload: Any) -> None:
    """prepare_postgres_parameters skips convert_sequence for JSON/JSONB cast positions and preserves single encoding."""
    stmt_config, _ = apply_driver_features(get_statement_config("postgres"), {})
    direct = prepare_postgres_parameters(
        [payload], {1: cast_type}, stmt_config, dialect="postgres", json_serializer=to_json
    )
    assert direct == ['[{"a":1}]']

    sql_stmt = SQL(f"SELECT $1::{cast_type.removeprefix('TYPE.').lower()}", [payload], statement_config=stmt_config)
    _, compiled_params = sql_stmt.compile()
    state = sql_stmt.get_processed_state()
    prepared = prepare_postgres_parameters(
        compiled_params, state.parameter_casts, stmt_config, dialect="postgres", json_serializer=to_json
    )
    assert prepared == ['[{"a":1}]']


@pytest.mark.parametrize(
    ("cast_type", "payload", "expected"),
    [("JSONB[]", [{"a": 1}], [['{"a":1}']]), ("TEXT[]", ("a", None, "b"), [["a", None, "b"]])],
)
def test_adbc_prepare_postgres_parameters_converts_non_json_array_sequences(
    cast_type: str, payload: Any, expected: Any
) -> None:
    """Non-JSON array cast positions still pass sequences through convert_sequence."""
    stmt_config, _ = apply_driver_features(get_statement_config("postgres"), {})
    assert (
        prepare_postgres_parameters([payload], {1: cast_type}, stmt_config, dialect="postgres", json_serializer=to_json)
        == expected
    )
    assert (
        prepare_parameters_with_casts(
            [payload], {1: cast_type}, stmt_config, dialect="postgres", json_serializer=to_json
        )
        == expected
    )
