# pyright: reportAssignmentType=false
"""Tests for sqlspec.utils.serializers module.

Tests for the canonical JSON serialization surface and contract-level regressions.
"""

import json
import math
from dataclasses import dataclass
from typing import Any

import pytest

from sqlspec.core import CursorPagination
from sqlspec.core.filters import OffsetPagination
from sqlspec.utils.serializers import (
    __all__,
    from_json,
    get_collection_serializer,
    numpy_array_dec_hook,
    numpy_array_enc_hook,
    schema_dump,
    to_json,
)
from sqlspec.utils.serializers._numpy import numpy_array_predicate
from sqlspec.utils.serializers._schema import reset_serializer_cache


def test_to_json_basic_types() -> None:
    """Test serialization of basic Python types."""
    assert to_json("hello") == '"hello"'
    assert to_json(42) == "42"
    assert to_json(True) == "true"
    assert to_json(False) == "false"
    assert to_json(None) == "null"


def test_to_json_collections() -> None:
    """Test serialization of collections."""
    list_result = to_json([1, 2, 3])
    assert list_result in {"[1,2,3]", "[1, 2, 3]"}
    assert to_json([]) == "[]"
    result = to_json({"key": "value", "num": 42})
    parsed = json.loads(result)
    assert parsed == {"key": "value", "num": 42}
    assert to_json({}) == "{}"


def test_to_json_nested_structures() -> None:
    """Test serialization of nested data structures."""
    nested = {
        "users": [{"id": 1, "name": "Alice", "active": True}, {"id": 2, "name": "Bob", "active": False}],
        "metadata": {"total": 2, "page": 1},
    }
    result = to_json(nested)
    parsed = json.loads(result)
    assert parsed == nested


def test_to_json_unicode_strings() -> None:
    """Test serialization of Unicode strings."""
    unicode_text = "Hello 世界 🌍 café naïve résumé"
    result = to_json(unicode_text)
    parsed = json.loads(result)
    assert parsed == unicode_text


def test_to_json_special_characters() -> None:
    """Test serialization of strings with special characters."""
    special_chars = "Line1\nLine2\tTabbed\"Quoted'Single\\Backslash"
    result = to_json(special_chars)
    parsed = json.loads(result)
    assert parsed == special_chars


def test_to_json_offset_pagination() -> None:
    """Test serialization of OffsetPagination containers."""
    pagination = OffsetPagination([{"id": 1}], limit=10, offset=5, total=20)
    result = to_json(pagination)
    parsed = json.loads(result)
    assert parsed == {"items": [{"id": 1}], "limit": 10, "offset": 5, "total": 20}


def test_to_json_numeric_edge_cases() -> None:
    """Test serialization of edge case numeric values."""
    large_int = 9223372036854775807
    assert to_json(large_int) == str(large_int)
    assert to_json(-42) == "-42"
    assert to_json(0) == "0"
    assert to_json(0.0) == "0.0"


def test_to_json_empty_collections() -> None:
    """Test serialization of empty collections."""
    assert to_json([]) == "[]"
    assert to_json({}) == "{}"
    assert to_json(()) == "[]"


def test_to_json_tuple_serialization() -> None:
    """Test that tuples are serialized as JSON arrays."""
    tuple_result = to_json((1, 2, 3))
    assert tuple_result in {"[1,2,3]", "[1, 2, 3]"}
    assert to_json(()) == "[]"
    nested_tuple = ((1, 2), (3, 4))
    result = to_json(nested_tuple)
    parsed = json.loads(result)
    assert parsed == [[1, 2], [3, 4]]


def test_to_json_none_in_collections() -> None:
    """Test serialization of None values within collections."""
    data_with_none = {"value": None, "items": [1, None, "text"], "nested": {"null_field": None}}
    result = to_json(data_with_none)
    parsed = json.loads(result)
    assert parsed == data_with_none


def test_to_json_mixed_type_collections() -> None:
    """Test serialization of collections with mixed types."""
    mixed_list = [1, "string", True, None, {"nested": "dict"}, [1, 2]]
    result = to_json(mixed_list)
    parsed = json.loads(result)
    assert parsed == mixed_list


def test_from_json_basic_types() -> None:
    """Test deserialization of basic JSON types."""
    assert from_json('"hello"') == "hello"
    assert from_json("42") == 42
    assert from_json("3.14") == pytest.approx(3.14)
    assert from_json("true") is True
    assert from_json("false") is False
    assert from_json("null") is None


def test_from_json_collections() -> None:
    """Test deserialization of JSON collections."""
    assert from_json("[1, 2, 3]") == [1, 2, 3]
    assert from_json("[]") == []
    result = from_json('{"key": "value", "num": 42}')
    assert result == {"key": "value", "num": 42}
    assert from_json("{}") == {}


def test_from_json_nested_structures() -> None:
    """Test deserialization of nested JSON structures."""
    json_string = '\n    {\n        "users": [\n            {"id": 1, "name": "Alice", "active": true},\n            {"id": 2, "name": "Bob", "active": false}\n        ],\n        "metadata": {\n            "total": 2,\n            "page": 1\n        }\n    }\n    '
    result = from_json(json_string)
    expected = {
        "users": [{"id": 1, "name": "Alice", "active": True}, {"id": 2, "name": "Bob", "active": False}],
        "metadata": {"total": 2, "page": 1},
    }
    assert result == expected


def test_from_json_unicode_strings() -> None:
    """Test deserialization of Unicode strings."""
    unicode_json = '"Hello 世界 🌍 café naïve résumé"'
    result = from_json(unicode_json)
    assert result == "Hello 世界 🌍 café naïve résumé"


def test_from_json_escaped_characters() -> None:
    """Test deserialization of strings with escaped characters."""
    escaped_json = '"Line1\\nLine2\\tTabbed\\"Quoted\'Single\\\\Backslash"'
    result = from_json(escaped_json)
    expected = "Line1\nLine2\tTabbed\"Quoted'Single\\Backslash"
    assert result == expected


def test_from_json_numeric_edge_cases() -> None:
    """Test deserialization of edge case numeric values."""
    assert from_json("9223372036854775807") == 9223372036854775807
    assert from_json("-42") == -42
    assert from_json("-3.14") == pytest.approx(-3.14)
    assert from_json("0") == 0
    assert from_json("0.0") == 0.0


def test_from_json_scientific_notation() -> None:
    """Test deserialization of scientific notation numbers."""
    assert from_json("1e5") == 100000.0
    assert from_json("1.5e-3") == 0.0015
    assert from_json("-2.5e2") == -250.0


def test_from_json_whitespace_handling() -> None:
    """Test that whitespace in JSON is handled correctly."""
    assert from_json('  "hello"  ') == "hello"
    assert from_json('\n\t{\n\t  "key": "value"\n\t}\n') == {"key": "value"}


def test_from_json_invalid_json_raises_error() -> None:
    """Test that invalid JSON raises appropriate errors."""
    try:
        import msgspec

        expected_errors = (ValueError, json.JSONDecodeError, msgspec.DecodeError)
    except ImportError:
        expected_errors = (ValueError, json.JSONDecodeError)
    with pytest.raises(expected_errors):
        from_json("invalid json")
    with pytest.raises(expected_errors):
        from_json('{"unclosed": "object"')
    with pytest.raises(expected_errors):
        from_json('["unclosed array"')
    with pytest.raises(expected_errors):
        from_json("")


def test_from_json_trailing_commas_error() -> None:
    """Test that trailing commas cause errors (strict JSON)."""
    try:
        import msgspec

        expected_errors = (ValueError, json.JSONDecodeError, msgspec.DecodeError)
    except ImportError:
        expected_errors = (ValueError, json.JSONDecodeError)
    with pytest.raises(expected_errors):
        from_json('{"key": "value",}')
    with pytest.raises(expected_errors):
        from_json("[1, 2, 3,]")


def test_round_trip_basic() -> None:
    """Test round-trip with basic data types."""
    test_data = ["string", 42, math.pi, True, False, None, [], {}]
    for data in test_data:
        serialized = to_json(data)
        deserialized = from_json(serialized)
        assert deserialized == data


def test_round_trip_complex() -> None:
    """Test round-trip with complex nested structures."""
    complex_data = {
        "string": "hello world",
        "number": 42,
        "float": 123.456,
        "boolean": True,
        "null": None,
        "array": [1, 2, 3, "mixed", {"nested": True}],
        "object": {
            "nested_string": "value",
            "nested_number": 100,
            "deeply_nested": {"level": 3, "items": ["a", "b", "c"]},
        },
    }
    serialized = to_json(complex_data)
    deserialized = from_json(serialized)
    assert deserialized == complex_data


def test_round_trip_unicode() -> None:
    """Test round-trip with Unicode data."""
    unicode_data = {
        "english": "hello",
        "chinese": "你好",
        "japanese": "こんにちは",
        "emoji": "🌍🚀💻",
        "accented": "café résumé naïve",
        "special": 'quotes"backslash\\newline\n',
    }
    serialized = to_json(unicode_data)
    deserialized = from_json(serialized)
    assert deserialized == unicode_data


def test_round_trip_numeric_precision() -> None:
    """Test that numeric precision is maintained in round-trip."""
    numeric_data = {
        "integer": 123456789,
        "float": 123.456,
        "negative": -987.654,
        "zero": 0,
        "large": 9223372036854775807,
    }
    serialized = to_json(numeric_data)
    deserialized = from_json(serialized)
    assert deserialized == numeric_data


def test_round_trip_empty_structures() -> None:
    """Test round-trip with empty data structures."""
    empty_data = {
        "empty_list": [],
        "empty_dict": {},
        "list_with_empty": [[], {}],
        "dict_with_empty": {"empty_list": [], "empty_dict": {}},
    }
    serialized = to_json(empty_data)
    deserialized = from_json(serialized)
    assert deserialized == empty_data


def test_edge_case_very_long_strings() -> None:
    """Test serialization of very long strings."""
    long_string = "x" * 10000
    serialized = to_json(long_string)
    deserialized = from_json(serialized)
    assert deserialized == long_string


def test_edge_case_deeply_nested_structures() -> None:
    """Test deeply nested data structures."""
    nested = "base"
    for i in range(100):
        nested = {"level": i, "data": nested}
    serialized = to_json(nested)
    deserialized = from_json(serialized)
    current = deserialized
    for i in range(99, -1, -1):
        assert current["level"] == i
        current = current["data"]
    assert current == "base"


def test_edge_case_large_arrays() -> None:
    """Test serialization of large arrays."""
    large_array = list(range(10000))
    serialized = to_json(large_array)
    deserialized = from_json(serialized)
    assert deserialized == large_array


def test_edge_case_dict_with_numeric_keys() -> None:
    """Test that dict keys are properly handled."""
    data = {"1": "one", "2": "two", "key": "value"}
    serialized = to_json(data)
    deserialized = from_json(serialized)
    assert deserialized == data


def test_edge_case_special_float_values() -> None:
    """Test handling of special float values."""
    special_values = [float("inf"), float("-inf"), float("nan")]
    for value in special_values:
        try:
            serialized = to_json(value)
            json.loads(serialized)
        except (ValueError, OverflowError):
            pass


def test_compatibility_produces_valid_json() -> None:
    """Test that to_json produces JSON that can be parsed by stdlib json."""
    test_data = {"string": "hello", "number": 42, "array": [1, 2, 3], "nested": {"key": "value"}}
    serialized = to_json(test_data)
    stdlib_parsed = json.loads(serialized)
    assert stdlib_parsed == test_data


def test_compatibility_parses_stdlib_json_output() -> None:
    """Test that from_json can parse output from stdlib json."""
    test_data = {"string": "hello", "number": 42, "array": [1, 2, 3], "nested": {"key": "value"}}
    stdlib_serialized = json.dumps(test_data)
    our_parsed = from_json(stdlib_serialized)
    assert our_parsed == test_data


def test_compatibility_consistent_formatting() -> None:
    """Test that formatting is consistent with expectations."""
    simple_data = {"key": "value", "num": 42}
    our_output = to_json(simple_data)
    stdlib_output = json.dumps(simple_data)
    assert from_json(our_output) == json.loads(stdlib_output) == simple_data


@pytest.mark.parametrize(
    "test_input",
    [
        "simple string",
        42,
        math.pi,
        True,
        False,
        None,
        [],
        {},
        [1, 2, 3],
        {"key": "value"},
        {"mixed": [1, "two", {"three": 3}]},
    ],
)
def test_parametrized_round_trip(test_input: Any) -> None:
    """Parametrized test for round-trip serialization of various inputs."""
    serialized = to_json(test_input)
    deserialized = from_json(serialized)
    assert deserialized == test_input


def test_imports_work_correctly() -> None:
    """Test that the canonical serializer imports round-trip correctly."""
    assert callable(to_json)
    assert callable(from_json)
    test_data = {"test": "import"}
    assert from_json(to_json(test_data)) == test_data


def test_module_all_exports() -> None:
    """Test that __all__ contains the expected exports."""
    expected = {
        "DEFAULT_TYPE_ENCODERS",
        "SchemaSerializer",
        "TypeEncodersMap",
        "from_json",
        "get_collection_serializer",
        "get_serializer_metrics",
        "numpy_array_dec_hook",
        "numpy_array_enc_hook",
        "reset_serializer_cache",
        "schema_dump",
        "serialize_collection",
        "to_json",
    }
    assert set(__all__) == expected


def test_error_messages_are_helpful() -> None:
    """Test that error messages from invalid JSON are helpful."""
    try:
        from_json("invalid json content")
        assert False, "Should have raised an exception"
    except Exception as e:
        error_msg = str(e).lower()
        assert any(word in error_msg for word in ["json", "decode", "parse", "invalid", "expect", "malformed"])


def test_to_json_embeds_pydantic_models_as_objects() -> None:
    """Pydantic models should normalize to plain objects, not JSON strings."""
    try:
        from pydantic import BaseModel
    except ImportError:
        pytest.skip("pydantic not installed")

    class Payload(BaseModel):
        identifier: int
        label: str

    result = to_json({"payload": Payload(identifier=1, label="alpha")})
    assert json.loads(result) == {"payload": {"identifier": 1, "label": "alpha"}}


def test_to_json_raises_type_error_for_unsupported_objects() -> None:
    """Unsupported objects should fail explicitly instead of stringifying."""
    with pytest.raises(TypeError, match="unsupported"):
        to_json({"payload": object()})


numpy_available = pytest.importorskip("numpy", reason="NumPy not installed")


@pytest.mark.skipif(not numpy_available, reason="NumPy not installed")
def test_numpy_array_enc_hook_basic() -> None:
    """Test basic NumPy array encoding to list."""
    import numpy as np

    arr = np.array([1.0, 2.0, 3.0])
    result = numpy_array_enc_hook(arr)
    assert result == [1.0, 2.0, 3.0]
    assert isinstance(result, list)


@pytest.mark.skipif(not numpy_available, reason="NumPy not installed")
def test_numpy_array_enc_hook_multidimensional() -> None:
    """Test NumPy array encoding for multi-dimensional arrays."""
    import numpy as np

    arr_2d = np.array([[1, 2], [3, 4]])
    result = numpy_array_enc_hook(arr_2d)
    assert result == [[1, 2], [3, 4]]
    arr_3d = np.array([[[1, 2], [3, 4]], [[5, 6], [7, 8]]])
    result_3d = numpy_array_enc_hook(arr_3d)
    assert result_3d == [[[1, 2], [3, 4]], [[5, 6], [7, 8]]]


@pytest.mark.skipif(not numpy_available, reason="NumPy not installed")
def test_numpy_array_enc_hook_empty() -> None:
    """Test NumPy array encoding for empty arrays."""
    import numpy as np

    empty_arr = np.array([])
    result = numpy_array_enc_hook(empty_arr)
    assert result == []


@pytest.mark.skipif(not numpy_available, reason="NumPy not installed")
def test_numpy_array_enc_hook_various_dtypes() -> None:
    """Test NumPy array encoding for various dtypes."""
    import numpy as np

    arr_float32 = np.array([1.0, 2.0, 3.0], dtype=np.float32)
    assert numpy_array_enc_hook(arr_float32) == [1.0, 2.0, 3.0]
    arr_float64 = np.array([1.0, 2.0, 3.0], dtype=np.float64)
    assert numpy_array_enc_hook(arr_float64) == [1.0, 2.0, 3.0]
    arr_int64 = np.array([1, 2, 3], dtype=np.int64)
    assert numpy_array_enc_hook(arr_int64) == [1, 2, 3]
    arr_uint8 = np.array([1, 2, 3], dtype=np.uint8)
    assert numpy_array_enc_hook(arr_uint8) == [1, 2, 3]


@pytest.mark.skipif(not numpy_available, reason="NumPy not installed")
def test_numpy_array_enc_hook_non_array() -> None:
    """Test that non-array values are passed through unchanged."""
    assert numpy_array_enc_hook([1, 2, 3]) == [1, 2, 3]
    assert numpy_array_enc_hook("string") == "string"
    assert numpy_array_enc_hook(42) == 42
    assert numpy_array_enc_hook(None) is None


@pytest.mark.skipif(not numpy_available, reason="NumPy not installed")
def test_numpy_array_dec_hook_basic() -> None:
    """Test basic list decoding to NumPy array."""
    import numpy as np

    result = numpy_array_dec_hook([1.0, 2.0, 3.0])
    assert isinstance(result, np.ndarray)
    assert np.array_equal(result, np.array([1.0, 2.0, 3.0]))


@pytest.mark.skipif(not numpy_available, reason="NumPy not installed")
def test_numpy_array_dec_hook_multidimensional() -> None:
    """Test list decoding for multi-dimensional arrays."""
    import numpy as np

    result_2d = numpy_array_dec_hook([[1, 2], [3, 4]])
    expected_2d = np.array([[1, 2], [3, 4]])
    assert isinstance(result_2d, np.ndarray)
    assert np.array_equal(result_2d, expected_2d)


@pytest.mark.skipif(not numpy_available, reason="NumPy not installed")
def test_numpy_array_dec_hook_empty() -> None:
    """Test list decoding for empty lists."""
    import numpy as np

    result = numpy_array_dec_hook([])
    assert isinstance(result, np.ndarray)
    assert len(result) == 0


@pytest.mark.skipif(not numpy_available, reason="NumPy not installed")
def test_numpy_array_dec_hook_non_list() -> None:
    """Test that non-list values are passed through unchanged."""
    assert numpy_array_dec_hook("string") == "string"
    assert numpy_array_dec_hook(42) == 42
    assert numpy_array_dec_hook(None) is None


@pytest.mark.skipif(not numpy_available, reason="NumPy not installed")
def test_numpy_array_dec_hook_supports_litestar_decoder_signature() -> None:
    """The decoder hook should accept Litestar's ``(target_type, value)`` contract."""
    import numpy as np

    decoded = numpy_array_dec_hook(np.ndarray, [1.0, 2.0, 3.0])
    assert isinstance(decoded, np.ndarray)
    assert np.array_equal(decoded, np.array([1.0, 2.0, 3.0]))


@pytest.mark.skipif(not numpy_available, reason="NumPy not installed")
def test_numpy_array_predicate_basic() -> None:
    """Test NumPy array predicate for type checking."""
    import numpy as np

    arr = np.array([1, 2, 3])
    assert numpy_array_predicate(arr) is True
    assert numpy_array_predicate(np.ndarray) is True
    assert numpy_array_predicate([1, 2, 3]) is False
    assert numpy_array_predicate("string") is False
    assert numpy_array_predicate(42) is False
    assert numpy_array_predicate(None) is False


@pytest.mark.skipif(not numpy_available, reason="NumPy not installed")
def test_numpy_round_trip() -> None:
    """Test round-trip NumPy array serialization."""
    import numpy as np

    original = np.array([1.5, 2.5, 3.5])
    encoded = numpy_array_enc_hook(original)
    decoded = numpy_array_dec_hook(encoded)
    assert isinstance(encoded, list)
    assert isinstance(decoded, np.ndarray)
    assert np.array_equal(decoded, original)


@pytest.mark.skipif(not numpy_available, reason="NumPy not installed")
def test_numpy_round_trip_multidimensional() -> None:
    """Test round-trip for multi-dimensional NumPy arrays."""
    import numpy as np

    original = np.array([[1, 2, 3], [4, 5, 6], [7, 8, 9]])
    encoded = numpy_array_enc_hook(original)
    decoded = numpy_array_dec_hook(encoded)
    assert isinstance(encoded, list)
    assert isinstance(decoded, np.ndarray)
    assert np.array_equal(decoded, original)


@pytest.mark.skipif(not numpy_available, reason="NumPy not installed")
def test_numpy_serialization_with_to_json() -> None:
    """Test that NumPy arrays can be serialized with to_json via hook."""
    import numpy as np

    arr = np.array([1.0, 2.0, 3.0])
    encoded = numpy_array_enc_hook(arr)
    json_str = to_json(encoded)
    assert isinstance(json_str, str)
    decoded_list = from_json(json_str)
    assert decoded_list == [1.0, 2.0, 3.0]


def test_structural_encoder_resolution_is_cached_by_exact_type(monkeypatch: pytest.MonkeyPatch) -> None:
    """Structural probes should run once per concrete type."""
    from sqlspec.utils.serializers import _json as json_module

    json_module._STRUCTURAL_ENCODER_CACHE.clear()

    @dataclass
    class _Payload:
        id: int

    original_probe = json_module.is_dataclass_instance
    call_count = 0

    def count_probe(value: Any) -> bool:
        nonlocal call_count
        call_count += 1
        return original_probe(value)

    monkeypatch.setattr(json_module, "is_dataclass_instance", count_probe)
    assert json_module._structural_encoder(_Payload(id=1)) == {"id": 1}
    assert json_module._structural_encoder(_Payload(id=2)) == {"id": 2}
    assert call_count == 1
    json_module._STRUCTURAL_ENCODER_CACHE.clear()


def test_schema_serializer_cache_is_lru_bounded(monkeypatch: pytest.MonkeyPatch) -> None:
    """Schema serializer cache should evict least-recently-used entries."""
    from sqlspec.utils.serializers import _schema as schema_module

    reset_serializer_cache()
    monkeypatch.setattr(schema_module, "_SCHEMA_SERIALIZER_CACHE_MAX_SIZE", 2)

    @dataclass
    class _First:
        id: int

    @dataclass
    class _Second:
        id: int

    @dataclass
    class _Third:
        id: int

    first = get_collection_serializer(_First(id=1))
    second = get_collection_serializer(_Second(id=1))
    assert len(schema_module._SCHEMA_SERIALIZERS) == 2
    assert get_collection_serializer(_First(id=2)) is first
    third = get_collection_serializer(_Third(id=1))
    assert len(schema_module._SCHEMA_SERIALIZERS) == 2
    assert schema_module._make_serializer_key(_First(id=3), True, False) in schema_module._SCHEMA_SERIALIZERS
    assert schema_module._make_serializer_key(_Third(id=2), True, False) in schema_module._SCHEMA_SERIALIZERS
    assert schema_module._make_serializer_key(_Second(id=2), True, False) not in schema_module._SCHEMA_SERIALIZERS
    assert get_collection_serializer(_Second(id=3)) is not second
    assert third.dump_one(_Third(id=4)) == {"id": 4}


def test_schema_serializer_cache_handles_concurrent_registration() -> None:
    """Concurrent cold-cache registrations should publish one serializer per key."""
    from concurrent.futures import ThreadPoolExecutor

    reset_serializer_cache()

    @dataclass
    class _Payload:
        id: int

    def get_serializer(index: int) -> int:
        return id(get_collection_serializer(_Payload(id=index)))

    with ThreadPoolExecutor(max_workers=8) as executor:
        serializer_ids = set(executor.map(get_serializer, range(32)))
    assert len(serializer_ids) == 1


@pytest.fixture(autouse=True)
def _reset_wire_format_serializer_cache() -> "Any":
    reset_serializer_cache()
    yield
    reset_serializer_cache()


def test_schema_dump_wire_format_opt_out_msgspec_rename_camel_python_names_opt_in() -> None:
    import msgspec

    class _User(msgspec.Struct, rename="camel"):
        user_id: str
        display_name: str

    obj = _User(user_id="abc", display_name="Cody")
    assert schema_dump(obj, wire_format=False) == {"user_id": "abc", "display_name": "Cody"}


def test_schema_dump_wire_format_opt_out_msgspec_rename_kebab_python_names_opt_in() -> None:
    import msgspec

    class _User(msgspec.Struct, rename="kebab"):
        user_id: str

    obj = _User(user_id="abc")
    assert schema_dump(obj, wire_format=False) == {"user_id": "abc"}


def test_schema_dump_wire_format_opt_out_wire_format_cache_isolation() -> None:
    """Cache must distinguish wire_format=True from =False for the same Struct type."""
    import msgspec

    class _User(msgspec.Struct, rename="camel"):
        user_id: str

    obj = _User(user_id="abc")
    assert schema_dump(obj, wire_format=True) == {"userId": "abc"}
    assert schema_dump(obj, wire_format=False) == {"user_id": "abc"}
    assert schema_dump(obj, wire_format=True) == {"userId": "abc"}
    assert schema_dump(obj) == {"user_id": "abc"}


@pytest.mark.parametrize(
    ("exclude_unset", "wire_format", "expected_key"),
    [(False, False, "user_id"), (False, True, "userId"), (True, False, "user_id"), (True, True, "userId")],
)
def test_schema_dump_wire_format_opt_out_msgspec_fields_are_precomputed_per_serializer(
    monkeypatch: pytest.MonkeyPatch, exclude_unset: bool, wire_format: bool, expected_key: str
) -> None:
    """Serializer registration should precompute immutable msgspec field metadata once."""
    import msgspec

    from sqlspec.utils.serializers import _schema as schema_module

    class _User(msgspec.Struct, rename="camel"):
        user_id: str

    original_fields = schema_module.msgspec_fields
    call_count = 0

    def count_fields(schema_type: type[Any]) -> Any:
        nonlocal call_count
        call_count += 1
        return original_fields(schema_type)

    monkeypatch.setattr(schema_module, "msgspec_fields", count_fields)
    pipeline = get_collection_serializer(_User(user_id="first"), exclude_unset=exclude_unset, wire_format=wire_format)
    assert call_count == 1
    dumped = pipeline.dump_many([_User(user_id="first"), _User(user_id="second")])
    assert dumped == [{expected_key: "first"}, {expected_key: "second"}]
    assert call_count == 1


def test_schema_dump_dataclass_fields_are_precomputed_per_serializer(monkeypatch: pytest.MonkeyPatch) -> None:
    """Serializer registration should precompute dataclass field metadata once."""

    from sqlspec.utils.serializers import _schema as schema_module

    @dataclass
    class _User:
        user_id: str
        display_name: str

    original_fields = schema_module.dataclasses_fields
    call_count = 0

    def count_fields(schema_type: type[Any]) -> Any:
        nonlocal call_count
        call_count += 1
        return original_fields(schema_type)

    reset_serializer_cache()
    monkeypatch.setattr(schema_module, "dataclasses_fields", count_fields)

    first = schema_dump(_User(user_id="first", display_name="Alice"), exclude_unset=False)
    second = schema_dump(_User(user_id="second", display_name="Bob"), exclude_unset=False)

    assert first == {"user_id": "first", "display_name": "Alice"}
    assert second == {"user_id": "second", "display_name": "Bob"}
    assert call_count == 1


def test_schema_dump_wire_format_opt_out_msgspec_dump_modes_use_one_parameterized_function() -> None:
    """Flat msgspec dumps use msgspec.structs.asdict while other modes use _dump_msgspec_struct."""
    import msgspec

    from sqlspec.utils.serializers import _schema as schema_module

    class _User(msgspec.Struct, rename="camel"):
        user_id: str

    class _Outer(msgspec.Struct):
        user: _User

    dump_function = getattr(schema_module, "_dump_msgspec_struct")
    flat_pipeline = get_collection_serializer(_User(user_id="first"), exclude_unset=False, wire_format=False)
    assert getattr(flat_pipeline, "_dump") is msgspec.structs.asdict
    nested_pipeline = get_collection_serializer(
        _Outer(user=_User(user_id="first")), exclude_unset=False, wire_format=False
    )
    assert getattr(getattr(nested_pipeline, "_dump"), "func") is dump_function
    assert schema_dump(_Outer(user=_User(user_id="first")), exclude_unset=False, wire_format=False) == {
        "user": {"user_id": "first"}
    }
    for exclude_unset, wire_format in ((False, True), (True, False), (True, True)):
        pipeline = get_collection_serializer(
            _User(user_id="first"), exclude_unset=exclude_unset, wire_format=wire_format
        )
        assert getattr(getattr(pipeline, "_dump"), "func") is dump_function


def test_schema_dump_wire_format_opt_out_pydantic_unaffected_by_wire_format() -> None:
    pytest.importorskip("pydantic")
    import pydantic

    class _User(pydantic.BaseModel):
        user_id: str = pydantic.Field(alias="userId")
        model_config = pydantic.ConfigDict(populate_by_name=True)

    obj = _User(userId="abc")
    assert schema_dump(obj, exclude_unset=False) == {"user_id": "abc"}
    assert schema_dump(obj, exclude_unset=False, wire_format=False) == {"user_id": "abc"}


def test_schema_dump_wire_format_opt_out_dataclass_unaffected_by_wire_format() -> None:
    from dataclasses import dataclass

    @dataclass
    class _User:
        user_id: str

    obj = _User(user_id="abc")
    assert schema_dump(obj, exclude_unset=False) == {"user_id": "abc"}
    assert schema_dump(obj, exclude_unset=False, wire_format=False) == {"user_id": "abc"}


def test_schema_dump_wire_format_opt_out_attrs_unaffected_by_wire_format() -> None:
    pytest.importorskip("attrs")
    import attrs

    @attrs.define
    class _User:
        user_id: str = attrs.field(alias="userId")

    obj = _User(userId="abc")
    assert schema_dump(obj, exclude_unset=False) == {"user_id": "abc"}
    assert schema_dump(obj, exclude_unset=False, wire_format=False) == {"user_id": "abc"}


@pytest.fixture(autouse=True)
def _reset_rename_serializer_cache() -> "Any":
    reset_serializer_cache()
    yield
    reset_serializer_cache()


def test_schema_dump_rename_rename_camel() -> None:
    import msgspec

    class _User(msgspec.Struct, rename="camel"):
        user_id: str
        display_name: str

    obj = _User(user_id="abc-123", display_name="Cody")
    assert schema_dump(obj, wire_format=True) == {"userId": "abc-123", "displayName": "Cody"}


def test_schema_dump_rename_rename_kebab() -> None:
    import msgspec

    class _User(msgspec.Struct, rename="kebab"):
        user_id: str
        display_name: str

    obj = _User(user_id="abc", display_name="Cody")
    assert schema_dump(obj, wire_format=True) == {"user-id": "abc", "display-name": "Cody"}


def test_schema_dump_rename_rename_pascal() -> None:
    import msgspec

    class _User(msgspec.Struct, rename="pascal"):
        user_id: str
        display_name: str

    obj = _User(user_id="abc", display_name="Cody")
    assert schema_dump(obj, wire_format=True) == {"UserId": "abc", "DisplayName": "Cody"}


def test_schema_dump_rename_rename_callable() -> None:
    import msgspec

    def _upper(name: str) -> str:
        return name.upper()

    class _User(msgspec.Struct, rename=_upper):
        user_id: str
        display_name: str

    obj = _User(user_id="abc", display_name="Cody")
    assert schema_dump(obj, wire_format=True) == {"USER_ID": "abc", "DISPLAY_NAME": "Cody"}


def test_schema_dump_rename_no_rename_preserved() -> None:
    import msgspec

    class _User(msgspec.Struct):
        user_id: str
        display_name: str

    obj = _User(user_id="abc", display_name="Cody")
    assert schema_dump(obj) == {"user_id": "abc", "display_name": "Cody"}


def test_schema_dump_rename_exclude_unset_with_rename() -> None:
    import msgspec
    from msgspec import UNSET

    class _User(msgspec.Struct, rename="camel", omit_defaults=False):
        user_id: str = UNSET
        display_name: str = UNSET

    obj = _User(user_id="abc")
    assert schema_dump(obj, exclude_unset=True, wire_format=True) == {"userId": "abc"}


@pytest.fixture(autouse=True)
def _reset_default_names_serializer_cache() -> "Any":
    reset_serializer_cache()
    yield
    reset_serializer_cache()


def test_schema_dump_default_is_python_names_msgspec_rename_camel_default_emits_python_names() -> None:
    import msgspec

    class _User(msgspec.Struct, rename="camel"):
        user_id: str
        display_name: str

    obj = _User(user_id="abc", display_name="Cody")
    assert schema_dump(obj) == {"user_id": "abc", "display_name": "Cody"}


def test_schema_dump_default_is_python_names_msgspec_rename_kebab_default_emits_python_names() -> None:
    import msgspec

    class _User(msgspec.Struct, rename="kebab"):
        user_id: str

    obj = _User(user_id="abc")
    assert schema_dump(obj) == {"user_id": "abc"}


def test_schema_dump_default_is_python_names_pydantic_alias_default_emits_python_names() -> None:
    pytest.importorskip("pydantic")
    import pydantic

    class _User(pydantic.BaseModel):
        user_id: str = pydantic.Field(alias="userId")
        model_config = pydantic.ConfigDict(populate_by_name=True)

    obj = _User(userId="abc")
    assert schema_dump(obj, exclude_unset=False) == {"user_id": "abc"}


def test_schema_dump_default_is_python_names_dataclass_default_emits_python_names() -> None:
    from dataclasses import dataclass

    @dataclass
    class _User:
        user_id: str

    obj = _User(user_id="abc")
    assert schema_dump(obj, exclude_unset=False) == {"user_id": "abc"}


def test_schema_dump_default_is_python_names_attrs_default_emits_python_names() -> None:
    pytest.importorskip("attrs")
    import attrs

    @attrs.define
    class _User:
        user_id: str = attrs.field(alias="userId")

    obj = _User(userId="abc")
    assert schema_dump(obj, exclude_unset=False) == {"user_id": "abc"}


def test_to_json_cursor_pagination() -> None:
    pagination = CursorPagination(
        [{"id": 1}], limit=10, next_cursor="abc", previous_cursor=None, has_next=True, has_previous=False
    )
    assert json.loads(to_json(pagination)) == {
        "items": [{"id": 1}],
        "limit": 10,
        "next_cursor": "abc",
        "previous_cursor": None,
        "has_next": True,
        "has_previous": False,
    }


def test_msgspec_serializer_decimal_matches_other_serializers() -> None:
    """MsgspecSerializer aligns Decimal encoding with OrjsonSerializer and StandardLibSerializer."""
    from decimal import Decimal

    from sqlspec.typing import MSGSPEC_INSTALLED, ORJSON_INSTALLED
    from sqlspec.utils.serializers._json import MsgspecSerializer, OrjsonSerializer, StandardLibSerializer

    if not MSGSPEC_INSTALLED:
        pytest.skip("msgspec not installed")

    payload = {"a": Decimal("1.5"), "b": Decimal("1.50"), "zero": Decimal(0)}
    msgspec_encoded = json.loads(MsgspecSerializer().encode(payload))
    stdlib_encoded = json.loads(StandardLibSerializer().encode(payload))
    assert msgspec_encoded == stdlib_encoded == {"a": 1.5, "b": 1.5, "zero": 0.0}
    if ORJSON_INSTALLED:
        assert json.loads(OrjsonSerializer().encode(payload)) == msgspec_encoded

    string_serializer = MsgspecSerializer(type_encoders={Decimal: str})
    assert json.loads(string_serializer.encode({"a": Decimal("1.50")})) == {"a": "1.50"}

    custom_serializer = MsgspecSerializer(type_encoders={Decimal: lambda d: f"dec:{d}"})
    assert json.loads(custom_serializer.encode({"a": Decimal("1.50")})) == {"a": "dec:1.50"}


def test_msgspec_serializer_legacy_encoder_without_decimal_format(monkeypatch: pytest.MonkeyPatch) -> None:
    """MsgspecSerializer falls back when Encoder rejects decimal_format (< 0.22)."""
    from decimal import Decimal

    import msgspec.json

    from sqlspec.utils.serializers._json import MsgspecSerializer

    real_encoder = msgspec.json.Encoder

    def legacy_encoder(*, enc_hook: Any = None, **kwargs: Any) -> Any:
        if "decimal_format" in kwargs:
            msg = "'decimal_format' is an invalid keyword argument"
            raise TypeError(msg)
        return real_encoder(enc_hook=enc_hook)

    monkeypatch.setattr(msgspec.json, "Encoder", legacy_encoder)
    serializer = MsgspecSerializer()
    assert json.loads(serializer.encode({"n": Decimal("2.5")})) == {"n": "2.5"}


def test_msgspec_serializer_decode_error_avoids_double_parsing(monkeypatch: pytest.MonkeyPatch) -> None:
    """MsgspecSerializer.decode raises DecodeError directly and decodes str natively."""
    import msgspec

    from sqlspec.utils.serializers import _json as json_module
    from sqlspec.utils.serializers._json import MsgspecSerializer

    def fail_fallback() -> Any:
        pytest.fail("Fallback serializer should not be called on DecodeError")

    monkeypatch.setattr(json_module, "_orjson_fallback", fail_fallback)
    monkeypatch.setattr(json_module, "_stdlib_fallback", fail_fallback)

    serializer = MsgspecSerializer()
    with pytest.raises(msgspec.DecodeError):
        serializer.decode("{invalid json")
    with pytest.raises(msgspec.DecodeError):
        serializer.decode(b"{invalid json")

    assert serializer.decode('{"greeting": "café 🚀"}') == {"greeting": "café 🚀"}


def test_msgspec_serializer_jsonl_encode_and_decode(monkeypatch: pytest.MonkeyPatch) -> None:
    """encode_jsonl, decode_jsonl, to_jsonl, and from_jsonl handle sequences, generators, and blanks."""
    import msgspec.json

    from sqlspec.utils.serializers import _json as json_module
    from sqlspec.utils.serializers._json import MsgspecSerializer, from_jsonl, to_jsonl

    rows = [{"id": 1, "name": "Alice"}, {"id": 2, "name": "Bob"}]
    encoded = to_jsonl(rows)
    assert encoded == b'{"id":1,"name":"Alice"}\n{"id":2,"name":"Bob"}\n'
    assert from_jsonl(encoded) == rows
    assert from_jsonl("\n  \n" + encoded.decode("utf-8") + "\n") == rows
    assert from_jsonl("") == []
    assert from_jsonl(b"") == []

    stream_encoded = to_jsonl(row for row in rows)
    assert from_jsonl(stream_encoded) == rows

    serializer = MsgspecSerializer()
    monkeypatch.setattr(serializer, "_use_encode_lines", False)
    assert serializer.encode_jsonl(rows) == encoded
    monkeypatch.setattr(serializer, "_use_decode_lines", False)
    assert serializer.decode_jsonl(encoded.decode("utf-8")) == rows

    monkeypatch.setattr(msgspec, "__version__", "0.22.0")
    assert json_module._msgspec_supports_encode_lines(msgspec.json.Encoder) is False


def test_lazy_type_encoders_snapshot_and_enc_hook_exact_lookup() -> None:
    """_LazyTypeEncoders.snapshot returns a plain dict refreshed on mutation."""
    import enum
    import uuid
    from pathlib import PurePosixPath

    from sqlspec.utils.serializers._json import DEFAULT_TYPE_ENCODERS, _enc_hook, _LazyTypeEncoders

    class _Status(enum.IntEnum):
        OK = 200

    class _CustomBox:
        def __init__(self, label: str) -> None:
            self.label = label

    registry = _LazyTypeEncoders({**DEFAULT_TYPE_ENCODERS})
    snap1 = registry.snapshot()
    assert type(snap1) is dict
    assert registry.snapshot() is snap1

    registry[_CustomBox] = lambda box: box.label
    snap2 = registry.snapshot()
    assert snap2 is not snap1
    assert _CustomBox in snap2

    hook = _enc_hook(registry)
    assert hook(_CustomBox("v1")) == "v1"
    assert hook(_Status.OK) == 200
    assert hook(PurePosixPath("/tmp/file")) == "/tmp/file"
    assert hook(uuid.UUID("12345678-1234-5678-1234-567812345678")) == "12345678-1234-5678-1234-567812345678"
