# pyright: reportAssignmentType=false
"""Tests for sqlspec.utils.serializers module.

Tests for the canonical JSON serialization surface and contract-level regressions.
"""

import json
import math
import sys
import threading
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from decimal import Decimal
from typing import TYPE_CHECKING, Any, Literal, cast

import pytest

from sqlspec.core import CursorPagination
from sqlspec.core.filters import OffsetPagination
from sqlspec.typing import MSGSPEC_INSTALLED
from sqlspec.utils.serializers import (
    __all__,
    from_json,
    get_collection_serializer,
    numpy_array_dec_hook,
    numpy_array_enc_hook,
    schema_dump,
    serialize_collection,
    to_json,
)
from sqlspec.utils.serializers._json import MsgspecSerializer
from sqlspec.utils.serializers._numpy import numpy_array_predicate
from sqlspec.utils.serializers._schema import reset_serializer_cache
from tests.conftest import requires_patchable_internals

if TYPE_CHECKING:
    import msgspec

    class _RecursiveCompliantNode(msgspec.Struct):
        node_id: int
        child: "_RecursiveCompliantNode | None" = None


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
        "from_jsonl",
        "get_collection_serializer",
        "get_serializer_metrics",
        "normalize_json_builtins",
        "numpy_array_dec_hook",
        "numpy_array_enc_hook",
        "reset_serializer_cache",
        "schema_dump",
        "serialize_collection",
        "to_json",
        "to_jsonl",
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


@requires_patchable_internals
def test_structural_encoder_resolution_is_cached_by_exact_type(monkeypatch: pytest.MonkeyPatch) -> None:
    """Structural probes should run once per concrete type."""
    from sqlspec.utils.serializers import _json as json_module
    from sqlspec.utils.serializers._json import JSONTypeEncoder

    JSONTypeEncoder.reset_structural_cache()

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
    try:
        assert JSONTypeEncoder._structural_encoder(_Payload(id=1)) == {"id": 1}
        assert JSONTypeEncoder._structural_encoder(_Payload(id=2)) == {"id": 2}
        assert call_count == 1
    finally:
        JSONTypeEncoder.reset_structural_cache()


@requires_patchable_internals
def test_schema_serializer_cache_is_cow_partial_eviction_bounded(monkeypatch: pytest.MonkeyPatch) -> None:
    """Schema serializer cache uses a lock-free COW dict with partial half-eviction."""
    from sqlspec.utils.serializers import _schema as schema_module

    reset_serializer_cache()
    assert type(schema_module._SCHEMA_SERIALIZERS) is dict
    monkeypatch.setattr(schema_module, "_SCHEMA_SERIALIZER_CACHE_MAX_SIZE", 4)

    @dataclass
    class _Item0:
        id: int

    @dataclass
    class _Item1:
        id: int

    @dataclass
    class _Item2:
        id: int

    @dataclass
    class _Item3:
        id: int

    @dataclass
    class _Item4:
        id: int

    first = get_collection_serializer(_Item0(id=1))
    second = get_collection_serializer(_Item1(id=1))
    third = get_collection_serializer(_Item2(id=1))
    fourth = get_collection_serializer(_Item3(id=1))
    snapshot_before_hit = schema_module._SCHEMA_SERIALIZERS
    assert len(snapshot_before_hit) == 4
    assert get_collection_serializer(_Item0(id=2)) is first
    assert schema_module._SCHEMA_SERIALIZERS is snapshot_before_hit

    fifth = get_collection_serializer(_Item4(id=1))
    snapshot_after_evict = schema_module._SCHEMA_SERIALIZERS
    assert snapshot_after_evict is not snapshot_before_hit
    assert len(snapshot_after_evict) == 3
    assert schema_module._make_serializer_key(_Item0(id=3), True, False) not in snapshot_after_evict
    assert schema_module._make_serializer_key(_Item1(id=3), True, False) not in snapshot_after_evict
    assert schema_module._make_serializer_key(_Item2(id=3), True, False) in snapshot_after_evict
    assert schema_module._make_serializer_key(_Item3(id=3), True, False) in snapshot_after_evict
    assert schema_module._make_serializer_key(_Item4(id=3), True, False) in snapshot_after_evict
    assert get_collection_serializer(_Item2(id=4)) is third
    assert get_collection_serializer(_Item3(id=4)) is fourth
    assert get_collection_serializer(_Item0(id=4)) is not first
    assert get_collection_serializer(_Item1(id=4)) is not second
    assert fifth.dump_one(_Item4(id=4)) == {"id": 4}


def test_get_collection_serializer_hit_takes_zero_locks_when_metrics_disabled(monkeypatch: pytest.MonkeyPatch) -> None:
    """Warm get_collection_serializer hits must not acquire _SERIALIZER_LOCK when metrics are disabled."""
    from sqlspec.utils.serializers import _schema as schema_module

    reset_serializer_cache()
    monkeypatch.setattr(schema_module, "_METRICS_ENABLED", False)

    @dataclass
    class _FastItem:
        id: int

    cached_pipeline = get_collection_serializer(_FastItem(id=1))

    class _ForbidLock:
        def __enter__(self) -> None:
            msg = "_SERIALIZER_LOCK must not be acquired on warm hit when _METRICS_ENABLED is False"
            raise AssertionError(msg)

        def __exit__(self, *_args: object) -> None:
            return None

    with monkeypatch.context() as mp:
        mp.setattr(schema_module, "_SERIALIZER_LOCK", _ForbidLock())
        assert get_collection_serializer(_FastItem(id=2)) is cached_pipeline
        assert schema_dump(_FastItem(id=3)) == {"id": 3}


def test_serializer_metrics_env_flag_accuracy_in_subprocess() -> None:
    """SQLSPEC_DEBUG_PIPELINE_CACHE=1 records accurate hits, misses, and size in COW cache."""
    import os
    import subprocess
    import sys

    script = (
        "from dataclasses import dataclass\n"
        "from sqlspec.utils.serializers import get_collection_serializer, get_serializer_metrics, reset_serializer_cache\n"
        "@dataclass\n"
        "class Item:\n"
        "    value: int\n"
        "reset_serializer_cache()\n"
        "get_collection_serializer(Item(1))\n"
        "get_collection_serializer(Item(2))\n"
        "get_collection_serializer(Item(3))\n"
        "m = get_serializer_metrics()\n"
        "assert m == {'hits': 2, 'misses': 1, 'max_size': 1, 'size': 1}, m\n"
    )
    env = {**os.environ, "SQLSPEC_DEBUG_PIPELINE_CACHE": "1"}
    completed = subprocess.run([sys.executable, "-c", script], env=env, capture_output=True, text=True, check=False)
    assert completed.returncode == 0, completed.stderr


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
    """Flat msgspec dumps use msgspec.structs.asdict while other modes use MsgspecDumper."""
    import msgspec

    from sqlspec.utils.serializers import _schema as schema_module

    class _User(msgspec.Struct, rename="camel"):
        user_id: str

    class _Outer(msgspec.Struct):
        user: _User

    assert not hasattr(schema_module, "_dump_msgspec_struct")
    assert not hasattr(schema_module, "_MSGSPEC_FLAT_STRUCT_CACHE")

    flat_pipeline = get_collection_serializer(_User(user_id="first"), exclude_unset=False, wire_format=False)
    assert getattr(flat_pipeline, "_dump") is msgspec.structs.asdict
    nested_pipeline = get_collection_serializer(
        _Outer(user=_User(user_id="first")), exclude_unset=False, wire_format=False
    )
    assert isinstance(getattr(nested_pipeline, "_dump"), schema_module.MsgspecDumper)
    assert schema_dump(_Outer(user=_User(user_id="first")), exclude_unset=False, wire_format=False) == {
        "user": {"user_id": "first"}
    }
    for exclude_unset, wire_format in ((False, True), (True, False), (True, True)):
        pipeline = get_collection_serializer(
            _User(user_id="first"), exclude_unset=exclude_unset, wire_format=wire_format
        )
        assert isinstance(getattr(pipeline, "_dump"), schema_module.MsgspecDumper)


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
    from sqlspec.utils.serializers._json import BaseJSONSerializer, MsgspecSerializer

    def fail_fallback(cls: type[Any]) -> Any:
        pytest.fail("Fallback serializer should not be called on DecodeError")

    assert not hasattr(json_module, "_orjson_fallback")
    assert not hasattr(json_module, "_orjson_fallback_serializer")
    monkeypatch.setattr(BaseJSONSerializer, "_stdlib_fallback", classmethod(fail_fallback))

    serializer = MsgspecSerializer()
    with pytest.raises(msgspec.DecodeError):
        serializer.decode("{invalid json")
    with pytest.raises(msgspec.DecodeError):
        serializer.decode(b"{invalid json")

    assert serializer.decode('{"greeting": "café 🚀"}') == {"greeting": "café 🚀"}


def test_msgspec_serializer_jsonl_encode_and_decode(monkeypatch: pytest.MonkeyPatch) -> None:
    """encode_jsonl, decode_jsonl, to_jsonl, and from_jsonl handle sequences, generators, and blanks."""
    import msgspec.json

    from sqlspec.utils.serializers import from_jsonl, to_jsonl
    from sqlspec.utils.serializers._json import MsgspecSerializer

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
    assert MsgspecSerializer._supports_encode_lines(msgspec.json.Encoder) is False
    assert not hasattr(MsgspecSerializer, "_msgspec_supports_encode_lines")

    from sqlspec.utils.serializers import _json as json_module

    assert hasattr(json_module, "_dump_msgspec_struct")
    assert not hasattr(json_module, "_dump_msgspec_struct_fields")


@pytest.mark.parametrize("serializer_name", ["msgspec", "orjson", "stdlib"])
def test_json_serializers_decode_buffer_types_and_decode_bytes_parity(serializer_name: str) -> None:
    """All JSON serializers decode bytes, bytearray, and memoryview with decode_bytes=False parity."""
    from sqlspec.typing import MSGSPEC_INSTALLED, ORJSON_INSTALLED
    from sqlspec.utils.serializers._json import MsgspecSerializer, OrjsonSerializer, StandardLibSerializer

    serializer: MsgspecSerializer | OrjsonSerializer | StandardLibSerializer
    if serializer_name == "msgspec":
        if not MSGSPEC_INSTALLED:
            pytest.skip("msgspec not installed")
        serializer = MsgspecSerializer()
    elif serializer_name == "orjson":
        if not ORJSON_INSTALLED:
            pytest.skip("orjson not installed")
        serializer = OrjsonSerializer()
    else:
        serializer = StandardLibSerializer()

    raw_bytes = '{"a": 1, "text": "café"}'.encode()
    raw_bytearray = bytearray(raw_bytes)
    raw_memoryview = memoryview(raw_bytes)
    sliced_memoryview = memoryview(b"xx" + raw_bytes + b"yy")[2:-2]
    expected = {"a": 1, "text": "café"}

    for payload in (raw_bytes, raw_bytearray, raw_memoryview, sliced_memoryview):
        assert serializer.decode(payload) == expected
        assert serializer.decode(payload, decode_bytes=False) is payload

    assert serializer.decode('{"a": 1}', decode_bytes=False) == {"a": 1}

    jsonl_bytes = b'{"id":1}\n{"id":2}\n'
    for jsonl_payload in (jsonl_bytes, bytearray(jsonl_bytes), memoryview(jsonl_bytes)):
        assert serializer.decode_jsonl(jsonl_payload) == [{"id": 1}, {"id": 2}]
    assert serializer.decode_jsonl(memoryview(b"")) == []
    assert serializer.decode_jsonl(bytearray()) == []


def test_from_json_and_from_jsonl_accept_bytearray_and_memoryview(monkeypatch: pytest.MonkeyPatch) -> None:
    """Public from_json and from_jsonl decode bytearray and memoryview including fallback jsonl."""
    from sqlspec.typing import MSGSPEC_INSTALLED
    from sqlspec.utils.serializers import from_jsonl
    from sqlspec.utils.serializers._json import MsgspecSerializer

    payload_bytes = b'{"a":1}'
    mv = memoryview(payload_bytes)
    ba = bytearray(payload_bytes)

    assert from_json(mv) == {"a": 1}
    assert from_json(ba) == {"a": 1}
    assert from_json(mv, decode_bytes=False) is mv
    assert from_json(ba, decode_bytes=False) is ba

    jsonl_bytes = b'{"a":1}\n{"b":2}\n'
    assert from_jsonl(memoryview(jsonl_bytes)) == [{"a": 1}, {"b": 2}]
    assert from_jsonl(bytearray(jsonl_bytes)) == [{"a": 1}, {"b": 2}]

    if MSGSPEC_INSTALLED:
        serializer = MsgspecSerializer()
        monkeypatch.setattr(serializer, "_use_decode_lines", False)
        assert serializer.decode_jsonl(memoryview(jsonl_bytes)) == [{"a": 1}, {"b": 2}]
        assert serializer.decode_jsonl(bytearray(jsonl_bytes)) == [{"a": 1}, {"b": 2}]


@pytest.mark.parametrize("gil_enabled", [True, False], ids=["gil_enabled", "free_threaded"])
def test_msgspec_serializer_uses_thread_local_encoders(monkeypatch: pytest.MonkeyPatch, gil_enabled: bool) -> None:
    """MsgspecSerializer shares one encoder under the GIL and caches one per thread when free-threaded."""
    if not MSGSPEC_INSTALLED:
        pytest.skip("msgspec not installed")

    real_is_gil_enabled = getattr(sys, "_is_gil_enabled", None)
    host_gil_disabled = callable(real_is_gil_enabled) and not bool(real_is_gil_enabled())

    monkeypatch.setattr(sys, "_is_gil_enabled", lambda: gil_enabled, raising=False)
    serializer = MsgspecSerializer()
    assert (serializer._encoder_local is None) is gil_enabled
    creator_encoder = serializer._get_encoder()
    assert serializer._get_encoder() is creator_encoder

    if gil_enabled and host_gil_disabled:
        encoded = serializer.encode({"worker": 0})
        assert isinstance(encoded, str)
        assert json.loads(encoded) == {"worker": 0}
        return

    barrier = threading.Barrier(4)

    def worker(idx: int) -> tuple[Any, Any, str]:
        barrier.wait(timeout=5)
        first = serializer._get_encoder()
        second = serializer._get_encoder()
        encoded = serializer.encode({"worker": idx})
        assert isinstance(encoded, str)
        return (first, second, encoded)

    with ThreadPoolExecutor(max_workers=4) as executor:
        results = list(executor.map(worker, range(4)))

    worker_encoder_ids = set()
    for idx, (first, second, encoded) in enumerate(results):
        assert first is second
        assert json.loads(encoded) == {"worker": idx}
        if gil_enabled:
            assert first is creator_encoder
        else:
            assert first is not creator_encoder
        worker_encoder_ids.add(id(first))
    assert len(worker_encoder_ids) == (1 if gil_enabled else 4)


def test_numpy_and_attrs_caches_respect_dependency_cache_generation() -> None:
    """Cached numpy and attrs handles refresh cleanly after reset_dependency_cache()."""
    from sqlspec.utils import module_loader
    from sqlspec.utils.serializers import _json as json_module
    from sqlspec.utils.serializers import _numpy as numpy_module

    np = pytest.importorskip("numpy")
    pytest.importorskip("attrs")
    import attrs

    @attrs.define
    class _Point:
        x: int
        y: int

    arr = np.array([1, 2, 3])
    assert numpy_array_enc_hook(arr) == [1, 2, 3]
    first_np_gen = numpy_module._numpy_cache[0] if numpy_module._numpy_cache is not None else -1
    assert json_module._dump_attrs_instance(_Point(1, 2)) == {"x": 1, "y": 2}
    first_attrs_gen = json_module._attrs_asdict_cache[0] if json_module._attrs_asdict_cache is not None else -1

    module_loader.reset_dependency_cache()

    assert numpy_array_enc_hook(arr) == [1, 2, 3]
    assert numpy_module._numpy_cache is not None
    assert numpy_module._numpy_cache[0] > first_np_gen
    assert json_module._dump_attrs_instance(_Point(3, 4)) == {"x": 3, "y": 4}
    assert json_module._attrs_asdict_cache is not None
    assert json_module._attrs_asdict_cache[0] > first_attrs_gen


def test_lazy_type_encoders_snapshot_and_enc_hook_exact_lookup() -> None:
    """_LazyTypeEncoders.snapshot returns a plain dict refreshed on mutation."""
    import enum
    import uuid
    from pathlib import PurePosixPath

    from sqlspec.utils.serializers._json import DEFAULT_TYPE_ENCODERS, JSONTypeEncoder, _LazyTypeEncoders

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

    hook = JSONTypeEncoder(registry)
    assert hook(_CustomBox("v1")) == "v1"
    assert hook(_Status.OK) == 200
    assert hook(PurePosixPath("/tmp/file")) == "/tmp/file"
    assert hook(uuid.UUID("12345678-1234-5678-1234-567812345678")) == "12345678-1234-5678-1234-567812345678"


@pytest.mark.parametrize(
    ("payload", "expected"),
    [
        (pytest.param(19.99, 19.99, id="finite_float")),
        (pytest.param(float("nan"), None, id="nan")),
        (pytest.param(float("inf"), None, id="pos_inf")),
        (pytest.param(float("-inf"), None, id="neg_inf")),
    ],
)
def test_normalize_json_builtins_floats_match_round_trip(payload: Any, expected: Any) -> None:
    """normalize_json_builtins normalizes finite and non-finite floats identically to from_json(to_json())."""
    from sqlspec.utils.serializers import normalize_json_builtins

    assert normalize_json_builtins(payload) == expected
    assert normalize_json_builtins(payload) == from_json(to_json(payload))


@requires_patchable_internals
@pytest.mark.parametrize("use_msgspec", [True, False])
def test_normalize_json_builtins_decimals_nested_and_rich_types(
    monkeypatch: pytest.MonkeyPatch, use_msgspec: bool
) -> None:
    """normalize_json_builtins handles Decimal, Decimal subclasses, non-finite floats, UUID, and datetime."""
    import datetime as dt
    import uuid
    from decimal import Decimal

    from sqlspec.typing import MSGSPEC_INSTALLED
    from sqlspec.utils.serializers import _json as json_module
    from sqlspec.utils.serializers import normalize_json_builtins

    if use_msgspec and not MSGSPEC_INSTALLED:
        pytest.skip("msgspec not installed")

    class _CurrencyDecimal(Decimal):
        pass

    monkeypatch.setattr(json_module, "MSGSPEC_INSTALLED", use_msgspec)
    monkeypatch.setattr(json_module, "_default_serializer", None)

    uid = uuid.UUID("12345678-1234-5678-1234-567812345678")
    ts = dt.datetime(2026, 1, 2, 3, 4, 5, tzinfo=dt.UTC)
    payload = {
        "exact_decimal": Decimal("19.99"),
        "zero_decimal": Decimal(0),
        "nan_decimal": Decimal("NaN"),
        "inf_decimal": Decimal("Infinity"),
        "neg_inf_decimal": Decimal("-Infinity"),
        "sub_decimal": _CurrencyDecimal("42.50"),
        "nested_list": [float("nan"), float("inf"), float("-inf"), Decimal("1.25"), {"uid": uid, "ts": ts}],
        "tuple_vals": (Decimal("3.5"), float("nan")),
    }
    expected = {
        "exact_decimal": 19.99,
        "zero_decimal": 0.0,
        "nan_decimal": None,
        "inf_decimal": None,
        "neg_inf_decimal": None,
        "sub_decimal": 42.5,
        "nested_list": [None, None, None, 1.25, {"uid": str(uid), "ts": "2026-01-02T03:04:05Z"}],
        "tuple_vals": [3.5, None],
    }

    normalized = normalize_json_builtins(payload)
    assert normalized == expected
    assert isinstance(normalized["exact_decimal"], float)
    assert isinstance(normalized["sub_decimal"], float)
    assert isinstance(payload["exact_decimal"], Decimal)

    if use_msgspec:
        assert normalize_json_builtins(Decimal("sNaN")) is None
        assert normalize_json_builtins(Decimal("1e1000")) is None
        assert normalized == from_json(to_json(payload))

    with pytest.raises(TypeError, match="unsupported"):
        normalize_json_builtins({"bad": object()})


def test_normalize_json_builtins_preserves_custom_decimal_precision(monkeypatch: pytest.MonkeyPatch) -> None:
    from sqlspec.utils.serializers import DEFAULT_TYPE_ENCODERS, normalize_json_builtins

    monkeypatch.setitem(DEFAULT_TYPE_ENCODERS, Decimal, str)
    assert normalize_json_builtins({"amount": Decimal("9007199254740993.00")}) == {"amount": "9007199254740993.00"}


def test_normalize_json_builtins_invokes_decimal_subclass_custom_encoder() -> None:
    """Decimal subclasses invoke registered custom encoders while exact Decimal converts to float."""
    from decimal import Decimal

    from sqlspec.utils.serializers import DEFAULT_TYPE_ENCODERS, normalize_json_builtins

    class _TaggedDecimal(Decimal):
        pass

    DEFAULT_TYPE_ENCODERS[_TaggedDecimal] = lambda value: f"tagged:{value}"
    try:
        payload = {"exact": Decimal("2.5"), "tagged": _TaggedDecimal("2.5")}
        assert normalize_json_builtins(payload) == {"exact": 2.5, "tagged": "tagged:2.5"}
    finally:
        DEFAULT_TYPE_ENCODERS.pop(_TaggedDecimal, None)


@pytest.mark.parametrize(("extra_encoders", "expected_exact"), [({}, 1.5), ({Decimal: str}, "1.5")])
def test_msgspec_serializer_decimal_subclass_encoder_precedence(
    extra_encoders: dict[type, Any], expected_exact: Any
) -> None:
    """MsgspecSerializer avoids native Decimal shortcutting when a Decimal subclass encoder is registered."""
    from decimal import Decimal

    from sqlspec.typing import MSGSPEC_INSTALLED
    from sqlspec.utils.serializers._json import MsgspecSerializer

    if not MSGSPEC_INSTALLED:
        pytest.skip("msgspec not installed")

    class _MoneyDecimal(Decimal):
        pass

    class _SubMoneyDecimal(_MoneyDecimal):
        pass

    encoders: dict[type, Any] = {**extra_encoders, _MoneyDecimal: lambda value: f"USD {value}"}
    serializer = MsgspecSerializer(type_encoders=encoders)
    assert serializer._resolve_decimal_format(encoders) is serializer._enc_hook

    encoded = json.loads(
        serializer.encode({"exact": Decimal("1.5"), "money": _MoneyDecimal("9.99"), "sub": _SubMoneyDecimal("4.25")})
    )
    assert encoded == {"exact": expected_exact, "money": "USD 9.99", "sub": "USD 4.25"}


def test_msgspec_serializer_encode_lines_logs_fallback_once_per_instance(caplog: pytest.LogCaptureFixture) -> None:
    """MsgspecSerializer.encode_jsonl emits at most one fallback log per serializer instance."""
    import logging

    from sqlspec.typing import MSGSPEC_INSTALLED
    from sqlspec.utils.serializers._json import MsgspecSerializer

    if not MSGSPEC_INSTALLED:
        pytest.skip("msgspec not installed")

    class FailingLinesEncoder:
        def encode_lines(self, rows: Any) -> bytes:
            msg = "encode_lines failure"
            raise ValueError(msg)

        def encode_into(self, row: Any, buffer: bytearray, offset: int) -> None:
            msg = "encode_into failure"
            raise ValueError(msg)

    rows = [{"greeting": "café"}, {"rocket": "🚀"}]
    serializer = MsgspecSerializer()
    other_serializer = MsgspecSerializer()
    object.__setattr__(serializer, "_encoder", FailingLinesEncoder())
    object.__setattr__(serializer, "_use_encode_lines", True)
    object.__setattr__(other_serializer, "_encoder", FailingLinesEncoder())
    object.__setattr__(other_serializer, "_use_encode_lines", True)

    with caplog.at_level(logging.DEBUG, logger="sqlspec.utils.serializers._json"):
        first = serializer.encode_jsonl(rows)
        second = serializer.encode_jsonl(rows)
        third = other_serializer.encode_jsonl(rows)

    assert "café".encode() in first
    assert serializer.decode_jsonl(first) == rows
    assert serializer.decode_jsonl(second) == rows
    assert other_serializer.decode_jsonl(third) == rows

    fallback_records = [
        record
        for record in caplog.records
        if record.name == "sqlspec.utils.serializers._json" and "Msgspec JSON encode failed" in record.getMessage()
    ]
    assert len(fallback_records) == 2
    assert all("encode_lines failure" in record.getMessage() for record in fallback_records)


def test_msgspec_serializer_shared_encoder_handles_reentrant_and_concurrent_enc_hook() -> None:
    """Shared MsgspecSerializer encoder remains safe across re-entrant and concurrent enc_hook calls."""
    if not MSGSPEC_INSTALLED:
        pytest.skip("msgspec not installed")

    class _NestedBox:
        def __init__(self, value: int) -> None:
            self.value = value

    class _BarrierBox:
        def __init__(self, value: str) -> None:
            self.value = value

    barrier = threading.Barrier(2)
    holder: list[MsgspecSerializer] = []

    def encode_nested(box: _NestedBox) -> str:
        return cast("str", holder[0].encode({"inner": box.value}))

    def encode_barrier(box: _BarrierBox) -> str:
        barrier.wait(timeout=5.0)
        return box.value

    serializer = MsgspecSerializer(type_encoders={_NestedBox: encode_nested, _BarrierBox: encode_barrier})
    holder.append(serializer)

    reentrant = from_json(serializer.encode({"outer": _NestedBox(7)}))
    assert from_json(reentrant["outer"]) == {"inner": 7}

    results: list[bool] = []

    def worker(idx: int) -> None:
        token = str(idx) * 2048
        raw = serializer.encode({"id": idx, "box": _BarrierBox(token)})
        decoded = from_json(raw)
        results.append(decoded == {"id": idx, "box": token})

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=10.0)

    assert results == [True, True]


def test_json_type_encoder_structural_cache_partial_half_eviction(monkeypatch: pytest.MonkeyPatch) -> None:
    """JSONTypeEncoder structural cache evicts only the older half when reaching max size."""
    from sqlspec.utils.serializers._json import DEFAULT_TYPE_ENCODERS, JSONTypeEncoder

    JSONTypeEncoder.reset_structural_cache()
    monkeypatch.setattr(JSONTypeEncoder, "_structural_cache_max_size", 4)

    @dataclass
    class _Item0:
        v: int

    @dataclass
    class _Item1:
        v: int

    @dataclass
    class _Item2:
        v: int

    @dataclass
    class _Item3:
        v: int

    @dataclass
    class _Item4:
        v: int

    encoder = JSONTypeEncoder(DEFAULT_TYPE_ENCODERS)
    try:
        for cls in (_Item0, _Item1, _Item2, _Item3):
            assert encoder(cls(v=1)) == {"v": 1}
        assert len(JSONTypeEncoder._structural_cache) == 4

        assert encoder(_Item4(v=2)) == {"v": 2}
        cache = JSONTypeEncoder._structural_cache
        assert len(cache) == 3
        assert _Item0 not in cache
        assert _Item1 not in cache
        assert _Item2 in cache
        assert _Item3 in cache
        assert _Item4 in cache

        JSONTypeEncoder.reset_structural_cache()
        assert JSONTypeEncoder._structural_cache == {}
    finally:
        JSONTypeEncoder.reset_structural_cache()


def test_lazy_type_encoders_concurrent_reads_use_atomic_snapshots() -> None:
    """Concurrent readers iterating _LazyTypeEncoders never observe half-populated or mutating state."""
    from concurrent.futures import ThreadPoolExecutor

    from sqlspec.utils.serializers._json import DEFAULT_TYPE_ENCODERS, _LazyTypeEncoders

    registry = _LazyTypeEncoders({**DEFAULT_TYPE_ENCODERS})
    dynamic_types = [type(f"_DynamicType{i}", (), {}) for i in range(64)]

    def constant_encoder(index: int) -> "Callable[[Any], Any]":
        def encode(_value: Any) -> Any:
            return index

        return encode

    def writer() -> None:
        for idx, dyn_type in enumerate(dynamic_types):
            registry[dyn_type] = constant_encoder(idx)
        for dyn_type in dynamic_types:
            registry.pop(dyn_type, None)

    def reader() -> int:
        total = 0
        for _ in range(100):
            keys = list(registry)
            items = list(registry.items())
            total += len(keys) + len(items) + len(registry.copy())
        return total

    with ThreadPoolExecutor(max_workers=4) as executor:
        futures = [executor.submit(writer), *(executor.submit(reader) for _ in range(3))]
        for future in futures:
            future.result(timeout=10)


def test_msgspec_dumper_unified_cache_eviction_and_reset_preserves_asdict_fast_path(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """MsgspecDumper stores (field_pairs, is_flat) together with partial eviction and full reset."""
    import msgspec

    from sqlspec.utils.serializers import _schema as schema_module
    from sqlspec.utils.serializers._schema import MsgspecDumper

    reset_serializer_cache()
    assert not hasattr(schema_module, "_MSGSPEC_FLAT_STRUCT_CACHE")
    for removed_name in (
        "_dump_identity_dict",
        "_dump_msgspec_nested",
        "_dump_msgspec_struct",
        "_dump_dataclass",
        "_dump_pydantic",
        "_dump_dict_attr",
        "_dump_mapping",
        "_dump_function",
    ):
        assert not hasattr(schema_module, removed_name)

    monkeypatch.setattr(MsgspecDumper, "_cache_max_size", 4)
    struct_types = [
        msgspec.defstruct(f"_FlatEvict{idx}", [("user_id", str), ("count", int)], rename="camel") for idx in range(5)
    ]

    for idx in range(4):
        pipeline = get_collection_serializer(
            struct_types[idx](user_id=f"u{idx}", count=idx), exclude_unset=False, wire_format=False
        )
        assert getattr(pipeline, "_dump") is msgspec.structs.asdict

    assert len(MsgspecDumper._plan_cache) == 4
    fifth_pipeline = get_collection_serializer(
        struct_types[4](user_id="u4", count=4), exclude_unset=False, wire_format=False
    )
    assert getattr(fifth_pipeline, "_dump") is msgspec.structs.asdict
    assert len(MsgspecDumper._plan_cache) == 3
    assert (struct_types[0], False) not in MsgspecDumper._plan_cache
    assert (struct_types[1], False) not in MsgspecDumper._plan_cache
    assert (struct_types[2], False) in MsgspecDumper._plan_cache
    assert (struct_types[3], False) in MsgspecDumper._plan_cache
    assert (struct_types[4], False) in MsgspecDumper._plan_cache

    reused_pipeline = get_collection_serializer(
        struct_types[0](user_id="u0", count=0), exclude_unset=False, wire_format=False
    )
    assert getattr(reused_pipeline, "_dump") is msgspec.structs.asdict

    generation_before = schema_module._SERIALIZER_RESET_GENERATION
    reset_serializer_cache()
    assert schema_module._SERIALIZER_RESET_GENERATION == generation_before + 1
    assert MsgspecDumper._plan_cache == {}

    post_reset_pipeline = get_collection_serializer(
        struct_types[2](user_id="u2", count=2), exclude_unset=False, wire_format=False
    )
    assert getattr(post_reset_pipeline, "_dump") is msgspec.structs.asdict
    assert post_reset_pipeline.dump_one(struct_types[2](user_id="u2", count=2)) == {"user_id": "u2", "count": 2}


@pytest.mark.parametrize("exclude_unset", [False, True])
def test_pydantic_dumper_fast_path_batch_and_exclude_unset(exclude_unset: bool) -> None:
    """PydanticDumper uses SchemaSerializer/TypeAdapter batch fast path only when exclude_unset is False."""
    pytest.importorskip("pydantic")
    import pydantic

    from sqlspec.utils.serializers._schema import PydanticDumper

    class _Item(pydantic.BaseModel):
        item_id: int
        label: str = "default"

    class _SubItem(_Item):
        extra_tag: str = "sub"

    reset_serializer_cache()
    first = _Item(item_id=1)
    second = _Item(item_id=2, label="custom")
    pipeline = get_collection_serializer(first, exclude_unset=exclude_unset)
    dumper = getattr(pipeline, "_dump")
    assert isinstance(dumper, PydanticDumper)

    expected: list[dict[str, Any]]
    expected_mixed: list[dict[str, Any]]
    if exclude_unset:
        assert dumper._serializer is None
        assert dumper._list_serializer is None
        expected = [{"item_id": 1}, {"item_id": 2, "label": "custom"}]
        expected_mixed = [{"item_id": 1}, {"item_id": 3}]
    else:
        assert type(dumper._serializer).__name__ == "SchemaSerializer"
        assert type(dumper._list_serializer).__name__ == "SchemaSerializer"
        expected = [{"item_id": 1, "label": "default"}, {"item_id": 2, "label": "custom"}]
        expected_mixed = [{"item_id": 1, "label": "default"}, {"item_id": 3, "label": "default", "extra_tag": "sub"}]

    assert schema_dump(first, exclude_unset=exclude_unset) == expected[0]
    assert pipeline.dump_many([first, second]) == expected
    assert pipeline.dump_many(item for item in (first, second)) == expected
    assert serialize_collection([first, second], exclude_unset=exclude_unset) == expected
    assert serialize_collection([first, _SubItem(item_id=3)], exclude_unset=exclude_unset) == expected_mixed
    assert pipeline.dump_many([first, _SubItem(item_id=3)]) == expected_mixed


def test_pydantic_dumper_defer_build_and_custom_model_dump_override() -> None:
    """PydanticDumper never caches incomplete defer_build models and honors model_dump overrides."""
    pytest.importorskip("pydantic")
    import pydantic

    from sqlspec.utils.serializers._schema import PydanticDumper

    class _Deferred(pydantic.BaseModel):
        model_config = pydantic.ConfigDict(defer_build=True)
        item_id: int
        name: str

    class _CustomDump(pydantic.BaseModel):
        item_id: int
        token: str = "test-token-placeholder"

        def model_dump(self, **kwargs: Any) -> dict[str, Any]:
            base = super().model_dump(**kwargs)
            base["custom"] = True
            return base

    reset_serializer_cache()
    incomplete_instance = _Deferred.model_construct(item_id=1, name="alpha")
    assert getattr(_Deferred, "__pydantic_complete__", False) is False
    assert PydanticDumper.resolve_plan(_Deferred) is None
    assert _Deferred not in PydanticDumper._plan_cache

    assert schema_dump(incomplete_instance, exclude_unset=False) == {"item_id": 1, "name": "alpha"}
    assert getattr(_Deferred, "__pydantic_complete__", False) is True

    rebuilt_pipeline = get_collection_serializer(_Deferred(item_id=2, name="beta"), exclude_unset=False)
    rebuilt_dumper = getattr(rebuilt_pipeline, "_dump")
    assert isinstance(rebuilt_dumper, PydanticDumper)
    assert type(rebuilt_dumper._serializer).__name__ == "SchemaSerializer"
    assert type(rebuilt_dumper._list_serializer).__name__ == "SchemaSerializer"
    assert serialize_collection(
        [_Deferred(item_id=2, name="beta"), _Deferred(item_id=3, name="gamma")], exclude_unset=False
    ) == [{"item_id": 2, "name": "beta"}, {"item_id": 3, "name": "gamma"}]

    custom_a = _CustomDump(item_id=10)
    custom_b = _CustomDump(item_id=20, token="test-token-placeholder")
    custom_pipeline = get_collection_serializer(custom_a, exclude_unset=False)
    custom_dumper = getattr(custom_pipeline, "_dump")
    assert isinstance(custom_dumper, PydanticDumper)
    assert custom_dumper._serializer is None
    assert custom_dumper._list_serializer is None
    assert schema_dump(custom_a, exclude_unset=False) == {
        "item_id": 10,
        "token": "test-token-placeholder",
        "custom": True,
    }
    assert serialize_collection([custom_a, custom_b], exclude_unset=True) == [
        {"item_id": 10, "custom": True},
        {"item_id": 20, "token": "test-token-placeholder", "custom": True},
    ]


@pytest.mark.parametrize("field_count", [0, 1, 2, 3, 4, 5, 6])
@pytest.mark.parametrize("use_slots", [False, True])
@pytest.mark.parametrize("exclude_unset", [False, True])
def test_dataclass_dumper_flat_arities_and_slots(field_count: int, use_slots: bool, exclude_unset: bool) -> None:
    """DataclassDumper supports 0..6 flat fields, slots=True, and exclude_unset modes."""
    from dataclasses import make_dataclass

    from sqlspec.utils.serializers._schema import DataclassDumper

    field_defs = [(f"f{idx}", int) for idx in range(field_count)]
    cls = make_dataclass(f"_Dc{field_count}_{int(use_slots)}", field_defs, slots=use_slots)
    first_values = {f"f{idx}": idx for idx in range(field_count)}
    second_values = {f"f{idx}": idx + 10 for idx in range(field_count)}
    first = cls(**first_values)
    second = cls(**second_values)

    reset_serializer_cache()
    pipeline = get_collection_serializer(first, exclude_unset=exclude_unset)
    dumper = getattr(pipeline, "_dump")
    assert isinstance(dumper, DataclassDumper)
    assert dumper._is_flat is True
    assert schema_dump(first, exclude_unset=exclude_unset) == first_values
    assert pipeline.dump_many([first, second]) == [first_values, second_values]
    assert serialize_collection([first, second], exclude_unset=exclude_unset) == [first_values, second_values]


def test_dataclass_dumper_nested_containers_empty_and_partial_eviction(monkeypatch: pytest.MonkeyPatch) -> None:
    """DataclassDumper handles nested dataclasses, containers, Empty exclusion, and partial eviction."""
    from dataclasses import make_dataclass

    from sqlspec.typing import Empty
    from sqlspec.utils.serializers._schema import DataclassDumper

    @dataclass(slots=True)
    class _Inner:
        code: str
        note: Any = Empty

    @dataclass(slots=True)
    class _Outer:
        label: str
        inner: _Inner
        tags: list[str]
        meta: dict[str, int]
        optional: Any = Empty

    reset_serializer_cache()
    item = _Outer(label="root", inner=_Inner(code="ok"), tags=["a", "b"], meta={"x": 1})
    assert schema_dump(item, exclude_unset=True) == {
        "label": "root",
        "inner": {"code": "ok"},
        "tags": ["a", "b"],
        "meta": {"x": 1},
    }
    assert schema_dump(item, exclude_unset=False) == {
        "label": "root",
        "inner": {"code": "ok", "note": Empty},
        "tags": ["a", "b"],
        "meta": {"x": 1},
        "optional": Empty,
    }

    reset_serializer_cache()
    monkeypatch.setattr(DataclassDumper, "_cache_max_size", 4)
    dc_types = [make_dataclass(f"_EvictDc{idx}", [("v", int)]) for idx in range(5)]
    for idx in range(4):
        assert schema_dump(dc_types[idx](v=idx), exclude_unset=False) == {"v": idx}
    assert len(DataclassDumper._plan_cache) == 4
    assert schema_dump(dc_types[4](v=4), exclude_unset=False) == {"v": 4}
    assert len(DataclassDumper._plan_cache) == 3
    assert dc_types[0] not in DataclassDumper._plan_cache
    assert dc_types[1] not in DataclassDumper._plan_cache
    assert dc_types[4] in DataclassDumper._plan_cache


@pytest.mark.parametrize("use_slots", [True, False])
def test_attrs_dumper_flat_direct_and_nested_fallback(monkeypatch: pytest.MonkeyPatch, use_slots: bool) -> None:
    """AttrsDumper emits direct dicts for flat scalar classes and uses attrs.asdict for nested classes."""
    pytest.importorskip("attrs")
    from enum import Enum

    import attrs

    from sqlspec.utils.serializers._schema import AttrsDumper

    class _Status(Enum):
        ACTIVE = "active"

    @attrs.define(slots=use_slots)  # type: ignore[literal-required]
    class _FlatAttrs:
        user_id: str = attrs.field(alias="userId")
        count: int = 1
        status: _Status = _Status.ACTIVE
        computed: int = attrs.field(init=False, default=99)

    @attrs.define(slots=use_slots)  # type: ignore[literal-required]
    class _NestedAttrs:
        name: str
        child: _FlatAttrs
        items: list[_FlatAttrs]

    reset_serializer_cache()
    flat_items = [_FlatAttrs(userId="u1", count=1), _FlatAttrs(userId="u2", count=2)]
    flat_pipeline = get_collection_serializer(flat_items[0], exclude_unset=False)
    flat_dumper = getattr(flat_pipeline, "_dump")
    assert isinstance(flat_dumper, AttrsDumper)
    assert flat_dumper._is_flat is True
    assert flat_dumper._asdict_fn is None

    monkeypatch.setattr(attrs, "asdict", pytest.fail)
    assert schema_dump(flat_items[0], exclude_unset=False) == {
        "user_id": "u1",
        "count": 1,
        "status": _Status.ACTIVE,
        "computed": 99,
    }
    assert serialize_collection(flat_items, exclude_unset=False) == [
        {"user_id": "u1", "count": 1, "status": _Status.ACTIVE, "computed": 99},
        {"user_id": "u2", "count": 2, "status": _Status.ACTIVE, "computed": 99},
    ]

    monkeypatch.undo()
    reset_serializer_cache()
    nested = _NestedAttrs(name="grp", child=flat_items[0], items=flat_items)
    nested_pipeline = get_collection_serializer(nested, exclude_unset=False)
    nested_dumper = getattr(nested_pipeline, "_dump")
    assert isinstance(nested_dumper, AttrsDumper)
    assert nested_dumper._is_flat is False
    assert nested_dumper._asdict_fn is not None
    expected_nested = {
        "name": "grp",
        "child": {"user_id": "u1", "count": 1, "status": _Status.ACTIVE, "computed": 99},
        "items": [
            {"user_id": "u1", "count": 1, "status": _Status.ACTIVE, "computed": 99},
            {"user_id": "u2", "count": 2, "status": _Status.ACTIVE, "computed": 99},
        ],
    }
    assert schema_dump(nested, exclude_unset=False) == expected_nested
    assert serialize_collection([nested], exclude_unset=False) == [expected_nested]


@pytest.mark.parametrize(("exclude_unset", "wire_format"), [(False, False), (False, True), (True, False), (True, True)])
def test_serialize_collection_mixed_empty_none_and_iterables(exclude_unset: bool, wire_format: bool) -> None:
    """serialize_collection preserves exclude_unset and wire_format across mixed, empty, and None collections."""
    from collections import OrderedDict
    from types import MappingProxyType

    pytest.importorskip("pydantic")
    pytest.importorskip("attrs")
    import attrs
    import msgspec
    import pydantic

    class _StructItem(msgspec.Struct, rename="camel"):
        user_id: str
        note: str | msgspec.UnsetType = msgspec.UNSET

    class _PydItem(pydantic.BaseModel):
        user_id: str
        role: str = "member"

    @dataclass(slots=True)
    class _DcItem:
        user_id: str

    @attrs.define
    class _AttrsItem:
        user_id: str

    class _DictObj:
        def __init__(self, user_id: str) -> None:
            self.user_id = user_id

    reset_serializer_cache()
    assert serialize_collection([], exclude_unset=exclude_unset, wire_format=wire_format) == []
    assert serialize_collection((), exclude_unset=exclude_unset, wire_format=wire_format) == []
    assert serialize_collection([None, None], exclude_unset=exclude_unset, wire_format=wire_format) == [None, None]

    mixed = [
        _StructItem(user_id="s1"),
        _StructItem(user_id="s2", note="hi"),
        None,
        {"plain": 1},
        OrderedDict([("ordered", 2)]),
        "primitive",
        42,
        _PydItem(user_id="p1"),
        _PydItem(user_id="p2", role="admin"),
        _DcItem(user_id="d1"),
        _DcItem(user_id="d2"),
        _AttrsItem(user_id="a1"),
        _DictObj("o1"),
        MappingProxyType({"mapped": True}),
    ]

    struct_key = "userId" if wire_format else "user_id"
    expected_s1: dict[str, Any] = {struct_key: "s1"} if exclude_unset else {struct_key: "s1", "note": msgspec.UNSET}
    expected_s2: dict[str, Any] = {struct_key: "s2", "note": "hi"}
    expected_p1: dict[str, Any] = {"user_id": "p1"} if exclude_unset else {"user_id": "p1", "role": "member"}
    expected_p2: dict[str, Any] = {"user_id": "p2", "role": "admin"}
    expected = [
        expected_s1,
        expected_s2,
        None,
        {"plain": 1},
        OrderedDict([("ordered", 2)]),
        "primitive",
        42,
        expected_p1,
        expected_p2,
        {"user_id": "d1"},
        {"user_id": "d2"},
        {"user_id": "a1"},
        {"user_id": "o1"},
        {"mapped": True},
    ]

    assert serialize_collection(mixed, exclude_unset=exclude_unset, wire_format=wire_format) == expected
    assert serialize_collection(iter(mixed), exclude_unset=exclude_unset, wire_format=wire_format) == expected


def test_pydantic_and_attrs_dumpers_partial_half_eviction(monkeypatch: pytest.MonkeyPatch) -> None:
    """PydanticDumper and AttrsDumper evict only the older half when reaching max cache size."""
    pytest.importorskip("attrs")
    pytest.importorskip("pydantic")
    import attrs
    import pydantic

    from sqlspec.utils.serializers._schema import AttrsDumper, PydanticDumper

    reset_serializer_cache()
    monkeypatch.setattr(PydanticDumper, "_cache_max_size", 4)
    monkeypatch.setattr(AttrsDumper, "_cache_max_size", 4)

    pyd_types = [pydantic.create_model(f"_EvictPyd{idx}", v=(int, ...)) for idx in range(5)]
    attrs_types = [attrs.make_class(f"_EvictAttrs{idx}", {"v": attrs.field(type=int)}) for idx in range(5)]

    for idx in range(4):
        assert schema_dump(pyd_types[idx](v=idx), exclude_unset=False) == {"v": idx}
        assert schema_dump(attrs_types[idx](v=idx), exclude_unset=False) == {"v": idx}
    assert len(PydanticDumper._plan_cache) == 4
    assert len(AttrsDumper._plan_cache) == 4

    assert schema_dump(pyd_types[4](v=4), exclude_unset=False) == {"v": 4}
    assert schema_dump(attrs_types[4](v=4), exclude_unset=False) == {"v": 4}
    assert len(PydanticDumper._plan_cache) == 3
    assert len(AttrsDumper._plan_cache) == 3
    assert pyd_types[0] not in PydanticDumper._plan_cache
    assert pyd_types[1] not in PydanticDumper._plan_cache
    assert pyd_types[4] in PydanticDumper._plan_cache
    assert attrs_types[0] not in AttrsDumper._plan_cache
    assert attrs_types[1] not in AttrsDumper._plan_cache
    assert attrs_types[4] in AttrsDumper._plan_cache

    reset_serializer_cache()
    assert PydanticDumper._plan_cache == {}
    assert AttrsDumper._plan_cache == {}
    assert AttrsDumper._asdict_cache is None


def test_partial_evict_dict_consolidated_and_nested_struct_helper_renamed() -> None:
    """Duplicate partial-eviction helpers are removed and _field_type_has_nested_struct is renamed."""
    from sqlspec.utils import type_guards as type_guards_module
    from sqlspec.utils.serializers import _schema as schema_module

    assert not hasattr(schema_module, "_partial_evict_dict")
    assert not hasattr(schema_module, "_field_type_may_hold_nested_struct")
    assert hasattr(schema_module, "_field_type_has_nested_struct")
    assert not hasattr(type_guards_module._MsgspecRenameCache, "_copy_or_evict")


@pytest.mark.parametrize("field_count", [0, 1, 2, 3, 4, 5, 6])
@pytest.mark.parametrize("exclude_unset", [False, True])
@pytest.mark.parametrize("wire_format", [False, True])
@pytest.mark.parametrize("rename_mode", [None, "camel"])
def test_msgspec_dumper_flat_arities_exclude_unset_and_wire_format(
    field_count: int, exclude_unset: bool, wire_format: bool, rename_mode: Literal["camel"] | None
) -> None:
    """MsgspecDumper unrolls 1-5 flat fields and preserves exact outputs for 0..6 fields across modes."""
    import msgspec

    from sqlspec.utils.serializers._schema import MsgspecDumper

    fields_spec: list[tuple[str, Any, Any]] = [
        (f"field_{idx}", int | msgspec.UnsetType, msgspec.UNSET) for idx in range(field_count)
    ]
    struct_cls = msgspec.defstruct(f"_FlatArity{field_count}_{rename_mode or 'plain'}", fields_spec, rename=rename_mode)

    all_set_kwargs = {f"field_{idx}": idx for idx in range(field_count)}
    partial_kwargs = {f"field_{idx}": idx + 10 for idx in range(0, field_count, 2)}
    first = struct_cls(**all_set_kwargs)
    second = struct_cls(**partial_kwargs)

    def _expected_key(idx: int) -> str:
        return f"field{idx}" if (wire_format and rename_mode == "camel") else f"field_{idx}"

    expected_first = {_expected_key(idx): idx for idx in range(field_count)}
    expected_second: dict[str, Any] = {}
    for idx in range(field_count):
        key = _expected_key(idx)
        if idx % 2 == 0:
            expected_second[key] = idx + 10
        elif not exclude_unset:
            expected_second[key] = msgspec.UNSET

    reset_serializer_cache()
    pipeline = get_collection_serializer(first, exclude_unset=exclude_unset, wire_format=wire_format)
    dumper = getattr(pipeline, "_dump")
    if not exclude_unset and not wire_format:
        assert dumper is msgspec.structs.asdict
    else:
        assert isinstance(dumper, MsgspecDumper)
        assert dumper._is_flat is True
        expected_to_builtins = exclude_unset and (wire_format or rename_mode is None or field_count == 0)
        assert dumper._use_to_builtins is expected_to_builtins

    assert schema_dump(first, exclude_unset=exclude_unset, wire_format=wire_format) == expected_first
    assert schema_dump(second, exclude_unset=exclude_unset, wire_format=wire_format) == expected_second
    assert pipeline.dump_many([first, second]) == [expected_first, expected_second]
    assert pipeline.dump_many(item for item in (first, second)) == [expected_first, expected_second]
    assert serialize_collection([first, second], exclude_unset=exclude_unset, wire_format=wire_format) == [
        expected_first,
        expected_second,
    ]
    assert serialize_collection(
        (item for item in (first, second)), exclude_unset=exclude_unset, wire_format=wire_format
    ) == [expected_first, expected_second]


def _make_recursive_node_struct() -> "type[_RecursiveCompliantNode]":
    import msgspec

    existing = globals().get("_RecursiveCompliantNode")
    if not isinstance(existing, type):

        class _RecursiveCompliantNode(msgspec.Struct):
            node_id: int
            child: "_RecursiveCompliantNode | None" = None

        globals()["_RecursiveCompliantNode"] = _RecursiveCompliantNode
        existing = _RecursiveCompliantNode

    return cast("type[_RecursiveCompliantNode]", existing)


@pytest.mark.parametrize(("exclude_unset", "wire_format"), [(False, False), (False, True), (True, False), (True, True)])
def test_msgspec_dumper_to_builtins_fast_path_exact_type_parity(exclude_unset: bool, wire_format: bool) -> None:
    """Pure scalar and compliant nested Structs preserve exact Python value types under to_builtins."""
    import datetime as dt
    from typing import Annotated, Literal
    from uuid import UUID

    import msgspec

    from sqlspec.utils.serializers._schema import MsgspecDumper

    _Node = _make_recursive_node_struct()

    class _Leaf(msgspec.Struct):
        leaf_id: int
        label: str | msgspec.UnsetType = msgspec.UNSET

    class _FullCompliant(msgspec.Struct):
        i: int
        s: str
        f: float
        b: bool
        n: None
        raw_bytes: bytes
        raw_ba: bytearray
        ts: dt.datetime
        day: dt.date
        tod: dt.time
        delta: dt.timedelta
        amount: Decimal
        uid: UUID
        lit: Literal["ok", 1]
        ann: Annotated[int, msgspec.Meta(gt=0)]
        tup: tuple[int, str]
        leaves: list[_Leaf]
        mapping: dict[str, _Leaf]
        tree: "_RecursiveCompliantNode"
        unset_opt: str | msgspec.UnsetType = msgspec.UNSET

    uid = UUID("12345678-1234-5678-1234-567812345678")
    ts = dt.datetime(2026, 4, 5, 6, 7, 8, tzinfo=dt.UTC)
    day = dt.date(2026, 4, 5)
    tod = dt.time(6, 7, 8)
    delta = dt.timedelta(seconds=90)
    amount = Decimal("42.50")
    ba = bytearray(b"buf")
    sample = _FullCompliant(
        i=1,
        s="hello",
        f=2.5,
        b=True,
        n=None,
        raw_bytes=b"abc",
        raw_ba=ba,
        ts=ts,
        day=day,
        tod=tod,
        delta=delta,
        amount=amount,
        uid=uid,
        lit="ok",
        ann=7,
        tup=(1, "two"),
        leaves=[_Leaf(leaf_id=1), _Leaf(leaf_id=2, label="set")],
        mapping={"first": _Leaf(leaf_id=3)},
        tree=_Node(node_id=10, child=_Node(node_id=11)),
    )

    reset_serializer_cache()
    pipeline = get_collection_serializer(sample, exclude_unset=exclude_unset, wire_format=wire_format)
    dumper = getattr(pipeline, "_dump")
    assert isinstance(dumper, MsgspecDumper)
    assert dumper._use_to_builtins is exclude_unset

    dumped = schema_dump(sample, exclude_unset=exclude_unset, wire_format=wire_format)
    batch_list = serialize_collection([sample, sample], exclude_unset=exclude_unset, wire_format=wire_format)
    batch_gen = pipeline.dump_many(item for item in (sample, sample))
    reference = MsgspecDumper._dump_struct(sample, dumper._field_pairs, exclude_unset, wire_format)

    for candidate in (dumped, batch_list[0], batch_list[1], batch_gen[0], batch_gen[1]):
        assert candidate == reference
        assert set(candidate.keys()) == set(reference.keys())
        for key, ref_val in reference.items():
            assert type(candidate[key]) is type(ref_val)
        assert type(candidate["raw_bytes"]) is bytes
        assert type(candidate["raw_ba"]) is bytearray
        assert type(candidate["ts"]) is dt.datetime
        assert type(candidate["day"]) is dt.date
        assert type(candidate["tod"]) is dt.time
        assert type(candidate["delta"]) is dt.timedelta
        assert type(candidate["amount"]) is Decimal
        assert type(candidate["uid"]) is UUID
        assert type(candidate["tup"]) is tuple
        if exclude_unset:
            assert "unset_opt" not in candidate
            assert candidate["leaves"] == [{"leaf_id": 1}, {"leaf_id": 2, "label": "set"}]
        else:
            assert candidate["unset_opt"] is msgspec.UNSET
            assert candidate["leaves"] == [{"leaf_id": 1, "label": msgspec.UNSET}, {"leaf_id": 2, "label": "set"}]


@pytest.mark.parametrize(("exclude_unset", "wire_format"), [(False, False), (False, True), (True, False), (True, True)])
def test_msgspec_dumper_disables_to_builtins_for_semantic_hazards(exclude_unset: bool, wire_format: bool) -> None:
    """Structs with omit_defaults, tag, array_like, Enum, set, Path, Any, or nested renames never take to_builtins."""
    from enum import Enum, IntEnum, StrEnum
    from pathlib import Path
    from typing import Literal

    import msgspec

    from sqlspec.utils.serializers._schema import MsgspecDumper

    class _Color(Enum):
        RED = "red"

    class _Code(IntEnum):
        OK = 200

    class _Mode(StrEnum):
        FAST = "fast"

    class _OmitDefaults(msgspec.Struct, omit_defaults=True):
        item_id: int = 1
        label: str = "default"
        opt: str | msgspec.UnsetType = msgspec.UNSET

    class _Tagged(msgspec.Struct, tag="item"):
        item_id: int
        opt: str | msgspec.UnsetType = msgspec.UNSET

    class _TagField(msgspec.Struct, tag_field="kind"):
        item_id: int

    class _ArrayLike(msgspec.Struct, array_like=True):
        item_id: int
        label: str

    class _WithHazards(msgspec.Struct):
        color: _Color
        code: _Code
        mode: _Mode
        lit_enum: Literal[_Color.RED]
        tags: set[str]
        frozen_tags: frozenset[int]
        file_path: Path
        extra: Any
        opt: str | msgspec.UnsetType = msgspec.UNSET

    class _FrozenKey(msgspec.Struct, frozen=True):
        key_id: int

    class _WithStructKeyDict(msgspec.Struct):
        by_key: dict[_FrozenKey, int]

    class _RenamedChild(msgspec.Struct, rename="camel"):
        child_id: int
        opt: str | msgspec.UnsetType = msgspec.UNSET

    class _OuterWithRenamedChild(msgspec.Struct):
        parent_id: int
        child: _RenamedChild

    class _BaseChild(msgspec.Struct):
        base_id: int

    class _SubChild(_BaseChild, rename="camel"):
        sub_label: str = "sub"

    class _PolyOuter(msgspec.Struct):
        item: _BaseChild

    reset_serializer_cache()

    omit_obj = _OmitDefaults()
    omit_pipe = get_collection_serializer(omit_obj, exclude_unset=exclude_unset, wire_format=wire_format)
    omit_dumper = getattr(omit_pipe, "_dump")
    if isinstance(omit_dumper, MsgspecDumper):
        assert omit_dumper._use_to_builtins is False
    expected_omit: dict[str, Any] = (
        {"item_id": 1, "label": "default"}
        if exclude_unset
        else {"item_id": 1, "label": "default", "opt": msgspec.UNSET}
    )
    assert schema_dump(omit_obj, exclude_unset=exclude_unset, wire_format=wire_format) == expected_omit
    assert serialize_collection([omit_obj], exclude_unset=exclude_unset, wire_format=wire_format) == [expected_omit]

    tagged_obj = _Tagged(item_id=7)
    tagged_pipe = get_collection_serializer(tagged_obj, exclude_unset=exclude_unset, wire_format=wire_format)
    tagged_dumper = getattr(tagged_pipe, "_dump")
    if isinstance(tagged_dumper, MsgspecDumper):
        assert tagged_dumper._use_to_builtins is False
    expected_tagged: dict[str, Any] = {"item_id": 7} if exclude_unset else {"item_id": 7, "opt": msgspec.UNSET}
    assert schema_dump(tagged_obj, exclude_unset=exclude_unset, wire_format=wire_format) == expected_tagged
    assert "type" not in schema_dump(tagged_obj, exclude_unset=exclude_unset, wire_format=wire_format)

    tag_field_obj = _TagField(item_id=8)
    tag_field_dumped = schema_dump(tag_field_obj, exclude_unset=exclude_unset, wire_format=wire_format)
    assert tag_field_dumped == {"item_id": 8}
    assert "kind" not in tag_field_dumped

    arr_obj = _ArrayLike(item_id=3, label="row")
    arr_pipe = get_collection_serializer(arr_obj, exclude_unset=exclude_unset, wire_format=wire_format)
    arr_dumper = getattr(arr_pipe, "_dump")
    if isinstance(arr_dumper, MsgspecDumper):
        assert arr_dumper._use_to_builtins is False
    arr_dumped = schema_dump(arr_obj, exclude_unset=exclude_unset, wire_format=wire_format)
    assert type(arr_dumped) is dict
    assert arr_dumped == {"item_id": 3, "label": "row"}
    assert serialize_collection([arr_obj], exclude_unset=exclude_unset, wire_format=wire_format) == [
        {"item_id": 3, "label": "row"}
    ]

    hazard_obj = _WithHazards(
        color=_Color.RED,
        code=_Code.OK,
        mode=_Mode.FAST,
        lit_enum=_Color.RED,
        tags={"a", "b"},
        frozen_tags=frozenset({1, 2}),
        file_path=Path("/tmp/example.txt"),
        extra=_Color.RED,
    )
    hazard_pipe = get_collection_serializer(hazard_obj, exclude_unset=exclude_unset, wire_format=wire_format)
    hazard_dumper = getattr(hazard_pipe, "_dump")
    assert isinstance(hazard_dumper, MsgspecDumper)
    assert hazard_dumper._use_to_builtins is False
    for dumped_hazard in (
        schema_dump(hazard_obj, exclude_unset=exclude_unset, wire_format=wire_format),
        serialize_collection([hazard_obj], exclude_unset=exclude_unset, wire_format=wire_format)[0],
    ):
        assert dumped_hazard["color"] is _Color.RED
        assert dumped_hazard["code"] is _Code.OK
        assert dumped_hazard["mode"] is _Mode.FAST
        assert dumped_hazard["lit_enum"] is _Color.RED
        assert type(dumped_hazard["tags"]) is set
        assert dumped_hazard["tags"] == {"a", "b"}
        assert type(dumped_hazard["frozen_tags"]) is frozenset
        assert dumped_hazard["frozen_tags"] == frozenset({1, 2})
        assert type(dumped_hazard["file_path"]) is type(Path("/tmp/example.txt"))
        assert dumped_hazard["file_path"] == Path("/tmp/example.txt")
        assert dumped_hazard["extra"] is _Color.RED

    fk = _FrozenKey(key_id=1)
    sk_obj = _WithStructKeyDict(by_key={fk: 99})
    sk_pipe = get_collection_serializer(sk_obj, exclude_unset=exclude_unset, wire_format=wire_format)
    sk_dumper = getattr(sk_pipe, "_dump")
    assert isinstance(sk_dumper, MsgspecDumper)
    assert sk_dumper._use_to_builtins is False
    assert schema_dump(sk_obj, exclude_unset=exclude_unset, wire_format=wire_format) == {"by_key": {fk: 99}}

    outer_renamed = _OuterWithRenamedChild(parent_id=1, child=_RenamedChild(child_id=2))
    outer_pipe = get_collection_serializer(outer_renamed, exclude_unset=exclude_unset, wire_format=wire_format)
    outer_dumper = getattr(outer_pipe, "_dump")
    assert isinstance(outer_dumper, MsgspecDumper)
    assert outer_dumper._use_to_builtins is (exclude_unset and wire_format)
    child_key = "childId" if wire_format else "child_id"
    expected_child: dict[str, Any] = {child_key: 2} if exclude_unset else {child_key: 2, "opt": msgspec.UNSET}
    assert schema_dump(outer_renamed, exclude_unset=exclude_unset, wire_format=wire_format) == {
        "parent_id": 1,
        "child": expected_child,
    }
    assert serialize_collection([outer_renamed], exclude_unset=exclude_unset, wire_format=wire_format) == [
        {"parent_id": 1, "child": expected_child}
    ]

    poly_obj = _PolyOuter(item=_SubChild(base_id=5, sub_label="x"))
    poly_pipe = get_collection_serializer(poly_obj, exclude_unset=exclude_unset, wire_format=wire_format)
    poly_dumper = getattr(poly_pipe, "_dump")
    assert isinstance(poly_dumper, MsgspecDumper)
    assert poly_dumper._use_to_builtins is False
    expected_poly_child = {"base_id": 5, "subLabel": "x"} if wire_format else {"base_id": 5, "sub_label": "x"}
    assert schema_dump(poly_obj, exclude_unset=exclude_unset, wire_format=wire_format) == {"item": expected_poly_child}


def test_msgspec_dumper_to_builtins_runtime_type_error_falls_back_cleanly() -> None:
    """When a runtime value triggers TypeError inside msgspec.to_builtins, MsgspecDumper falls back."""
    import msgspec

    from sqlspec.utils.serializers._schema import MsgspecDumper

    class _CustomInt(int):
        pass

    class _Wide(msgspec.Struct):
        a: int
        b: int
        c: int
        d: int
        e: int
        f: int

    class _Outer(msgspec.Struct):
        wide: _Wide

    custom_val = _CustomInt(7)
    wide_obj = _Wide(a=custom_val, b=2, c=3, d=4, e=5, f=6)
    outer_obj = _Outer(wide=wide_obj)

    reset_serializer_cache()
    wide_pipe = get_collection_serializer(wide_obj, exclude_unset=True)
    outer_pipe = get_collection_serializer(outer_obj, exclude_unset=True)
    assert isinstance(getattr(wide_pipe, "_dump"), MsgspecDumper)
    assert getattr(wide_pipe, "_dump")._use_to_builtins is True
    assert isinstance(getattr(outer_pipe, "_dump"), MsgspecDumper)
    assert getattr(outer_pipe, "_dump")._use_to_builtins is True

    dumped_wide = schema_dump(wide_obj, exclude_unset=True)
    assert dumped_wide == {"a": 7, "b": 2, "c": 3, "d": 4, "e": 5, "f": 6}
    assert type(dumped_wide["a"]) is _CustomInt
    assert serialize_collection([wide_obj], exclude_unset=True) == [dumped_wide]

    dumped_outer = schema_dump(outer_obj, exclude_unset=True)
    assert dumped_outer == {"wide": {"a": 7, "b": 2, "c": 3, "d": 4, "e": 5, "f": 6}}
    assert type(dumped_outer["wide"]["a"]) is _CustomInt
    assert serialize_collection([outer_obj], exclude_unset=True) == [dumped_outer]
    assert outer_pipe.dump_many(item for item in (outer_obj,)) == [dumped_outer]


def test_msgspec_dumper_bare_typing_tuple_disables_to_builtins_and_preserves_values() -> None:
    """Unparameterized typing.Tuple disables to_builtins while empty tuple annotations remain eligible."""
    import typing
    from enum import Enum

    import msgspec

    from sqlspec.utils.serializers._schema import MsgspecDumper, _field_type_supports_to_builtins

    class _Color(Enum):
        RED = "red"

    bare_typing_tuple = typing.__dict__["Tuple"]
    assert _field_type_supports_to_builtins(bare_typing_tuple, wire_format=False) is False
    assert _field_type_supports_to_builtins(tuple, wire_format=False) is False
    assert _field_type_supports_to_builtins(tuple[()], wire_format=False) is True
    assert _field_type_supports_to_builtins(bare_typing_tuple[()], wire_format=False) is True

    bare_tuple_struct = msgspec.defstruct("_BareTypingTupleStruct", [("items", bare_typing_tuple)])
    sample = bare_tuple_struct(items=(_Color.RED, {1, 2}, frozenset({3})))

    reset_serializer_cache()
    pipe_exclude = get_collection_serializer(sample, exclude_unset=True)
    dumper_exclude = getattr(pipe_exclude, "_dump")
    assert isinstance(dumper_exclude, MsgspecDumper)
    assert dumper_exclude._use_to_builtins is False

    dumped_exclude = schema_dump(sample, exclude_unset=True)
    dumped_include = schema_dump(sample, exclude_unset=False)
    batch_exclude = serialize_collection([sample, sample], exclude_unset=True)
    batch_include = serialize_collection([sample, sample], exclude_unset=False)

    assert dumped_exclude == dumped_include
    assert batch_exclude == batch_include == [dumped_include, dumped_include]
    for candidate in (dumped_exclude, dumped_include, batch_exclude[0], batch_include[0]):
        items = candidate["items"]
        assert type(items) is tuple
        assert items[0] is _Color.RED
        assert type(items[1]) is set
        assert items[1] == {1, 2}
        assert type(items[2]) is frozenset
        assert items[2] == frozenset({3})


def test_generic_msgspec_alias_does_not_poison_structural_cache_or_dumpers() -> None:
    """Parameterized msgspec GenericAlias raises TypeError in to_json without poisoning caches."""
    import typing
    from typing import Generic, TypeVar

    import msgspec

    from sqlspec.utils.serializers._json import JSONTypeEncoder, MsgspecSerializer, StandardLibSerializer
    from sqlspec.utils.serializers._schema import MsgspecDumper, SchemaSerializer

    t_val = TypeVar("t_val")

    class _Box(msgspec.Struct, Generic[t_val]):
        value: t_val

    class _Holder(msgspec.Struct):
        payload: Any

    alias = _Box[int]
    other_alias = typing.__dict__["List"][int]
    assert type(alias) is type(other_alias)

    reset_serializer_cache()
    with pytest.raises(TypeError, match="unsupported"):
        to_json(alias)
    with pytest.raises(TypeError, match="unsupported"):
        MsgspecSerializer().encode(alias)
    with pytest.raises(TypeError, match="unsupported"):
        StandardLibSerializer().encode(alias)

    assert JSONTypeEncoder._structural_cache.get(type(alias)) is None
    with pytest.raises(TypeError, match="unsupported"):
        to_json(other_alias)
    assert json.loads(to_json(_Box[int](value=42))) == {"value": 42}

    dumper, _ = SchemaSerializer.resolve_dumper(alias, exclude_unset=True, wire_format=False)
    assert not isinstance(dumper, MsgspecDumper)
    assert schema_dump(_Holder(payload=alias), exclude_unset=True) == {"payload": alias}
    assert schema_dump(_Holder(payload=_Box), exclude_unset=True) == {"payload": _Box}


def test_msgspec_dumper_flat_small_struct_single_and_batch_enum_subtype_parity() -> None:
    """Flat 1-5 field Structs preserve IntEnum/StrEnum runtime subtypes identically across single and batch dumps."""
    from enum import IntEnum, StrEnum

    import msgspec

    class _Code(IntEnum):
        OK = 200

    class _Mode(StrEnum):
        FAST = "fast"

    class _FlatPair(msgspec.Struct):
        code: int
        mode: str
        note: str | msgspec.UnsetType = msgspec.UNSET

    item = _FlatPair(code=_Code.OK, mode=_Mode.FAST)
    reset_serializer_cache()
    pipeline = get_collection_serializer(item, exclude_unset=True)

    single = schema_dump(item, exclude_unset=True)
    batch_one = serialize_collection([item], exclude_unset=True)
    batch_two = serialize_collection([item, item], exclude_unset=True)
    dump_many_list = pipeline.dump_many([item, item])
    dump_many_gen = pipeline.dump_many(entry for entry in (item, item))

    for candidate in (single, batch_one[0], batch_two[0], batch_two[1], dump_many_list[0], dump_many_gen[0]):
        assert candidate == {"code": _Code.OK, "mode": _Mode.FAST}
        assert type(candidate["code"]) is _Code
        assert type(candidate["mode"]) is _Mode


def test_msgspec_serializer_preserves_custom_type_encoders_on_stdlib_fallback() -> None:
    """MsgspecSerializer.encode and encode_jsonl retain caller type_encoders during stdlib fallback."""
    from sqlspec.utils.serializers._json import MsgspecSerializer

    class _CustomToken:
        def __init__(self, label: str) -> None:
            self.label = label

    serializer = MsgspecSerializer(type_encoders={_CustomToken: lambda obj: f"tok:{obj.label}"})
    huge_int = 10**40
    payload = {"big": huge_int, "tok": _CustomToken("ok")}

    encoded = serializer.encode(payload)
    assert isinstance(encoded, str)
    assert '"tok":"tok:ok"' in encoded or '"tok": "tok:ok"' in encoded
    assert str(huge_int) in encoded

    jsonl = serializer.encode_jsonl([payload])
    assert b"tok:ok" in jsonl
    assert str(huge_int).encode("utf-8") in jsonl


def test_dataclass_dumper_recurses_into_nested_containers() -> None:
    """DataclassDumper converts nested dataclasses inside list, tuple, and dict fields."""
    from dataclasses import dataclass

    @dataclass
    class _Leaf:
        value: int

    @dataclass
    class _Container:
        items: list[_Leaf]
        pair: tuple[_Leaf, int]
        mapping: dict[str, _Leaf]

    obj = _Container(items=[_Leaf(1)], pair=(_Leaf(2), 3), mapping={"k": _Leaf(4)})
    assert schema_dump(obj) == {"items": [{"value": 1}], "pair": ({"value": 2}, 3), "mapping": {"k": {"value": 4}}}
