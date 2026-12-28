import base64
from collections.abc import Callable
from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any, cast
from uuid import UUID

import pytest
import uuid_utils
from google.cloud.spanner_v1 import param_types
from google.cloud.spanner_v1.data_types import JsonObject

from sqlspec.adapters.spanner.type_converter import (
    coerce_params_for_spanner,
    infer_spanner_param_types,
    spanner_json,
    spanner_to_uuid,
)
from sqlspec.core import TypedParameter
from sqlspec.utils.serializers._json import to_json


def test_spanner_to_uuid_converts_bytes() -> None:
    uuid_value = UUID("550e8400-e29b-41d4-a716-446655440000")

    assert spanner_to_uuid(uuid_value.bytes) == uuid_value


def test_spanner_json_uses_native_json_object() -> None:
    result = spanner_json({"key": "value"})

    assert result == {"key": "value"}


def test_spanner_json_with_default_and_custom_serializer() -> None:
    """spanner_json normalizes via normalize_json_builtins for default to_json and honors custom json_serializer."""
    uid = UUID("550e8400-e29b-41d4-a716-446655440000")
    normalized = spanner_json({"id": uid, "tags": {"a"}}, json_serializer=to_json)
    assert normalized == {"id": str(uid), "tags": ["a"]}

    calls: list[Any] = []

    def custom_ser(val: Any) -> str:
        calls.append(val)
        return '{"custom": true}'

    custom_result = spanner_json({"raw": 1}, json_serializer=custom_ser)
    assert custom_result == {"custom": True}
    assert calls == [{"raw": 1}]


def test_coerce_params_unwraps_typed_datetime_parameter() -> None:
    timestamp = datetime(2026, 7, 4, 22, 9, 0, tzinfo=UTC)
    params = {"available_at": TypedParameter(timestamp, datetime)}

    coerced = coerce_params_for_spanner(params)

    assert coerced == {"available_at": timestamp}


def test_coerce_params_preserves_driver_ready_parameters() -> None:
    timestamp = datetime(2026, 7, 4, 22, 9, 0, tzinfo=UTC)
    array = ["alpha", "beta"]
    payload = cast("Any", JsonObject)({"key": "value"})
    params = {
        "id": 1,
        "name": "alpha",
        "enabled": True,
        "score": 2.5,
        "missing": None,
        "day": date(2026, 7, 4),
        "available_at": timestamp,
        "tags": array,
        "payload": payload,
    }

    coerced = coerce_params_for_spanner(params)

    assert coerced is not None
    assert coerced is params
    assert coerced["tags"] is array
    assert coerced["payload"] is payload


def test_coerce_params_preserves_empty_parameter_mapping() -> None:
    params: dict[str, object] = {}

    assert coerce_params_for_spanner(params) is params


def test_coerce_params_copies_only_when_values_require_conversion() -> None:
    stdlib_uuid = UUID("550e8400-e29b-41d4-a716-446655440000")
    utils_uuid = uuid_utils.UUID(str(stdlib_uuid))
    binary = b"binary"
    naive_timestamp = datetime(2026, 7, 4, 22, 9, 0)
    typed_timestamp = datetime(2026, 7, 5, 22, 9, 0, tzinfo=UTC)
    plain_array = ["alpha", "beta"]
    params = {
        "stdlib_uuid": stdlib_uuid,
        "utils_uuid": utils_uuid,
        "binary": binary,
        "naive_timestamp": naive_timestamp,
        "typed_timestamp": TypedParameter(typed_timestamp, datetime),
        "payload": {"key": "value"},
        "tuple_array": ("alpha", "beta"),
        "json_array": [{"key": "value"}],
        "plain_array": plain_array,
    }

    coerced = coerce_params_for_spanner(params)

    assert coerced is not params
    assert coerced is not None
    assert coerced["stdlib_uuid"] == str(stdlib_uuid)
    assert coerced["utils_uuid"] == str(stdlib_uuid)
    assert coerced["binary"] == base64.b64encode(binary)
    assert coerced["naive_timestamp"] == naive_timestamp.replace(tzinfo=UTC)
    assert coerced["typed_timestamp"] is typed_timestamp
    assert isinstance(coerced["payload"], JsonObject)
    assert coerced["payload"] == {"key": "value"}
    assert coerced["tuple_array"] == ["alpha", "beta"]
    assert isinstance(coerced["json_array"], JsonObject)
    assert cast("Any", coerced["json_array"]).serialize() == '[{"key":"value"}]'
    assert coerced["plain_array"] is plain_array
    assert params["stdlib_uuid"] is stdlib_uuid
    assert params["utils_uuid"] is utils_uuid
    assert params["binary"] is binary
    assert params["naive_timestamp"] is naive_timestamp
    assert isinstance(params["typed_timestamp"], TypedParameter)
    assert params["payload"] == {"key": "value"}
    assert params["tuple_array"] == ("alpha", "beta")
    assert params["json_array"] == [{"key": "value"}]
    assert params["plain_array"] is plain_array


def test_spanner_uuid_coercion_and_param_type_inference() -> None:
    """Test Spanner UUID parameter coercion to string and param_types inference."""
    from google.cloud.spanner_v1 import param_types

    from sqlspec.adapters.spanner.type_converter import infer_spanner_param_types

    stdlib_uuid = UUID("550e8400-e29b-41d4-a716-446655440000")
    utils_uuid = uuid_utils.UUID("550e8400-e29b-41d4-a716-446655440000")

    params = {"stdlib_id": stdlib_uuid, "utils_id": utils_uuid}

    coerced = coerce_params_for_spanner(params, enable_uuid_conversion=True)
    assert coerced is not None
    assert coerced["stdlib_id"] == "550e8400-e29b-41d4-a716-446655440000"
    assert coerced["utils_id"] == "550e8400-e29b-41d4-a716-446655440000"

    inferred = infer_spanner_param_types(coerced)
    assert inferred["stdlib_id"] == param_types.STRING
    assert inferred["utils_id"] == param_types.STRING


def test_spanner_uuid_conversion_disabled() -> None:
    """Test that enable_uuid_conversion=False preserves original UUID instances."""
    stdlib_uuid = UUID("550e8400-e29b-41d4-a716-446655440000")
    utils_uuid = uuid_utils.UUID("550e8400-e29b-41d4-a716-446655440000")

    params = {"stdlib_id": stdlib_uuid, "utils_id": utils_uuid}

    coerced = coerce_params_for_spanner(params, enable_uuid_conversion=False)
    assert coerced is not None
    assert coerced is params
    assert coerced["stdlib_id"] is stdlib_uuid
    assert coerced["utils_id"] is utils_uuid


def test_typed_null_parameter_is_given_a_spanner_type() -> None:
    """Spanner rejects an untyped NULL, so a declared type must survive to inference."""
    types = infer_spanner_param_types({"value": TypedParameter(None, str)})

    assert types["value"] == param_types.STRING


@pytest.mark.parametrize(
    ("declared", "expected_name"),
    [(bool, "BOOL"), (int, "INT64"), (float, "FLOAT64"), (str, "STRING"), (bytes, "BYTES")],
)
def test_typed_null_covers_the_scalar_types(declared: type, expected_name: str) -> None:
    types = infer_spanner_param_types({"value": TypedParameter(None, declared)})

    assert types["value"] == getattr(param_types, expected_name)


def test_bare_null_parameter_is_omitted_so_spanner_infers_it() -> None:
    """An ordinary None must keep working; Spanner infers the type from the query."""
    assert infer_spanner_param_types({"value": None}) == {}


def test_bare_null_does_not_suppress_its_siblings() -> None:
    """Only the untyped NULL is omitted, not the whole parameter set."""
    types = infer_spanner_param_types({"id": "x", "email": None})

    assert set(types) == {"id"}


def test_typed_null_covers_decimal_and_uuid() -> None:
    """The types the parameter pipeline auto-wraps must all be resolvable."""
    assert infer_spanner_param_types({"amount": TypedParameter(None, Decimal)})["amount"] == param_types.NUMERIC
    assert infer_spanner_param_types({"ident": TypedParameter(None, UUID)})["ident"] == param_types.STRING


def test_typed_null_with_an_unmappable_type_is_omitted() -> None:
    """An unmappable declared type falls back to Spanner's own inference."""
    assert infer_spanner_param_types({"value": TypedParameter(None, object)}) == {}


def test_typed_non_null_parameter_still_infers_from_its_value() -> None:
    """Wrapping a real value must not change the inferred type."""
    types = infer_spanner_param_types({"value": TypedParameter("alice", str)})

    assert types["value"] == param_types.STRING


@pytest.mark.parametrize("uuid_value", [UUID("12345678-1234-5678-1234-567812345678"), uuid_utils.uuid4()])
def test_a_uuid_parameter_declares_string_before_coercion(uuid_value: Any) -> None:
    """Types are inferred from the raw parameters, so UUID must be recognised there."""
    types = infer_spanner_param_types({"id": uuid_value})

    assert types["id"] == param_types.STRING


@pytest.mark.parametrize("json_serializer", [None, to_json], ids=["none", "default-to-json"])
@pytest.mark.parametrize(
    ("raw_value", "expected_value"),
    [
        pytest.param(Decimal("12.34"), 12.34, id="decimal"),
        pytest.param(Decimal("NaN"), None, id="decimal-nan"),
        pytest.param(Decimal("Infinity"), None, id="decimal-inf"),
        pytest.param(Decimal("-Infinity"), None, id="decimal-neg-inf"),
        pytest.param(float("nan"), None, id="float-nan"),
        pytest.param(float("inf"), None, id="float-inf"),
        pytest.param(float("-inf"), None, id="float-neg-inf"),
    ],
)
def test_spanner_json_and_coerce_params_normalize_decimal_and_non_finite_floats(
    json_serializer: Callable[[Any], str] | None, raw_value: Any, expected_value: Any
) -> None:
    """Spanner JSON normalization converts Decimal to float and non-finite floats/Decimals to None."""
    payload = {"value": raw_value, "nested": [{"price": Decimal("12.34"), "bad": raw_value}]}
    expected = {"value": expected_value, "nested": [{"price": 12.34, "bad": expected_value}]}

    direct = spanner_json(payload, json_serializer=json_serializer)
    assert isinstance(direct, JsonObject)
    assert direct == expected
    if expected_value is not None:
        assert type(direct["value"]) is float
    assert type(direct["nested"][0]["price"]) is float
    assert isinstance(cast("Any", direct).serialize(), str)

    coerced = coerce_params_for_spanner({"doc": payload, "docs": [payload]}, json_serializer=json_serializer)
    assert coerced is not None
    assert isinstance(coerced["doc"], JsonObject)
    assert coerced["doc"] == expected
    assert isinstance(coerced["docs"], JsonObject)
    assert coerced["docs"] == [expected]
    assert isinstance(cast("Any", coerced["doc"]).serialize(), str)
    assert isinstance(cast("Any", coerced["docs"]).serialize(), str)


def test_spanner_coerce_params_preserves_custom_json_serializer() -> None:
    """Custom json_serializer stays authoritative across spanner_json and coerce_params_for_spanner."""
    seen: list[Any] = []

    def custom_serializer(value: Any) -> str:
        seen.append(value)
        return '{"custom":true,"amount":"12.34"}'

    coerced = coerce_params_for_spanner(
        {"doc": {"amount": Decimal("12.34")}, "docs": [{"amount": Decimal("12.34")}]}, json_serializer=custom_serializer
    )

    assert coerced is not None
    assert isinstance(coerced["doc"], JsonObject)
    assert coerced["doc"] == {"custom": True, "amount": "12.34"}
    assert isinstance(coerced["docs"], JsonObject)
    assert coerced["docs"] == {"custom": True, "amount": "12.34"}
    assert seen == [{"amount": Decimal("12.34")}, [{"amount": Decimal("12.34")}]]


@pytest.mark.parametrize("semantic_name", ["JSON", "JSONB", " jsonb "])
def test_infer_spanner_param_types_supports_json_and_jsonb(semantic_name: str) -> None:
    """TypedParameter semantic_name JSON and JSONB both map to Spanner JSON param type."""
    types = infer_spanner_param_types({"payload": TypedParameter('{"ok": true}', str, semantic_name)})

    assert types["payload"] == param_types.JSON
