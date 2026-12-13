"""Unit tests for SQLite custom type handlers."""

import datetime as dt
import json
from decimal import Decimal
from typing import Any
from unittest.mock import patch
from uuid import UUID

import pytest

from sqlspec.adapters.sqlite.type_converter import json_adapter, json_converter
from sqlspec.utils.serializers import to_json


def test_json_adapter_dict_default_serializer() -> None:
    """Test JSON adapter with dict using default json.dumps."""
    from sqlspec.adapters.sqlite.type_converter import json_adapter

    data = {"key": "value", "count": 42}
    result = json_adapter(data)

    assert isinstance(result, str)
    assert json.loads(result) == data


def test_json_adapter_list_default_serializer() -> None:
    """Test JSON adapter with list using default json.dumps."""
    from sqlspec.adapters.sqlite.type_converter import json_adapter

    data = [1, 2, 3, "four"]
    result = json_adapter(data)

    assert isinstance(result, str)
    assert json.loads(result) == data


def test_register_type_handlers_default() -> None:
    """Test register_type_handlers registers adapters and converters."""
    from sqlspec.adapters.sqlite.type_converter import register_type_handlers

    with patch("sqlite3.register_adapter") as mock_adapter, patch("sqlite3.register_converter") as mock_converter:
        register_type_handlers()

        assert mock_adapter.call_count == 2
        mock_converter.assert_called_once()


def test_unregister_type_handlers_is_noop() -> None:
    """Test unregister_type_handlers executes without error."""
    from sqlspec.adapters.sqlite.type_converter import unregister_type_handlers

    unregister_type_handlers()


def test_sqlite_config_does_not_register_type_handlers_by_default() -> None:
    import sqlspec.adapters.sqlite.config as config_mod

    register_mock = patch.object(config_mod, "register_type_handlers")
    with register_mock as mock_register:
        config = config_mod.SqliteConfig(connection_config={"database": ":memory:"})
        config._create_pool()  # pyright: ignore[reportPrivateUsage]

    mock_register.assert_not_called()


def test_julian_conversions_match_hoisted_epoch() -> None:
    """Verify datetime_to_julian and julian_to_datetime use hoisted epoch."""
    from datetime import UTC, datetime

    from sqlspec.adapters.sqlite.core import _UNIX_EPOCH, datetime_to_julian, julian_to_datetime

    now = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)
    julian = datetime_to_julian(now)
    assert julian is not None
    recovered = julian_to_datetime(julian)
    assert recovered is not None
    assert recovered == now
    assert datetime_to_julian(_UNIX_EPOCH) == 2440587.5


def test_json_converter_bytes_fast_path_and_custom_deserializer() -> None:
    """Default json_converter passes raw bytes directly while custom deserializers receive str."""
    from sqlspec.adapters.sqlite.type_converter import json_converter
    from sqlspec.utils.serializers._json import from_json

    seen: list[object] = []

    def custom_deserializer(value: str) -> object:
        seen.append(type(value))
        return json.loads(value)

    raw = b'{"k": "v"}'
    assert json_converter(raw) == {"k": "v"}
    assert json_converter(raw, deserializer=from_json) == {"k": "v"}
    assert json_converter(raw, deserializer=custom_deserializer) == {"k": "v"}
    assert seen == [str]


@pytest.mark.parametrize(
    ("payload", "expected"),
    [
        pytest.param({1: "a"}, {"1": "a"}, id="int-key"),
        pytest.param({True: 1, None: 2}, {"true": 1, "null": 2}, id="bool-and-none-keys"),
        pytest.param({False: 0, None: "x"}, {"false": 0, "null": "x"}, id="false-and-none-keys"),
        pytest.param({1.5: "f"}, {"1.5": "f"}, id="float-key"),
        pytest.param({"outer": {1: "a", 2: {3: "b"}}}, {"outer": {"1": "a", "2": {"3": "b"}}}, id="nested-int-keys"),
        pytest.param([{1: "a"}, {2.5: "b"}], [{"1": "a"}, {"2.5": "b"}], id="list-of-non-string-key-dicts"),
    ],
)
def test_json_adapter_non_string_keys_fallback(payload: Any, expected: Any) -> None:
    """Default json_adapter handles non-string dict keys via to_json fallback."""
    result = json_adapter(payload)

    assert isinstance(result, str)
    assert result == to_json(payload)
    assert json.loads(result) == expected
    assert json_converter(result.encode("utf-8")) == expected


@pytest.mark.parametrize(
    ("payload", "expected"),
    [
        pytest.param(
            {
                "amount": Decimal("12.5"),
                "id": UUID("12345678-1234-5678-1234-567812345678"),
                "at": dt.datetime(2026, 1, 15, 10, 30, 0, tzinfo=dt.UTC),
            },
            {"amount": 12.5, "id": "12345678-1234-5678-1234-567812345678", "at": "2026-01-15T10:30:00Z"},
            id="string-keys-custom-types",
        ),
        pytest.param({1: Decimal("12.5")}, {"1": 12.5}, id="int-key-decimal"),
        pytest.param(
            {True: UUID("12345678-1234-5678-1234-567812345678")},
            {"true": "12345678-1234-5678-1234-567812345678"},
            id="bool-key-uuid",
        ),
        pytest.param(
            {None: dt.datetime(2026, 1, 15, 10, 30, 0, tzinfo=dt.UTC)},
            {"null": "2026-01-15T10:30:00Z"},
            id="none-key-datetime",
        ),
        pytest.param(
            {
                1.5: Decimal("3.25"),
                2: UUID("12345678-1234-5678-1234-567812345678"),
                None: dt.datetime(2026, 1, 15, 10, 30, 0, tzinfo=dt.UTC),
            },
            {"1.5": 3.25, "2": "12345678-1234-5678-1234-567812345678", "null": "2026-01-15T10:30:00Z"},
            id="mixed-non-string-keys-custom-types",
        ),
        pytest.param(
            {"nested": {1: Decimal("9.75"), None: dt.datetime(2026, 1, 15, 10, 30, 0, tzinfo=dt.UTC)}},
            {"nested": {"1": 9.75, "null": "2026-01-15T10:30:00Z"}},
            id="nested-non-string-keys-custom-types",
        ),
    ],
)
def test_json_adapter_default_type_encoders_with_non_string_keys(payload: Any, expected: Any) -> None:
    """Default json_adapter preserves DEFAULT_TYPE_ENCODERS on fast and fallback paths."""
    result = json_adapter(payload)

    assert isinstance(result, str)
    assert result == to_json(payload)
    assert json.loads(result) == expected
    assert json_converter(result.encode("utf-8")) == expected


@pytest.mark.parametrize(
    ("payload", "expected", "expected_literal"),
    [
        pytest.param({"drink": "cafe\u0301"}, {"drink": "cafe\u0301"}, "cafe\u0301", id="fast-path-combining-accent"),
        pytest.param(
            {"greeting": "日本語", "icon": "🚀"},
            {"greeting": "日本語", "icon": "🚀"},
            "日本語",
            id="fast-path-japanese-and-emoji",
        ),
        pytest.param({1: "cafe\u0301"}, {"1": "cafe\u0301"}, "cafe\u0301", id="fallback-int-key-combining-accent"),
        pytest.param(
            {True: "日本語", None: "🚀"},
            {"true": "日本語", "null": "🚀"},
            "🚀",
            id="fallback-bool-none-keys-japanese-and-emoji",
        ),
        pytest.param(
            {"nested": {1: "cafe\u0301 日本語 🚀"}},
            {"nested": {"1": "cafe\u0301 日本語 🚀"}},
            "cafe\u0301 日本語 🚀",
            id="fallback-nested-int-key-utf8",
        ),
    ],
)
def test_json_adapter_preserves_utf8_without_ascii_escaping(payload: Any, expected: Any, expected_literal: str) -> None:
    """Default json_adapter keeps non-ASCII UTF-8 unescaped on both serialization paths."""
    result = json_adapter(payload)

    assert isinstance(result, str)
    assert expected_literal in result
    assert "\\u" not in result
    assert result == to_json(payload)
    assert json.loads(result) == expected
    assert json_converter(result.encode("utf-8")) == expected


@pytest.mark.parametrize(
    "payload",
    [
        pytest.param({"key": "value"}, id="string-key-dict"),
        pytest.param({1: "a"}, id="int-key-dict"),
        pytest.param([1, "cafe\u0301"], id="list-payload"),
    ],
)
def test_json_adapter_custom_serializer_authoritative(payload: Any) -> None:
    """Explicit custom serializer is invoked directly and its output is returned verbatim."""
    seen: list[Any] = []

    def custom_serializer(value: Any) -> str:
        seen.append(value)
        return f"custom:{len(value)}"

    result = json_adapter(payload, serializer=custom_serializer)

    assert result == f"custom:{len(payload)}"
    assert seen == [payload]


def test_json_adapter_custom_serializer_propagates_error() -> None:
    """Explicit custom serializer errors propagate without falling back."""

    def strict_serializer(_value: Any) -> str:
        msg = "custom serializer rejected payload"
        raise TypeError(msg)

    with pytest.raises(TypeError, match="custom serializer rejected payload"):
        json_adapter({1: "a"}, serializer=strict_serializer)
